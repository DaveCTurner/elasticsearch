/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import com.sun.net.httpserver.HttpServer;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.mocksocket.MockHttpServer;
import org.elasticsearch.snapshots.AdminConsoleClusterLocator.ClusterLocation;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * Drives the real {@link AdminConsoleClusterLocator#overHttp} HTTP client against a loopback server that stands in for the admin
 * console, since the real one needs credentials and a network we do not have in a unit test.
 */
@SuppressForbidden(reason = "use a http server")
public class AdminConsoleClusterLocatorTests extends ESTestCase {

    private static final String AUTH = "ApiKey s3cr3t-value-that-must-never-leak";

    private HttpServer httpServer;
    private final AtomicReference<String> responseBody = new AtomicReference<>();
    private final AtomicReference<Integer> responseStatus = new AtomicReference<>(200);
    private final AtomicReference<String> seenAuthorization = new AtomicReference<>();
    private final AtomicReference<String> seenRequestBody = new AtomicReference<>();
    private final AtomicReference<String> seenMethodAndPath = new AtomicReference<>();

    @Before
    public void startServer() throws Exception {
        httpServer = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        httpServer.createContext("/", exchange -> {
            seenMethodAndPath.set(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
            seenAuthorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            seenRequestBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            final byte[] bytes = responseBody.get().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(responseStatus.get(), bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        httpServer.start();
    }

    @After
    public void stopServer() {
        httpServer.stop(0);
    }

    private AdminConsoleClusterLocator locator() {
        return AdminConsoleClusterLocator.overHttp(
            URI.create("http://" + httpServer.getAddress().getHostString() + ":" + httpServer.getAddress().getPort() + "/"),
            AUTH
        );
    }

    private static String deployments(String... deploymentJson) {
        return "{\"deployments\":[" + String.join(",", deploymentJson) + "]}";
    }

    private static String deployment(String id, String... esResources) {
        return "{\"id\":\"" + id + "\",\"resources\":{\"elasticsearch\":[" + String.join(",", esResources) + "]}}";
    }

    private static String esResource(String refId, String clusterId) {
        return "{\"ref_id\":\"" + refId + "\",\"info\":{\"cluster_id\":\"" + clusterId + "\"}}";
    }

    public void testFindsDeploymentAndBuildsProxyUri() throws Exception {
        final String clusterId = randomAlphaOfLength(32).toLowerCase(java.util.Locale.ROOT);
        // The deployment has two Elasticsearch resources: only the one with the matching cluster ID is ours.
        responseBody.set(deployments(deployment("dep123", esResource("other-es", "0000"), esResource("main-elasticsearch", clusterId))));

        final ClusterLocation location = locator().locate(clusterId);

        assertThat(location.deploymentId(), equalTo("dep123"));
        assertThat(location.refId(), equalTo("main-elasticsearch"));
        final String base = "http://" + httpServer.getAddress().getHostString() + ":" + httpServer.getAddress().getPort();
        assertThat(location.proxyBaseUri().toString(), equalTo(base + "/api/v1/deployments/dep123/elasticsearch/main-elasticsearch/proxy"));
        assertThat(seenMethodAndPath.get(), equalTo("POST /api/v1/deployments/_search"));
        assertThat(seenAuthorization.get(), equalTo(AUTH));
    }

    public void testClusterIdIsEscapedInRequestBody() throws Exception {
        final String nasty = "abc\"}]}} \\ \n injected";
        // Only the request is under test here, so the (valid JSON) response deliberately matches nothing.
        responseBody.set(deployments());

        expectThrows(IOException.class, () -> locator().locate(nasty));

        final Map<String, Object> body = XContentHelper.convertToMap(XContentType.JSON.xContent(), seenRequestBody.get(), false);
        @SuppressWarnings("unchecked")
        final Map<String, Object> nested = (Map<String, Object>) ((Map<String, Object>) body.get("query")).get("nested");
        assertThat(nested.get("path"), equalTo("resources.elasticsearch"));
        @SuppressWarnings("unchecked")
        final Map<String, Object> term = (Map<String, Object>) ((Map<String, Object>) ((Map<String, Object>) nested.get("query")).get(
            "term"
        )).get("resources.elasticsearch.info.cluster_id");
        assertThat(term.get("value"), equalTo(nasty));
    }

    public void testNoMatchIsAnError() {
        responseBody.set(deployments());
        final IOException e = expectThrows(IOException.class, () -> locator().locate("abc"));
        assertThat(e.getMessage(), containsString("no deployment found"));
    }

    public void testAmbiguousMatchIsAnError() {
        responseBody.set(
            deployments(
                deployment("dep1", esResource("main-elasticsearch", "abc")),
                deployment("dep2", esResource("main-elasticsearch", "abc"))
            )
        );
        final IOException e = expectThrows(IOException.class, () -> locator().locate("abc"));
        assertThat(e.getMessage(), containsString("more than one"));
        assertThat(e.getMessage(), containsString("dep1"));
        assertThat(e.getMessage(), containsString("dep2"));
    }

    public void testUnsafeIdsInResponseAreRejected() {
        responseBody.set(deployments(deployment("dep/../../x", esResource("main-elasticsearch", "abc"))));
        expectThrows(IOException.class, () -> locator().locate("abc"));
    }

    public void testHttpErrorDoesNotLeakCredentialsOrBody() {
        responseStatus.set(401);
        responseBody.set("{\"error\":\"echoed " + AUTH + "\"}");
        final IOException e = expectThrows(IOException.class, () -> locator().locate("abc"));
        assertThat(e.getMessage(), containsString("HTTP 401"));
        assertThat(e.getMessage(), not(containsString("s3cr3t")));
    }

    public void testSearchRequestAndResponseAreArchived() throws Exception {
        final String clusterId = "abcdef0123456789abcdef0123456789";
        responseBody.set(deployments(deployment("dep1", esResource("main-elasticsearch", clusterId))));
        final Path dir = createTempDir();

        AdminConsoleClusterLocator.overHttp(
            URI.create("http://" + httpServer.getAddress().getHostString() + ":" + httpServer.getAddress().getPort()),
            AUTH,
            new DirectoryResponseArchive(dir)
        ).locate(clusterId);

        final Path clusterDir = dir.resolve(clusterId);
        final List<String> manifest = Files.readAllLines(clusterDir.resolve("_manifest.tsv"));
        assertThat(manifest, hasSize(1));
        final String[] columns = manifest.get(0).split("\t", -1);
        assertThat(columns[2], equalTo("POST"));
        assertThat(columns[3], equalTo("/api/v1/deployments/_search"));
        assertThat(columns[4], equalTo("OK"));
        assertThat(Files.readString(clusterDir.resolve(columns[5])), equalTo(responseBody.get()));
        // The request is kept too, so that the lookup can be reproduced.
        final String requestFile = columns[5].replace(".json", "_request.json");
        assertThat(Files.readString(clusterDir.resolve(requestFile)), containsString(clusterId));
        try (var files = Files.walk(dir)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                assertThat(file.toString(), Files.readString(file), not(containsString("s3cr3t")));
            }
        }
    }

    public void testFailedSearchIsArchivedWithoutAResponseFile() throws Exception {
        responseStatus.set(500);
        responseBody.set("{\"error\":\"boom\"}");
        final Path dir = createTempDir();

        expectThrows(
            IOException.class,
            () -> AdminConsoleClusterLocator.overHttp(
                URI.create("http://" + httpServer.getAddress().getHostString() + ":" + httpServer.getAddress().getPort()),
                AUTH,
                new DirectoryResponseArchive(dir)
            ).locate("abc")
        );

        final String[] columns = Files.readAllLines(dir.resolve("abc").resolve("_manifest.tsv")).get(0).split("\t", -1);
        assertThat(columns[4], containsString("HTTP 500"));
        assertThat(columns[5], equalTo(""));
    }
}
