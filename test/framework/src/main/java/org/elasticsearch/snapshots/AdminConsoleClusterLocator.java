/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * THROWAWAY incident tooling (do not merge): resolves an Elastic Cloud Hosted Elasticsearch cluster ID to its deployment by calling the
 * admin console's {@code POST /api/v1/deployments/_search}, and from that derives the base URI of the admin console's management proxy
 * for the cluster, {@code <admin>/api/v1/deployments/<deploymentId>/elasticsearch/<refId>/proxy}. Appending an Elasticsearch API path
 * to that URI (and sending {@code X-Management-Request: true}) reaches the cluster's own API.
 *
 * <p>The caller supplies the whole {@code Authorization} header value; this class never obtains credentials itself, never logs them
 * and never includes them in an exception message.
 */
public class AdminConsoleClusterLocator {

    /** Where a cluster lives in the admin console. */
    public record ClusterLocation(String deploymentId, String refId, URI proxyBaseUri) {}

    /** Seam over the HTTP call so tests can drive the parsing without a real admin console. */
    @FunctionalInterface
    public interface JsonPoster {
        /** POSTs {@code body} as JSON and returns the response body; throws {@link IOException} on any non-2xx status. */
        String post(URI uri, String authorization, String body) throws IOException, InterruptedException;
    }

    private static final String SEARCH_PATH = "/api/v1/deployments/_search";
    private static final Pattern SAFE_PATH_SEGMENT = Pattern.compile("[A-Za-z0-9_-]+");

    private final URI adminBaseUri;
    private final String authorization;
    private final JsonPoster poster;
    private final ResponseArchive archive;

    public AdminConsoleClusterLocator(URI adminBaseUri, String authorization, JsonPoster poster) {
        this(adminBaseUri, authorization, poster, ResponseArchive.NONE);
    }

    public AdminConsoleClusterLocator(URI adminBaseUri, String authorization, JsonPoster poster, ResponseArchive archive) {
        this.archive = archive;
        final String base = adminBaseUri.toString();
        this.adminBaseUri = URI.create(base.endsWith("/") ? base.substring(0, base.length() - 1) : base);
        this.authorization = authorization;
        this.poster = poster;
    }

    /** A locator that really talks HTTP. */
    public static AdminConsoleClusterLocator overHttp(URI adminBaseUri, String authorization) {
        return overHttp(adminBaseUri, authorization, ResponseArchive.NONE);
    }

    /** @param archive where the raw search request and response are kept; it is never given the credentials */
    public static AdminConsoleClusterLocator overHttp(URI adminBaseUri, String authorization, ResponseArchive archive) {
        final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build();
        return new AdminConsoleClusterLocator(adminBaseUri, authorization, (uri, auth, body) -> {
            final HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(60))
                .header("Authorization", auth)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
            final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() / 100 != 2) {
                // The response body is deliberately left out: it is not needed to diagnose a status code and could echo the request.
                throw new IOException("admin console returned HTTP " + response.statusCode() + " for POST " + uri.getPath());
            }
            return response.body();
        }, archive);
    }

    /**
     * @throws IOException if the call fails, or the cluster cannot be resolved to exactly one deployment
     */
    public ClusterLocation locate(String clusterId) throws IOException {
        final URI searchUri = URI.create(adminBaseUri + SEARCH_PATH);
        final String requestBody = searchBody(clusterId);
        final ResponseArchive clusterArchive = archive.forCluster(clusterId);
        final String response;
        try {
            response = poster.post(searchUri, authorization, requestBody);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            clusterArchive.record("POST", SEARCH_PATH, requestBody, null, "interrupted");
            throw new IOException("interrupted while looking up cluster [" + clusterId + "]", e);
        } catch (IOException e) {
            clusterArchive.record("POST", SEARCH_PATH, requestBody, null, e.getMessage());
            throw e;
        }
        clusterArchive.record("POST", SEARCH_PATH, requestBody, response, null);
        return parse(clusterId, response);
    }

    private static String searchBody(String clusterId) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject().startObject("query").startObject("nested");
            builder.field("path", "resources.elasticsearch");
            builder.startObject("query").startObject("term").startObject("resources.elasticsearch.info.cluster_id");
            builder.field("value", clusterId);
            builder.endObject().endObject().endObject().endObject().endObject().endObject();
            return Strings.toString(builder);
        }
    }

    private ClusterLocation parse(String clusterId, String response) throws IOException {
        final Map<String, Object> root = XContentHelper.convertToMap(XContentType.JSON.xContent(), response, false);

        // A deployment lists every Elasticsearch resource it has; only the one whose cluster_id matches is the cluster we want.
        final List<String[]> matches = new ArrayList<>();
        if (root.get("deployments") instanceof List<?> deployments) {
            for (Object deployment : deployments) {
                if (deployment instanceof Map<?, ?> d && d.get("id") instanceof String deploymentId) {
                    if (d.get("resources") instanceof Map<?, ?> resources
                        && resources.get("elasticsearch") instanceof List<?> esResources) {
                        for (Object esResource : esResources) {
                            if (esResource instanceof Map<?, ?> es
                                && es.get("ref_id") instanceof String refId
                                && es.get("info") instanceof Map<?, ?> info
                                && clusterId.equals(info.get("cluster_id"))) {
                                matches.add(new String[] { deploymentId, refId });
                            }
                        }
                    }
                }
            }
        }

        if (matches.isEmpty()) {
            throw new IOException("no deployment found with Elasticsearch cluster ID [" + clusterId + "]");
        }
        if (matches.size() > 1) {
            final TreeSet<String> ids = new TreeSet<>();
            matches.forEach(m -> ids.add(m[0] + "/" + m[1]));
            throw new IOException("cluster ID [" + clusterId + "] matched more than one deployment resource: " + ids);
        }

        final String deploymentId = matches.get(0)[0];
        final String refId = matches.get(0)[1];
        if (SAFE_PATH_SEGMENT.matcher(deploymentId).matches() == false || SAFE_PATH_SEGMENT.matcher(refId).matches() == false) {
            throw new IOException("admin console returned an unexpected deployment id or ref_id for cluster [" + clusterId + "]");
        }
        return new ClusterLocation(
            deploymentId,
            refId,
            URI.create(adminBaseUri + "/api/v1/deployments/" + deploymentId + "/elasticsearch/" + refId + "/proxy")
        );
    }
}
