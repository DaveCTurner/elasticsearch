/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.test.ESTestCase;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * THROWAWAY: command-line entry point for {@link CorruptBlobAnalyser}. Does nothing unless {@code tests.corrupt.repo} and
 * {@code tests.corrupt.list} are set, e.g.
 *
 * <pre>
 * ./gradlew :server:test --tests org.elasticsearch.snapshots.CorruptBlobAnalyserRunnerTests \
 *   -Dtests.corrupt.repo=/path/to/metadata-copy -Dtests.corrupt.list=/path/to/corrupt-blobs.txt \
 *   [-Dtests.corrupt.report=/path/to/report.txt] \
 *   [-Dtests.corrupt.admin_url=https://adminconsole.example]
 * </pre>
 *
 * <p>If {@code tests.corrupt.admin_url} is set, each cluster ID found in the path prefixes is resolved against the admin console and
 * the report includes the cluster's proxy base URI. The full {@code Authorization} header value is taken from the environment variable
 * {@code CORRUPT_ADMIN_AUTHORIZATION}, never from a system property, so that it does not appear in the process list or Gradle's
 * command line. For example:
 *
 * <pre>
 * export CORRUPT_ADMIN_AUTHORIZATION="ApiKey $(security find-generic-password -s ADMIN_EC_API_KEY -w | jq -r .key)"
 * </pre>
 *
 * <p>With the admin URL set the report also includes live cluster information gathered by read-only GETs through the management proxy
 * (versions, the {@code repository_azure} thread pool setting, repositories, SLM and ILM, searchable-snapshot mounts reading affected
 * snapshots, and each affected index's live state and segments). Disable it with {@code -Dtests.corrupt.inspect=false}, and cap the
 * number of indices inspected with {@code -Dtests.corrupt.max_indices=N} (default 100).
 *
 * <p>Gradle may report the test task as up to date if only file contents or the environment changed; add {@code --rerun} to force it.
 */
public class CorruptBlobAnalyserRunnerTests extends ESTestCase {

    public void testRunAnalysis() throws Exception {
        final String repo = System.getProperty("tests.corrupt.repo");
        final String list = System.getProperty("tests.corrupt.list");
        assumeTrue("set tests.corrupt.repo and tests.corrupt.list to run the analysis", repo != null && list != null);

        final List<String> corruptBlobs = CorruptBlobAnalyser.readList(PathUtils.get(list));

        // Paths always carry a storage prefix such as snapshots/<clusterId>; each distinct prefix is a separate repository.
        final Map<String, List<String>> byPrefix = new TreeMap<>();
        for (String blob : corruptBlobs) {
            byPrefix.computeIfAbsent(CorruptBlobAnalyser.prefixOf(blob), k -> new ArrayList<>()).add(blob);
        }

        final String adminUrl = System.getProperty("tests.corrupt.admin_url");
        final AdminConsoleClusterLocator locator;
        final ClusterInfoCollector collector;
        if (adminUrl == null) {
            locator = null;
            collector = null;
        } else {
            final String authorization = System.getenv("CORRUPT_ADMIN_AUTHORIZATION");
            assertNotNull(
                "tests.corrupt.admin_url is set, so the environment variable CORRUPT_ADMIN_AUTHORIZATION must hold the header",
                authorization
            );
            locator = AdminConsoleClusterLocator.overHttp(URI.create(adminUrl), authorization);
            // Each affected index costs several proxied GETs, and the proxy is documented as management-only, so the count is capped.
            collector = Booleans.parseBoolean(System.getProperty("tests.corrupt.inspect", "true"))
                ? ClusterInfoCollector.overHttp(authorization, Integer.getInteger("tests.corrupt.max_indices", 100))
                : null;
        }

        final StringBuilder formatted = new StringBuilder();
        for (Map.Entry<String, List<String>> entry : byPrefix.entrySet()) {
            // The metadata copy may either mirror the prefix (<repo>/snapshots/<clusterId>/index.latest) or be rooted at the repository.
            final Path prefixed = PathUtils.get(repo).resolve(entry.getKey());
            final Path root;
            if (Files.isDirectory(prefixed)) {
                root = prefixed;
            } else {
                assertEquals(
                    "metadata copy [" + repo + "] has no directory for prefix [" + entry.getKey() + "], so it must be a single repository",
                    1,
                    byPrefix.size()
                );
                root = PathUtils.get(repo);
            }
            formatted.append(CorruptBlobAnalyser.format(new CorruptBlobAnalyser(root).analyse(entry.getValue(), locator, collector)))
                .append('\n');
        }

        logger.info("--> read [{}] corrupt blob paths from [{}]; analysis of [{}]:\n{}", corruptBlobs.size(), list, repo, formatted);
        final String reportPath = System.getProperty("tests.corrupt.report");
        if (reportPath != null) {
            Files.writeString(PathUtils.get(reportPath), formatted.toString());
        }
    }
}
