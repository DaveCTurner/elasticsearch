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
import java.util.List;
import java.util.Set;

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
 * <p>When the admin URL is set, {@code -Dtests.corrupt.responses_dir=/path} is required: every raw API response (and each failed call) is
 * saved there as {@code <dir>/<clusterId>/NNN_<METHOD>_<path>.json}, with a {@code _manifest.tsv} listing every call, so the data can be
 * revisited later and not only as the summary in the report. The files are real cluster data and are created owner-readable only. The
 * {@code Authorization} header is never written.
 *
 * <p>The list may span many repositories: each distinct path prefix (for example {@code snapshots/<clusterId>}) is analysed separately,
 * with its metadata taken from {@code <tests.corrupt.repo>/<prefix>/} so that the layout mirrors the corrupt blob paths. A problem with
 * one repository is reported against it and does not stop the others, and the report starts with an overview across all of them. Use
 * {@code -Dtests.corrupt.only=<clusterId>[,<clusterId>...]} to rerun just some. The test fails at the end if any repository failed.
 *
 * <p>With the admin URL set the report also includes live cluster information gathered by read-only GETs through the management proxy
 * (versions, the {@code repository_azure} thread pool setting, repositories, SLM and ILM, searchable-snapshot mounts reading affected
 * snapshots, and each affected index's live state and segments). Disable it with {@code -Dtests.corrupt.inspect=false}, and cap the
 * number of indices inspected with {@code -Dtests.corrupt.max_indices=N} (default 100).
 *
 * <p>Alternatively, {@code -Dtests.corrupt.evidence=<dir>} scans a directory tree for {@code results.jsonl} files (blob CRC scan output),
 * takes the {@code CRC_MISMATCH} records as the corrupt blobs, analyses the metadata under {@code metadata/<account>/<container>} next to
 * each, cross-checks the scan's size/footer against the snapshot's record, and reports the scan's own coverage caveats.
 *
 * <p>Gradle may report the test task as up to date if only file contents or the environment changed; add {@code --rerun} to force it.
 */
public class CorruptBlobAnalyserRunnerTests extends ESTestCase {

    public void testRunAnalysis() throws Exception {
        final String evidence = System.getProperty("tests.corrupt.evidence");
        assumeTrue("set tests.corrupt.evidence to run the analysis", evidence != null);

        final String adminUrl = System.getProperty("tests.corrupt.admin_url");
        final AdminConsoleClusterLocator locator;
        final ClusterInfoCollector collector;
        final DirectoryResponseArchive archive;
        if (adminUrl == null) {
            locator = null;
            collector = null;
            archive = null;
        } else {
            final String responsesDir = System.getProperty("tests.corrupt.responses_dir");
            assertNotNull(
                "tests.corrupt.admin_url is set, so tests.corrupt.responses_dir must say where to keep the raw API responses",
                responsesDir
            );
            archive = new DirectoryResponseArchive(PathUtils.get(responsesDir));
            final String authorization = System.getenv("CORRUPT_ADMIN_AUTHORIZATION");
            assertNotNull(
                "tests.corrupt.admin_url is set, so the environment variable CORRUPT_ADMIN_AUTHORIZATION must hold the header",
                authorization
            );
            locator = AdminConsoleClusterLocator.overHttp(URI.create(adminUrl), authorization, archive);
            // Each affected index costs several proxied GETs, and the proxy is documented as management-only, so the count is capped.
            collector = Booleans.parseBoolean(System.getProperty("tests.corrupt.inspect", "true"))
                ? ClusterInfoCollector.overHttp(authorization, Integer.getInteger("tests.corrupt.max_indices", 100), archive)
                : null;
        }

        final String onlyProperty = System.getProperty("tests.corrupt.only", "");
        final Set<String> only = onlyProperty.isBlank() ? Set.of() : Set.of(onlyProperty.split(","));

        final List<CorruptBlobMultiAnalyser.ClusterResult> results = CorruptBlobMultiAnalyser.analyseEvidenceTree(
            PathUtils.get(evidence),
            only,
            locator,
            collector
        );
        final int corruptBlobCount = results.stream().mapToInt(r -> r.evidence() == null ? 0 : r.evidence().corruptBlobs().size()).sum();
        final String formatted = (archive == null
            ? ""
            : "== raw API responses saved under " + archive.root() + "/<clusterId>/ (see _manifest.tsv in each)\n")
            + CorruptBlobMultiAnalyser.format(results);

        logger.info("--> [{}] corrupt blob paths from [{}]; analysis:\n{}", corruptBlobCount, evidence, formatted);
        final String reportPath = System.getProperty("tests.corrupt.report");
        if (reportPath != null) {
            Files.writeString(PathUtils.get(reportPath), formatted);
        }
        // The full report has been written; fail afterwards so that a partly failed run is not mistaken for a clean one.
        final long failed = results.stream().filter(r -> r.failure() != null).count();
        assertEquals("[" + failed + "] repositories could not be analysed, see the report", 0, failed);
    }
}
