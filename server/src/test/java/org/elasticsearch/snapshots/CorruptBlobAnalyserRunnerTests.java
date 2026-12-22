/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.test.ESTestCase;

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
 *   [-Dtests.corrupt.report=/path/to/report.txt]
 * </pre>
 */
public class CorruptBlobAnalyserRunnerTests extends ESTestCase {

    public void testRunAnalysis() throws Exception {
        final String repo = System.getProperty("tests.corrupt.repo");
        final String list = System.getProperty("tests.corrupt.list");
        assumeTrue("set tests.corrupt.repo and tests.corrupt.list to run the analysis", repo != null && list != null);

        final List<String> corruptBlobs = CorruptBlobAnalyser.readList(Path.of(list));

        // Paths always carry a storage prefix such as snapshots/<clusterId>; each distinct prefix is a separate repository.
        final Map<String, List<String>> byPrefix = new TreeMap<>();
        for (String blob : corruptBlobs) {
            byPrefix.computeIfAbsent(CorruptBlobAnalyser.prefixOf(blob), k -> new ArrayList<>()).add(blob);
        }

        final StringBuilder formatted = new StringBuilder();
        for (Map.Entry<String, List<String>> entry : byPrefix.entrySet()) {
            // The metadata copy may either mirror the prefix (<repo>/snapshots/<clusterId>/index.latest) or be rooted at the repository.
            final Path prefixed = Path.of(repo).resolve(entry.getKey());
            final Path root;
            if (Files.isDirectory(prefixed)) {
                root = prefixed;
            } else {
                assertEquals(
                    "metadata copy [" + repo + "] has no directory for prefix [" + entry.getKey() + "], so it must be a single repository",
                    1,
                    byPrefix.size()
                );
                root = Path.of(repo);
            }
            formatted.append(CorruptBlobAnalyser.format(new CorruptBlobAnalyser(root).analyse(entry.getValue()))).append('\n');
        }

        logger.info("--> read [{}] corrupt blob paths from [{}]; analysis of [{}]:\n{}", corruptBlobs.size(), list, repo, formatted);
        final String reportPath = System.getProperty("tests.corrupt.report");
        if (reportPath != null) {
            Files.writeString(Path.of(reportPath), formatted.toString());
        }
    }
}
