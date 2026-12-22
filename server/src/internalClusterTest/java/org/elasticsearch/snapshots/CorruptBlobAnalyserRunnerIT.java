/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.test.ESIntegTestCase;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * THROWAWAY: command-line entry point for {@link CorruptBlobAnalyser}. Does nothing unless {@code tests.corrupt.repo} and
 * {@code tests.corrupt.list} are set, e.g.
 *
 * <pre>
 * ./gradlew :server:internalClusterTest --tests org.elasticsearch.snapshots.CorruptBlobAnalyserRunnerIT \
 *   -Dtests.corrupt.repo=/path/to/metadata-copy -Dtests.corrupt.list=/path/to/corrupt-blobs.txt \
 *   [-Dtests.corrupt.report=/path/to/report.txt]
 * </pre>
 *
 * It extends {@link ESIntegTestCase} only to live in the {@code internalClusterTest} source set alongside the analyser; with
 * {@code numDataNodes = 0} no cluster is started.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 0)
public class CorruptBlobAnalyserRunnerIT extends ESIntegTestCase {

    public void testRunAnalysis() throws Exception {
        final String repo = System.getProperty("tests.corrupt.repo");
        final String list = System.getProperty("tests.corrupt.list");
        assumeTrue("set tests.corrupt.repo and tests.corrupt.list to run the analysis", repo != null && list != null);

        final List<String> corruptBlobs = CorruptBlobAnalyser.readList(Path.of(list));
        final CorruptBlobAnalyser.Report report = new CorruptBlobAnalyser(Path.of(repo)).analyse(corruptBlobs);
        final String formatted = CorruptBlobAnalyser.format(report);

        logger.info("--> read [{}] corrupt blob paths from [{}]; analysis of [{}]:\n{}", corruptBlobs.size(), list, repo, formatted);
        final String reportPath = System.getProperty("tests.corrupt.report");
        if (reportPath != null) {
            Files.writeString(Path.of(reportPath), formatted);
        }
    }
}
