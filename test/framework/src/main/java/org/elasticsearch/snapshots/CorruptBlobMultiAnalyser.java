/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.snapshots.ClusterInfoCollector.MountInfo;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Classification;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.IndexSummary;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Report;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * THROWAWAY incident tooling (do not merge): runs {@link CorruptBlobAnalyser} over many repositories at once.
 *
 * <p>Corrupt blob paths carry a prefix such as {@code snapshots/<clusterId>}; each distinct prefix is a separate repository whose
 * metadata is expected at {@code <metadataRoot>/<prefix>/} (so that the layout mirrors the known-corrupt blob paths). As a convenience,
 * if the list has only one prefix and there is no such directory, {@code metadataRoot} itself is taken to be that repository's root.
 *
 * <p>A problem with one repository (missing or unreadable metadata, an unexpected exception) is recorded against it and never stops
 * the others from being analysed.
 */
public final class CorruptBlobMultiAnalyser {

    private CorruptBlobMultiAnalyser() {}

    /**
     * @param prefix  the blob path prefix identifying the repository, e.g. {@code snapshots/<clusterId>}
     * @param report  the analysis, or null if it failed
     * @param failure why the analysis failed, or null if it succeeded
     */
    public record ClusterResult(String prefix, Report report, String failure) {}

    /**
     * @param only if non-empty, only prefixes whose cluster ID (last path segment) is in this set are analysed; others are skipped
     */
    public static List<ClusterResult> analyseAll(
        Path metadataRoot,
        List<String> corruptBlobPaths,
        Set<String> only,
        AdminConsoleClusterLocator locator,
        ClusterInfoCollector collector
    ) {
        final Map<String, List<String>> byPrefix = new TreeMap<>();
        final List<ClusterResult> results = new ArrayList<>();
        for (String blob : corruptBlobPaths) {
            try {
                byPrefix.computeIfAbsent(CorruptBlobAnalyser.prefixOf(blob), k -> new ArrayList<>()).add(blob);
            } catch (IllegalArgumentException e) {
                // One malformed line must not hide every other repository's results.
                results.add(new ClusterResult("<unparseable line>", null, e.getMessage()));
            }
        }

        for (Map.Entry<String, List<String>> entry : byPrefix.entrySet()) {
            final String prefix = entry.getKey();
            final String clusterId = prefix.substring(prefix.lastIndexOf('/') + 1);
            if (only.isEmpty() == false && only.contains(clusterId) == false) {
                continue;
            }
            try {
                final Path prefixed = metadataRoot.resolve(prefix);
                final Path root;
                if (Files.isDirectory(prefixed)) {
                    root = prefixed;
                } else if (byPrefix.size() == 1) {
                    root = metadataRoot;
                } else {
                    throw new IOException("no metadata directory [" + prefixed + "] for prefix [" + prefix + "]");
                }
                results.add(new ClusterResult(prefix, new CorruptBlobAnalyser(root).analyse(entry.getValue(), locator, collector), null));
            } catch (IOException | RuntimeException e) {
                results.add(new ClusterResult(prefix, null, e.getClass().getSimpleName() + ": " + e.getMessage()));
            }
        }
        return results;
    }

    /** An overview across all repositories, followed by each repository's full report. */
    public static String format(List<ClusterResult> results) {
        final StringBuilder overview = new StringBuilder();
        final StringBuilder details = new StringBuilder();
        final StringBuilder noGoodSnapshot = new StringBuilder();
        final StringBuilder mountsAtRisk = new StringBuilder();
        final StringBuilder failures = new StringBuilder();
        int ok = 0;

        overview.append("cluster                           blobs  ref  unref  noIdx  noMeta  indices  noGoodSnap  mounts  azurePool\n");
        for (ClusterResult result : results) {
            if (result.report() == null) {
                failures.append("   ").append(result.prefix()).append(": ").append(result.failure()).append('\n');
                details.append("==== ").append(result.prefix()).append(": FAILED: ").append(result.failure()).append("\n\n");
                continue;
            }
            ok++;
            final Report report = result.report();
            final Map<Classification, Integer> counts = new TreeMap<>();
            report.findings().forEach(f -> counts.merge(f.classification(), 1, Integer::sum));
            int noGood = 0;
            for (IndexSummary summary : report.indexSummaries()) {
                if (summary.newestUnaffected() == null) {
                    noGood++;
                    noGoodSnapshot.append("   ")
                        .append(report.clusterId())
                        .append(' ')
                        .append(summary.indexName())
                        .append(" shards=")
                        .append(summary.affectedShards())
                        .append('\n');
                }
            }
            final int mounts = report.clusterInfo() == null ? 0 : report.clusterInfo().mounts().size();
            if (report.clusterInfo() != null) {
                for (MountInfo mount : report.clusterInfo().mounts()) {
                    mountsAtRisk.append("   ")
                        .append(report.clusterId())
                        .append(' ')
                        .append(mount.liveIndex())
                        .append(" <- ")
                        .append(mount.repository())
                        .append('/')
                        .append(mount.snapshotName())
                        .append('\n');
                }
            }
            overview.append(
                String.format(
                    Locale.ROOT,
                    "%-32s  %5d  %3d  %5d  %5d  %6d  %7d  %10d  %6s  %s%n",
                    report.clusterId(),
                    report.findings().size(),
                    counts.getOrDefault(Classification.REFERENCED, 0),
                    counts.getOrDefault(Classification.UNREFERENCED, 0),
                    counts.getOrDefault(Classification.INDEX_UNKNOWN, 0),
                    counts.getOrDefault(Classification.SHARD_METADATA_UNAVAILABLE, 0),
                    report.indexSummaries().size(),
                    noGood,
                    report.clusterInfo() == null ? "n/a" : String.valueOf(mounts),
                    azurePool(report)
                )
            );
            details.append("==== ").append(result.prefix()).append('\n').append(CorruptBlobAnalyser.format(report)).append('\n');
        }

        final StringBuilder out = new StringBuilder();
        out.append("== OVERVIEW: ").append(results.size()).append(" repositories, ").append(ok).append(" analysed, ");
        out.append(results.size() - ok).append(" failed\n");
        out.append(overview);
        if (noGoodSnapshot.length() > 0) {
            out.append("== indices with NO unaffected SUCCESS snapshot (need a live copy or salvage)\n").append(noGoodSnapshot);
        }
        if (mountsAtRisk.length() > 0) {
            out.append("== searchable-snapshot indices reading affected snapshots (live exposure)\n").append(mountsAtRisk);
        }
        if (failures.length() > 0) {
            out.append("== FAILED repositories (not analysed)\n").append(failures);
        }
        return out.append('\n').append(details).toString();
    }

    private static String azurePool(Report report) {
        if (report.clusterInfo() == null || report.clusterInfo().nodes().isEmpty()) {
            return "n/a";
        }
        final long unset = report.clusterInfo().nodes().stream().filter(n -> n.azureThreadPool().isEmpty()).count();
        return unset == 0 ? "set on all" : "unset on " + unset + "/" + report.clusterInfo().nodes().size();
    }
}
