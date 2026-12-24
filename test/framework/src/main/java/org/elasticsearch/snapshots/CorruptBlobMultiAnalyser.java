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
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * THROWAWAY incident tooling (do not merge): runs {@link CorruptBlobAnalyser} over every repository found in an evidence tree (see
 * {@link EvidenceScan} for the layout), cross-checking the blob scan's findings against the repository metadata next to each
 * {@code results.jsonl}.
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
    public record ClusterResult(String prefix, Report report, String failure, EvidenceScan.EvidenceGroup evidence) {}

    /**
     * Analyses every {@code results.jsonl} found under {@code evidenceRoot} against the repository metadata next to it, cross-checking
     * each corrupt blob's scan result against the snapshot's own record of the file. One result per (results file, account, container,
     * repository prefix); a location whose scan found no corrupt blobs is reported with neither a report nor a failure.
     */
    public static List<ClusterResult> analyseEvidenceTree(
        Path evidenceRoot,
        Set<String> only,
        AdminConsoleClusterLocator locator,
        ClusterInfoCollector collector
    ) throws IOException {
        final List<ClusterResult> results = new ArrayList<>();
        for (EvidenceScan.EvidenceGroup group : EvidenceScan.scan(evidenceRoot)) {
            final Map<String, List<String>> byPrefix = new TreeMap<>();
            for (String blob : group.corruptBlobs()) {
                try {
                    byPrefix.computeIfAbsent(CorruptBlobAnalyser.prefixOf(blob), k -> new ArrayList<>()).add(blob);
                } catch (IllegalArgumentException e) {
                    results.add(new ClusterResult("<unparseable blob> " + group.label(), null, e.getMessage(), group));
                }
            }
            final String where = group.label() + " [" + group.account() + "/" + group.container() + "]";
            if (byPrefix.isEmpty()) {
                results.add(new ClusterResult(where, null, null, group));
                continue;
            }
            for (Map.Entry<String, List<String>> entry : byPrefix.entrySet()) {
                final String prefix = entry.getKey();
                final String clusterId = prefix.substring(prefix.lastIndexOf('/') + 1);
                if (only.isEmpty() == false && only.contains(clusterId) == false) {
                    continue;
                }
                try {
                    final Path root = group.metadataRoot().resolve(prefix);
                    if (Files.isDirectory(root) == false) {
                        throw new IOException("no metadata directory [" + root + "] for prefix [" + prefix + "]");
                    }
                    final Report report = new CorruptBlobAnalyser(root).analyse(entry.getValue(), locator, collector, group.scanResults());
                    results.add(new ClusterResult(prefix, report, null, group));
                } catch (IOException | RuntimeException e) {
                    results.add(new ClusterResult(prefix, null, e.getClass().getSimpleName() + ": " + e.getMessage(), group));
                }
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
        final Map<ForceMergeAdvice.Verdict, List<String>> mergeAdvice = new EnumMap<>(ForceMergeAdvice.Verdict.class);
        final StringBuilder evidenceWarnings = new StringBuilder();
        int ok = 0;
        int clean = 0;

        overview.append("cluster                           blobs  ref  unref  noIdx  noMeta  indices  noGoodSnap  mounts  azurePool\n");
        for (ClusterResult result : results) {
            if (result.report() == null && result.failure() == null) {
                clean++;
                details.append("==== ").append(result.prefix()).append(": scan found NO corrupt blobs\n");
                appendEvidence(details, result);
                details.append('\n');
                continue;
            }
            if (result.report() == null) {
                failures.append("   ").append(result.prefix()).append(": ").append(result.failure()).append('\n');
                details.append("==== ").append(result.prefix()).append(": FAILED: ").append(result.failure()).append('\n');
                appendEvidence(details, result);
                details.append('\n');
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
            ForceMergeAdvice.overview(report).forEach((v, l) -> mergeAdvice.computeIfAbsent(v, k -> new ArrayList<>()).addAll(l));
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
            details.append("==== ").append(result.prefix()).append('\n');
            appendEvidence(details, result);
            details.append(CorruptBlobAnalyser.format(report)).append('\n');
            if (result.evidence() != null && result.evidence().warnings().isEmpty() == false) {
                evidenceWarnings.append("   ").append(report.clusterId()).append(": ").append(result.evidence().warnings().size());
                evidenceWarnings.append(" warning(s), see its section below\n");
            }
        }

        final StringBuilder out = new StringBuilder();
        out.append("== OVERVIEW: ").append(results.size()).append(" repositories, ").append(ok).append(" analysed, ");
        out.append(results.size() - ok - clean).append(" failed, ").append(clean).append(" with no corrupt blobs\n");
        out.append(overview);
        if (noGoodSnapshot.length() > 0) {
            out.append("== indices with NO unaffected SUCCESS snapshot (need a live copy or salvage)\n").append(noGoodSnapshot);
        }
        if (mergeAdvice.isEmpty() == false) {
            out.append(
                "== force-merge to one segment (after a rollover if it is the write index): can it mitigate? (see each index below)\n"
            );
            mergeAdvice.forEach((v, l) -> l.forEach(i -> out.append("   ").append(v).append(": ").append(i).append('\n')));
        }
        if (mountsAtRisk.length() > 0) {
            out.append("== searchable-snapshot indices reading affected snapshots (live exposure)\n").append(mountsAtRisk);
        }
        if (evidenceWarnings.length() > 0) {
            out.append("== repositories whose scan evidence has caveats (do not treat the findings as complete)\n")
                .append(evidenceWarnings);
        }
        if (failures.length() > 0) {
            out.append("== FAILED repositories (not analysed)\n").append(failures);
        }
        return out.append('\n').append(details).toString();
    }

    private static void appendEvidence(StringBuilder out, ClusterResult result) {
        final EvidenceScan.EvidenceGroup evidence = result.evidence();
        if (evidence == null) {
            return;
        }
        out.append("   evidence: ").append(evidence.resultsDir()).append('\n');
        out.append("   scan records by status: ").append(evidence.statusCounts()).append('\n');
        evidence.notes().forEach(n -> out.append("   ").append(n).append('\n'));
        evidence.warnings().forEach(w -> out.append("   WARNING: ").append(w).append('\n'));
    }

    private static String azurePool(Report report) {
        if (report.clusterInfo() == null || report.clusterInfo().nodes().isEmpty()) {
            return "n/a";
        }
        final long unset = report.clusterInfo().nodes().stream().filter(n -> n.azureThreadPool().isEmpty()).count();
        return unset == 0 ? "set on all" : "unset on " + unset + "/" + report.clusterInfo().nodes().size();
    }
}
