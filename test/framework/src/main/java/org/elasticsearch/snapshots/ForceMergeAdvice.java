/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.snapshots.ClusterInfoCollector.ClusterInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.DataStreamInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.LiveIndex;
import org.elasticsearch.snapshots.ClusterInfoCollector.ShardCopySegments;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Classification;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Finding;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.IndexSummary;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Report;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * THROWAWAY incident tooling (do not merge): decides whether an affected index's corruption can be mitigated by force-merging it to one
 * segment (after a rollover if it is a data stream's write index).
 *
 * <p>The corrupt blob is a snapshot's copy of a segment file. A snapshot only uploads files that the primary's current commit holds, so
 * once the primary has rewritten the segment under a new name, new snapshots no longer reference the bad blob. A force-merge to one
 * segment forces that for every segment. It does not repair existing snapshots: they stay bad until SLM retention expires them.
 *
 * <p>This is only possible while the data is still in the cluster, which is why the verdict depends on the live segments of each
 * affected shard's primary. The cost of the merge is deliberately not weighed against the risk that a restore needs the corrupt snapshot.
 */
final class ForceMergeAdvice {

    private ForceMergeAdvice() {}

    enum Verdict {
        /** The primary still holds a segment that the bad blob belongs to, and merging would rewrite it. */
        FORCE_MERGE_WOULD_HELP,
        /**
         * No active copy holds any of the affected segments and every shard is settled (all copies STARTED, none relocating or missing), so
         * the bad blob cannot be referenced again, even after a promotion.
         */
        ALREADY_MERGED_AWAY,
        /** No active copy holds the segment, but a copy is unassigned, relocating or initialising and might still have it. */
        NOT_YET_SAFE,
        /** The bad segment is the only one, so a force-merge to one segment rewrites nothing. */
        FORCE_MERGE_IS_NO_OP,
        /** The live cluster cannot supply the data, or the information needed to say is missing. */
        NOT_APPLICABLE
    }

    record Advice(Verdict verdict, List<String> lines) {}

    static Advice adviseFor(Report report, IndexSummary summary) {
        final ClusterInfo info = report.clusterInfo();
        if (info == null) {
            return new Advice(Verdict.NOT_APPLICABLE, List.of("live cluster not inspected, so no merge advice is possible"));
        }
        final LiveIndex live = info.liveIndices().get(summary.indexName());
        final List<String> lines = new ArrayList<>();
        if (live == null) {
            return new Advice(Verdict.NOT_APPLICABLE, List.of("index was not inspected (over the inspection cap?)"));
        }
        if (live.exists() == false) {
            return new Advice(Verdict.NOT_APPLICABLE, List.of("index is gone from the cluster: only snapshots held this data"));
        }
        if (info.mounts().stream().anyMatch(m -> m.liveIndex().equals(summary.indexName()))) {
            return new Advice(Verdict.NOT_APPLICABLE, List.of("index is a searchable-snapshot mount: it reads the corrupt blob directly"));
        }
        if (live.segmentsByShard() == null) {
            return new Advice(
                Verdict.NOT_APPLICABLE,
                List.of("live segments unavailable, so cannot tell whether the bad segment is still live")
            );
        }

        // Every active copy matters, not just the primary: a replica that still holds the bad segment would, if promoted, snapshot the
        // bad blob again. A segment is only certainly gone once no active copy has it and the shard is settled (see below).
        final TreeSet<String> holders = new TreeSet<>();
        final TreeSet<String> primaryAlreadyClean = new TreeSet<>();
        final TreeSet<String> goneEverywhere = new TreeSet<>();
        final TreeSet<String> notSettled = new TreeSet<>();
        boolean onlySegment = false;
        boolean anyMultiSegment = false;
        boolean unknown = false;
        for (Finding f : report.findings()) {
            if (f.classification() != Classification.REFERENCED || summary.indexName().equals(f.indexName()) == false) {
                continue;
            }
            final String segment = ClusterInfoFormatter.segmentNameOf(f.physicalName());
            final List<ShardCopySegments> copies = live.segmentsByShard().get(f.shard());
            if (segment == null || copies == null || copies.isEmpty() || copies.stream().noneMatch(ShardCopySegments::primary)) {
                unknown = true;
                continue;
            }
            final String what = "shard " + f.shard() + " " + segment;
            final List<ShardCopySegments> with = copies.stream().filter(c -> c.segmentNames().contains(segment)).toList();
            if (with.isEmpty()) {
                goneEverywhere.add(what);
                if (copies.size() != (live.replicas() == null ? -1 : live.replicas() + 1)) {
                    notSettled.add(
                        "shard "
                            + f.shard()
                            + " reports "
                            + copies.size()
                            + " copies, expected "
                            + (live.replicas() == null ? "?" : live.replicas() + 1)
                    );
                }
                copies.stream()
                    .filter(c -> "STARTED".equals(c.state()) == false)
                    .forEach(c -> notSettled.add("shard " + f.shard() + " has a " + c.state() + " copy"));
                continue;
            }
            holders.add(what + " on " + with.stream().map(c -> c.primary() ? "primary" : "replica").sorted().toList());
            if (with.stream().anyMatch(ShardCopySegments::primary) == false) {
                primaryAlreadyClean.add(what);
            }
            for (ShardCopySegments c : with) {
                if (c.segmentNames().size() == 1) {
                    onlySegment = true;
                } else {
                    anyMultiSegment = true;
                }
            }
        }
        final boolean green = live.shardStateCounts() != null && live.shardStateCounts().keySet().equals(Set.of("STARTED"));
        if (green == false) {
            notSettled.add("index shard states are " + live.shardStateCounts() + ", not all STARTED");
        }

        final Verdict verdict;
        if (holders.isEmpty() == false && anyMultiSegment) {
            verdict = Verdict.FORCE_MERGE_WOULD_HELP;
            lines.add("bad segment(s) still held by active copies: " + holders);
            if (primaryAlreadyClean.isEmpty() == false) {
                lines.add(
                    "the primary has already dropped "
                        + primaryAlreadyClean
                        + ", so new snapshots are clean now, but a replica that still holds it would snapshot the bad blob again if promoted;"
                        + " force-merge rewrites it on every copy"
                );
            }
        } else if (holders.isEmpty() == false && onlySegment) {
            verdict = Verdict.FORCE_MERGE_IS_NO_OP;
            lines.add("the bad segment is its copy's only segment " + holders + ": merging to one segment would rewrite nothing");
        } else if (goneEverywhere.isEmpty() == false && unknown == false && notSettled.isEmpty()) {
            verdict = Verdict.ALREADY_MERGED_AWAY;
            lines.add(
                "no active copy holds " + goneEverywhere + " and all copies are STARTED, so the bad segment cannot come back via promotion"
            );
            lines.add("refresh the metadata copy and rerun to confirm that a clean snapshot now exists; no merge is needed");
        } else if (goneEverywhere.isEmpty() == false && unknown == false) {
            verdict = Verdict.NOT_YET_SAFE;
            lines.add(
                "no active copy holds "
                    + goneEverywhere
                    + ", but the shards are not settled, so a stale or recovering copy may still have it:"
            );
            notSettled.forEach(n -> lines.add("   " + n));
            lines.add("needs green health with no relocating copies (so stale copies are deleted); rerun once that holds");
        } else {
            verdict = Verdict.NOT_APPLICABLE;
            lines.add("could not match the bad file(s) to a segment on a primary copy");
        }

        if (verdict == Verdict.FORCE_MERGE_WOULD_HELP || verdict == Verdict.FORCE_MERGE_IS_NO_OP) {
            lines.add(
                summary.newestUnaffected() == null
                    ? "PRIORITY: no clean snapshot of this index exists, so a restore from any current snapshot would fail"
                    : "a clean snapshot exists (" + summary.newestUnaffected().name() + "), so a restore would not need the bad ones"
            );
        }
        if (verdict == Verdict.FORCE_MERGE_WOULD_HELP) {
            addSteps(info, live, summary.indexName(), lines);
        }
        return new Advice(verdict, lines);
    }

    private static void addSteps(ClusterInfo info, LiveIndex live, String index, List<String> lines) {
        final DataStreamInfo ds = live.dataStream() == null ? null : info.dataStreams().get(live.dataStream());
        if (live.dataStream() == null) {
            lines.add("not in a data stream: confirm nothing is still writing to it (check aliases / is_write_index) before merging");
        } else if (ds == null || ds.writeIndex() == null) {
            lines.add("write index of data stream [" + live.dataStream() + "] UNKNOWN: check it before merging");
        } else if (ds.writeIndex().equals(index)) {
            lines.add(
                "this IS the write index: POST /" + live.dataStream() + "/_rollover first, then merge once the new write index exists"
            );
        } else {
            lines.add("not the write index (that is " + ds.writeIndex() + "): safe to merge without a rollover");
        }
        lines.add(
            "then: POST /" + index + "/_forcemerge?max_num_segments=1&wait_for_completion=false  (poll the task; one index at a time)"
        );
        if (live.replicas() != null && live.replicas() == 0) {
            lines.add(
                "NO REPLICA: a merge that finds the live segment corrupt would fail the only copy of the shard (the recorded footer matching the scan suggests the local file is sound, but that is not proof)"
            );
        }
        lines.add(
            "afterwards: wait for the next SLM snapshot, refresh the metadata copy and rerun; old snapshots stay bad until retention expires them"
        );
    }

    /** Overview lines for indices in all reports, grouped by verdict. */
    static Map<Verdict, List<String>> overview(Report report) {
        final Map<Verdict, List<String>> byVerdict = new EnumMap<>(Verdict.class);
        for (IndexSummary s : report.indexSummaries()) {
            final Advice advice = adviseFor(report, s);
            byVerdict.computeIfAbsent(advice.verdict(), k -> new ArrayList<>())
                .add(report.clusterId() + " " + s.indexName() + (s.newestUnaffected() == null ? " (no clean snapshot)" : ""));
        }
        return byVerdict;
    }
}
