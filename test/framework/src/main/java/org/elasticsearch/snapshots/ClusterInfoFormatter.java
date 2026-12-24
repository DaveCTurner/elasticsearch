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
import org.elasticsearch.snapshots.ClusterInfoCollector.IlmPolicyInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.LiveIndex;
import org.elasticsearch.snapshots.ClusterInfoCollector.MountInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.NodeInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.RepositoryInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.ShardCopySegments;
import org.elasticsearch.snapshots.ClusterInfoCollector.SlmPolicyInfo;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * THROWAWAY incident tooling (do not merge): renders {@link ClusterInfo} as report text and joins a corrupt file to the live segments of
 * its shard.
 */
final class ClusterInfoFormatter {

    private ClusterInfoFormatter() {}

    /** {@code _3a.cfs}, {@code _3a_1.fnm} and {@code _3a_1_Lucene90_0.dvd} all belong to segment {@code _3a}. */
    private static final Pattern SEGMENT_NAME = Pattern.compile("^(_[0-9a-z]+)(?:[._].*)?$");

    /**
     * Files whose name carries a lower-case base-36 generation after the segment name ({@code _3a_1.fnm}, {@code _3a_2.liv},
     * {@code _3a_1_Lucene90_0.dvd}). Such a file can be superseded by a newer generation while the segment itself lives on, so a live
     * segment of the same name does not prove the exact file is still on disk.
     */
    private static final Pattern GENERATION_SPECIFIC = Pattern.compile("^_[0-9a-z]+_[0-9a-z]+[._].*$");

    /** @return the Lucene segment a file belongs to, or null for files that are not segment files, such as {@code segments_N} */
    static String segmentNameOf(String physicalName) {
        if (physicalName == null) {
            return null;
        }
        final Matcher m = SEGMENT_NAME.matcher(physicalName);
        return m.matches() ? m.group(1) : null;
    }

    static boolean isGenerationSpecific(String physicalName) {
        return physicalName != null && GENERATION_SPECIFIC.matcher(physicalName).matches();
    }

    /** What the live cluster says about a corrupt file's segment. */
    static String liveMatch(ClusterInfo info, String indexName, int shard, String physicalName) {
        if (info == null || indexName == null) {
            return null;
        }
        final LiveIndex live = info.liveIndices().get(indexName);
        if (live == null) {
            return "live: not inspected";
        }
        if (live.exists() == false) {
            return "live: index absent from cluster (only snapshots hold this data)";
        }
        final String segment = segmentNameOf(physicalName);
        if (segment == null) {
            return "live: not a segment file (" + physicalName + ")";
        }
        if (live.segmentsByShard() == null) {
            return "live: segments unavailable";
        }
        final List<ShardCopySegments> copies = live.segmentsByShard().get(shard);
        if (copies == null || copies.isEmpty()) {
            return "live: no shard copies reported for shard " + shard;
        }
        final long with = copies.stream().filter(c -> c.segmentNames().contains(segment)).count();
        if (with == 0) {
            return "live: segment " + segment + " absent from all " + copies.size() + " copies (merged away; only snapshots hold it)";
        }
        return "live: segment "
            + segment
            + " present on "
            + with
            + "/"
            + copies.size()
            + " copies"
            + (copies.stream().anyMatch(c -> c.primary() && c.segmentNames().contains(segment)) ? " incl. primary" : ", NOT on primary")
            + (isGenerationSpecific(physicalName) ? "; generation-specific file, exact version may differ" : "");
    }

    /** Cluster-wide sections of the report. */
    static void formatCluster(StringBuilder sb, ClusterInfo info) {
        sb.append("== elasticsearch version: ").append(info.esVersion()).append("; nodes by version: ");
        final Map<String, Integer> byVersion = new TreeMap<>();
        for (NodeInfo n : info.nodes()) {
            byVersion.merge(String.valueOf(n.version()), 1, Integer::sum);
        }
        sb.append(byVersion).append('\n');

        final Map<String, Integer> byThreadPool = new TreeMap<>();
        for (NodeInfo n : info.nodes()) {
            byThreadPool.merge(n.azureThreadPool().isEmpty() ? "<unset>" : n.azureThreadPool().toString(), 1, Integer::sum);
        }
        sb.append("== repository_azure thread pool settings (value -> node count): ").append(byThreadPool).append('\n');

        for (RepositoryInfo r : info.repositories()) {
            sb.append("== repository ").append(r.name()).append(" type=").append(r.type()).append(' ').append(r.settings()).append('\n');
        }

        sb.append("== SLM status: ").append(info.slmStatus());
        for (String stat : List.of(
            "retention_runs",
            "retention_failed",
            "retention_timed_out",
            "total_snapshots_taken",
            "total_snapshots_failed",
            "total_snapshots_deleted",
            "total_snapshot_deletion_failures"
        )) {
            if (info.slmStats().get(stat) != null) {
                sb.append(' ').append(stat).append('=').append(info.slmStats().get(stat));
            }
        }
        sb.append('\n');
        for (SlmPolicyInfo p : info.slmPolicies()) {
            sb.append("   slm policy ")
                .append(p.name())
                .append(" repo=")
                .append(p.repository())
                .append(" schedule=")
                .append(p.schedule())
                .append(" retention{expire_after=")
                .append(p.expireAfter())
                .append(", min_count=")
                .append(p.minCount())
                .append(", max_count=")
                .append(p.maxCount())
                .append("} next=")
                .append(p.nextExecution())
                .append("\n      last_success=")
                .append(p.lastSuccess() == null ? "none" : p.lastSuccess())
                .append("\n      last_failure=")
                .append(p.lastFailure() == null ? "none" : p.lastFailure())
                .append('\n');
        }

        if (info.mounts().isEmpty() == false) {
            sb.append("== searchable-snapshot indices reading affected snapshots (live exposure, most urgent)\n");
            for (MountInfo m : info.mounts()) {
                sb.append("   ")
                    .append(m.liveIndex())
                    .append(" <- ")
                    .append(m.repository())
                    .append('/')
                    .append(m.snapshotName())
                    .append(" original=")
                    .append(m.originalIndex())
                    .append(m.partial() ? " (partial/frozen)" : " (fully mounted)")
                    .append("; ");
                appendLive(sb, info, m.live());
                sb.append('\n');
            }
        }

        if (info.errors().isEmpty() == false) {
            sb.append("== cluster inspection errors (those pieces are missing above)\n");
            info.errors().forEach(e -> sb.append("   ").append(e).append('\n'));
        }
    }

    /** One line about an affected index's live state, appended to its per-index summary. */
    static void formatIndexLine(StringBuilder sb, ClusterInfo info, String indexName) {
        final LiveIndex live = info.liveIndices().get(indexName);
        sb.append("   ");
        if (live == null) {
            sb.append("live: not inspected\n");
            return;
        }
        appendLive(sb, info, live);
        sb.append('\n');
    }

    private static void appendLive(StringBuilder sb, ClusterInfo info, LiveIndex live) {
        if (live.exists() == false) {
            sb.append("live: index absent from cluster");
            return;
        }
        sb.append("live: docs=")
            .append(live.docs())
            .append(" store=")
            .append(live.storeBytes())
            .append("B shards=")
            .append(live.shards())
            .append("p/")
            .append(live.replicas())
            .append('r')
            .append(" states=")
            .append(live.shardStateCounts());
        if (live.dataStream() != null) {
            final ClusterInfoCollector.DataStreamInfo ds = info.dataStreams().get(live.dataStream());
            sb.append(" dataStream=").append(live.dataStream());
            if (ds != null) {
                sb.append("{managedBy=").append(ds.managedBy()).append(", ilm=").append(ds.ilmPolicy());
                sb.append(", lifecycle=").append(ds.lifecycle());
                if (ds.writeIndex() == null) {
                    sb.append(", WRITE INDEX UNKNOWN");
                } else if (ds.writeIndex().equals(live.name())) {
                    sb.append(", THIS IS THE WRITE INDEX (still receiving writes)");
                } else {
                    sb.append(", not the write index (write index is ").append(ds.writeIndex()).append(')');
                }
                sb.append('}');
            }
        }
        if (live.ilmPolicy() != null) {
            sb.append(" ilm=").append(live.ilmPolicy()).append('/').append(live.ilmPhase()).append('/').append(live.ilmAction());
            sb.append('/').append(live.ilmStep()).append(" age=").append(live.ilmAge());
            final IlmPolicyInfo policy = info.ilmPolicies().get(live.ilmPolicy());
            if (policy != null) {
                sb.append(" deleteAfter=").append(policy.deleteMinAge() == null ? "never" : policy.deleteMinAge());
                if (Boolean.TRUE.equals(policy.deleteSearchableSnapshot())) {
                    sb.append(" (delete also deletes the searchable snapshot)");
                }
            }
            if (live.ilmFailedStep() != null) {
                sb.append(" FAILED_STEP=").append(live.ilmFailedStep());
            }
        } else {
            sb.append(" ilm=none");
        }
        for (String u : live.unassignedDetails()) {
            sb.append("\n      unassigned: ").append(u);
        }
    }
}
