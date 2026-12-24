/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshot.FileInfo;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshots;
import org.elasticsearch.index.snapshots.blobstore.SnapshotFiles;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.repositories.ProjectRepo;
import org.elasticsearch.repositories.RepositoryData;
import org.elasticsearch.repositories.ShardGeneration;
import org.elasticsearch.repositories.ShardGenerations;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.snapshots.AdminConsoleClusterLocator.ClusterLocation;
import org.elasticsearch.snapshots.ClusterInfoCollector.ClusterInfo;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * THROWAWAY incident tooling (do not merge): given a local copy of a snapshot repository's metadata, and a list of corrupt
 * {@code __<UUID>} data blobs, works out which shards, Lucene files and snapshots are affected, and which indices have a newer
 * snapshot that is unaffected.
 *
 * <p>Needs only {@code index.latest}, the latest root {@code index-N} ({@link RepositoryData}) and, for each shard that has a
 * corrupt blob, that shard's current {@code index-<gen>} ({@link BlobStoreIndexShardSnapshots}). No data blobs are read.
 *
 * <p>The input is a directory holding the repository metadata, plus a list of blob paths which must each carry a storage prefix
 * including the cluster ID, such as {@code snapshots/<clusterId>/indices/<indexUUID>/<shardId>/__<blobId>} or
 * {@code .../__<blobId>.part2}. The cluster ID is reported, and all paths in one analysis must share the same prefix.
 */
public class CorruptBlobAnalyser {

    /** What we could determine about a corrupt blob from the metadata alone. */
    public enum Classification {
        /** Referenced by the current shard generation: the listed snapshots cannot be restored for this shard. */
        REFERENCED,
        /** Not referenced by any snapshot in the current shard generation, e.g. left behind by a failed snapshot. */
        UNREFERENCED,
        /** The index UUID is not in {@link RepositoryData}, so the blob is not part of any live snapshot. */
        INDEX_UNKNOWN,
        /** The index is known but we have no usable shard-level metadata for the shard (missing from the copy, or unfinished). */
        SHARD_METADATA_UNAVAILABLE
    }

    public record SnapshotRef(String name, String uuid, SnapshotState state, long startMillis, String slmPolicy) {}

    public record Finding(
        String path,
        Classification classification,
        String indexName,
        String indexUuid,
        int shard,
        String physicalName,
        Long length,
        /** the Lucene footer checksum recorded in the shard snapshot metadata (base-36), or null if the blob was not matched */
        String checksum,
        List<SnapshotRef> snapshots
    ) {}

    /**
     * What an external scan of the blob store found for one blob: the size and the CRC32 it computed over the content against the CRC32
     * in the Lucene footer.
     *
     * @param status   the scanner's verdict, e.g. {@code CRC_MISMATCH}
     * @param size     blob size in bytes
     * @param computed CRC32 computed over the blob content (hex), as reported by the scan
     * @param footer   CRC32 stored in the blob's Lucene footer (hex)
     */
    public record BlobScanResult(String status, Long size, String computed, String footer, String account, String container) {}

    /** Per-index roll-up, the main input to deciding what to do. */
    public record IndexSummary(
        String indexName,
        String indexUuid,
        Set<Integer> affectedShards,
        List<SnapshotRef> affectedSnapshots,
        List<SnapshotRef> unaffectedSnapshots,
        /** Newest snapshot containing the index that is unaffected in every shard, or null if none. */
        SnapshotRef newestUnaffected
    ) {}

    /**
     * @param clusterId    the cluster ID taken from the blob path prefix (the last segment of the prefix)
     * @param location     where the cluster lives in the admin console, or null if no lookup was requested or it failed
     * @param locationNote why the lookup failed, or null if it succeeded or was not requested
     * @param clusterInfo  live cluster information gathered through the admin console proxy, or null if not requested or no location
     * @param scanResults  what the external CRC scan reported for each corrupt blob path, keyed by the path as listed (may be empty)
     */
    public record Report(
        String clusterId,
        ClusterLocation location,
        String locationNote,
        ClusterInfo clusterInfo,
        Map<String, BlobScanResult> scanResults,
        List<Finding> findings,
        List<IndexSummary> indexSummaries
    ) {}

    private record ParsedPath(String prefix, String indexUuid, int shard, String canonicalBlobName) {}

    private static final ProjectRepo PROJECT_REPO = new ProjectRepo(ProjectId.DEFAULT, "incident-copy");

    private final Path root;

    public CorruptBlobAnalyser(Path root) {
        this.root = root;
    }

    public Report analyse(List<String> corruptBlobPaths) throws IOException {
        return analyse(corruptBlobPaths, null);
    }

    /**
     * @param locator if non-null, used to resolve the cluster ID to its admin console proxy URI. A failed lookup is reported in
     *                {@link Report#locationNote()} and never fails the analysis, since the blob analysis does not depend on it.
     */
    public Report analyse(List<String> corruptBlobPaths, AdminConsoleClusterLocator locator) throws IOException {
        return analyse(corruptBlobPaths, locator, null);
    }

    /**
     * @param collector if non-null, and the cluster was located, used to gather read-only live cluster information about the affected
     *                  indices and snapshots. Like the locator it never fails the analysis: problems are listed in the report.
     */
    public Report analyse(List<String> corruptBlobPaths, AdminConsoleClusterLocator locator, ClusterInfoCollector collector)
        throws IOException {
        return analyse(corruptBlobPaths, locator, collector, Map.of());
    }

    /**
     * @param scanResults what an external CRC scan found for the listed blobs, keyed by blob path; used to cross-check the scan against
     *                    the length and checksum the snapshot metadata recorded for each file
     */
    public Report analyse(
        List<String> corruptBlobPaths,
        AdminConsoleClusterLocator locator,
        ClusterInfoCollector collector,
        Map<String, BlobScanResult> scanResults
    ) throws IOException {
        final RepositoryData repositoryData = readRepositoryData();
        final Map<String, IndexId> indicesById = new HashMap<>();
        for (IndexId indexId : repositoryData.getIndices().values()) {
            indicesById.put(indexId.getId(), indexId);
        }

        final Map<String, SnapshotId> snapshotsByName = new HashMap<>();
        for (SnapshotId snapshotId : repositoryData.getSnapshotIds()) {
            snapshotsByName.put(snapshotId.getName(), snapshotId);
        }

        final Set<String> prefixes = new TreeSet<>();
        for (String path : corruptBlobPaths) {
            prefixes.add(parsePath(path).prefix());
        }
        if (prefixes.size() > 1) {
            throw new IllegalArgumentException(
                "blob paths come from more than one cluster/repository prefix " + prefixes + ": analyse each separately"
            );
        }
        final String clusterId = prefixes.isEmpty() ? null : clusterIdOf(prefixes.iterator().next());
        // clusterId is only null for an empty list, which has nothing to report on

        final Map<String, BlobStoreIndexShardSnapshots> shardMetadataCache = new HashMap<>();
        final List<Finding> findings = new ArrayList<>();
        // indexUuid -> snapshot uuids affected, and shards affected
        final Map<String, Set<SnapshotId>> affectedSnapshotsByIndex = new TreeMap<>();
        final Map<String, Set<Integer>> affectedShardsByIndex = new TreeMap<>();

        for (String path : corruptBlobPaths) {
            final ParsedPath parsed = parsePath(path);
            final IndexId indexId = indicesById.get(parsed.indexUuid());
            if (indexId == null) {
                findings.add(
                    new Finding(path, Classification.INDEX_UNKNOWN, null, parsed.indexUuid(), parsed.shard(), null, null, null, List.of())
                );
                continue;
            }

            final BlobStoreIndexShardSnapshots shardSnapshots = readShardSnapshots(
                repositoryData,
                indexId,
                parsed.shard(),
                shardMetadataCache
            );
            if (shardSnapshots == null) {
                findings.add(
                    new Finding(
                        path,
                        Classification.SHARD_METADATA_UNAVAILABLE,
                        indexId.getName(),
                        indexId.getId(),
                        parsed.shard(),
                        null,
                        null,
                        null,
                        List.of()
                    )
                );
                continue;
            }

            FileInfo fileInfo = null;
            final Set<SnapshotId> referencing = new TreeSet<>();
            for (SnapshotFiles snapshotFiles : shardSnapshots) {
                for (FileInfo candidate : snapshotFiles.indexFiles()) {
                    if (candidate.name().equals(parsed.canonicalBlobName())) {
                        fileInfo = candidate;
                        final SnapshotId snapshotId = snapshotsByName.get(snapshotFiles.snapshot());
                        if (snapshotId != null) {
                            referencing.add(snapshotId);
                        }
                    }
                }
            }

            if (fileInfo == null) {
                findings.add(
                    new Finding(
                        path,
                        Classification.UNREFERENCED,
                        indexId.getName(),
                        indexId.getId(),
                        parsed.shard(),
                        null,
                        null,
                        null,
                        List.of()
                    )
                );
                continue;
            }

            findings.add(
                new Finding(
                    path,
                    Classification.REFERENCED,
                    indexId.getName(),
                    indexId.getId(),
                    parsed.shard(),
                    fileInfo.physicalName(),
                    fileInfo.length(),
                    fileInfo.checksum(),
                    referencing.stream().map(s -> snapshotRef(repositoryData, s)).toList()
                )
            );
            affectedSnapshotsByIndex.computeIfAbsent(indexId.getId(), k -> new TreeSet<>()).addAll(referencing);
            affectedShardsByIndex.computeIfAbsent(indexId.getId(), k -> new TreeSet<>()).add(parsed.shard());
        }

        final List<IndexSummary> summaries = new ArrayList<>();
        for (Map.Entry<String, Set<SnapshotId>> entry : affectedSnapshotsByIndex.entrySet()) {
            final IndexId indexId = indicesById.get(entry.getKey());
            final Set<SnapshotId> affected = entry.getValue();
            final List<SnapshotRef> affectedRefs = new ArrayList<>();
            final List<SnapshotRef> unaffectedRefs = new ArrayList<>();
            for (SnapshotId snapshotId : repositoryData.getSnapshots(indexId)) {
                (affected.contains(snapshotId) ? affectedRefs : unaffectedRefs).add(snapshotRef(repositoryData, snapshotId));
            }
            final Comparator<SnapshotRef> newestFirst = Comparator.comparingLong(SnapshotRef::startMillis).reversed();
            affectedRefs.sort(newestFirst);
            unaffectedRefs.sort(newestFirst);
            summaries.add(
                new IndexSummary(
                    indexId.getName(),
                    indexId.getId(),
                    affectedShardsByIndex.get(indexId.getId()),
                    affectedRefs,
                    unaffectedRefs,
                    // Only SUCCESS snapshots are useful replacements. Note that a snapshot is also "unaffected" if the corrupt list
                    // is merely incomplete, so this is only as good as the input list.
                    unaffectedRefs.stream().filter(s -> s.state() == SnapshotState.SUCCESS).findFirst().orElse(null)
                )
            );
        }
        ClusterLocation location = null;
        String locationNote = null;
        if (locator != null && clusterId != null) {
            try {
                location = locator.locate(clusterId);
            } catch (IOException e) {
                locationNote = e.getMessage();
            }
        }
        ClusterInfo clusterInfo = null;
        if (collector != null && location != null) {
            final Set<String> indexNames = new TreeSet<>();
            final Set<String> affectedSnapshotUuids = new TreeSet<>();
            for (IndexSummary summary : summaries) {
                indexNames.add(summary.indexName());
                summary.affectedSnapshots().forEach(snapshot -> affectedSnapshotUuids.add(snapshot.uuid()));
            }
            clusterInfo = collector.collect(clusterId, location, indexNames, affectedSnapshotUuids);
        }
        return new Report(clusterId, location, locationNote, clusterInfo, scanResults, findings, summaries);
    }

    private static SnapshotRef snapshotRef(RepositoryData repositoryData, SnapshotId snapshotId) {
        final RepositoryData.SnapshotDetails details = repositoryData.getSnapshotDetails(snapshotId);
        return new SnapshotRef(
            snapshotId.getName(),
            snapshotId.getUUID(),
            details == null ? null : details.getSnapshotState(),
            details == null ? -1 : details.getStartTimeMillis(),
            details == null ? null : details.getSlmPolicy()
        );
    }

    private RepositoryData readRepositoryData() throws IOException {
        final long generation = ByteBuffer.wrap(Files.readAllBytes(root.resolve(BlobStoreRepository.INDEX_LATEST_BLOB))).getLong();
        try (
            InputStream in = Files.newInputStream(root.resolve(BlobStoreRepository.INDEX_FILE_PREFIX + generation));
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, in)
        ) {
            return RepositoryData.snapshotsFromXContent(parser, generation, true);
        }
    }

    /** @return the shard's current {@code index-<gen>} contents, or {@code null} if it is not recorded or not in the copy */
    private BlobStoreIndexShardSnapshots readShardSnapshots(
        RepositoryData repositoryData,
        IndexId indexId,
        int shard,
        Map<String, BlobStoreIndexShardSnapshots> cache
    ) throws IOException {
        final String cacheKey = indexId.getId() + "/" + shard;
        if (cache.containsKey(cacheKey)) {
            return cache.get(cacheKey);
        }
        BlobStoreIndexShardSnapshots result = null;
        final ShardGeneration generation = repositoryData.shardGenerations().getShardGen(indexId, shard);
        if (generation != null
            && generation.equals(ShardGenerations.NEW_SHARD_GEN) == false
            && generation.equals(ShardGenerations.DELETED_SHARD_GEN) == false) {
            final Path blob = root.resolve("indices")
                .resolve(indexId.getId())
                .resolve(Integer.toString(shard))
                .resolve(BlobStoreRepository.SNAPSHOT_INDEX_PREFIX + generation.getGenerationUUID());
            try (InputStream in = Files.newInputStream(blob)) {
                result = BlobStoreRepository.INDEX_SHARD_SNAPSHOTS_FORMAT.deserialize(PROJECT_REPO, NamedXContentRegistry.EMPTY, in);
            } catch (NoSuchFileException e) {
                result = null;
            }
        }
        cache.put(cacheKey, result);
        return result;
    }

    /**
     * Parses {@code <prefix>/indices/<indexUUID>/<shardId>/__<blobId>[.partN]}, where the mandatory prefix is whatever the storage layout
     * puts in front of the repository root, e.g. {@code snapshots/<clusterId>}; its last segment is taken to be the cluster ID.
     */
    private static ParsedPath parsePath(String path) {
        final String[] parts = path.strip().split("/");
        final int n = parts.length;
        if (n < 5
            || parts[n - 4].equals("indices") == false
            || parts[n - 1].startsWith(BlobStoreRepository.UPLOADED_DATA_BLOB_PREFIX) == false) {
            throw new IllegalArgumentException(
                "not a shard data blob path of the form <prefix>/indices/<indexUUID>/<shardId>/__<blobId> (the prefix, e.g. "
                    + "snapshots/<clusterId>, is mandatory): ["
                    + path
                    + "]"
            );
        }
        final int shard;
        try {
            shard = Integer.parseInt(parts[n - 2]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("not a shard data blob path (bad shard id): [" + path + "]", e);
        }
        return new ParsedPath(
            String.join("/", Arrays.copyOfRange(parts, 0, n - 4)),
            parts[n - 3],
            shard,
            FileInfo.canonicalName(parts[n - 1])
        );
    }

    /** @return the part of the path in front of {@code indices/}, e.g. {@code snapshots/<clusterId>} */
    public static String prefixOf(String blobPath) {
        return parsePath(blobPath).prefix();
    }

    private static String clusterIdOf(String prefix) {
        return prefix.substring(prefix.lastIndexOf('/') + 1);
    }

    /**
     * Cross-checks an external scan of a blob against what the snapshot metadata recorded for the file. The known corruption (a duplicated
     * 64KiB block replacing another) leaves the length and the footer untouched and only breaks the CRC computed over the content, so a
     * blob matching that pattern is "consistent with the known corruption" and anything else is flagged as unexpected.
     */
    static String describeScan(Finding finding, BlobScanResult scan) {
        final StringBuilder sb = new StringBuilder();
        sb.append(scan.status()).append(" size=").append(scan.size()).append(" computed=").append(scan.computed());
        sb.append(" footer=").append(scan.footer());
        if (finding.classification() != Classification.REFERENCED || finding.checksum() == null) {
            return sb.append("; not matched to snapshot metadata, so no cross-check").toString();
        }
        final String recorded = hexChecksum(finding.checksum());
        sb.append("; recorded length=").append(finding.length()).append(" checksum=").append(recorded);

        final boolean multiPart = finding.path().contains(".part");
        final boolean lengthMatches = multiPart == false && finding.length() != null && finding.length().equals(scan.size());
        final boolean footerMatches = recorded != null && recorded.equalsIgnoreCase(scan.footer());
        final boolean crcBroken = scan.computed() != null && scan.computed().equalsIgnoreCase(scan.footer()) == false;

        final List<String> unexpected = new ArrayList<>();
        if (multiPart) {
            unexpected.add("multi-part blob: length not compared");
        } else if (lengthMatches == false) {
            unexpected.add("length differs from the recorded length (truncation or another fault, not a duplicated block)");
        }
        if (footerMatches == false) {
            unexpected.add("footer differs from the recorded checksum (the blob is not the file the snapshot recorded)");
        }
        if (crcBroken == false) {
            unexpected.add("computed CRC equals the footer (the scan found no mismatch)");
        }
        if (unexpected.isEmpty()) {
            return sb.append("; CONSISTENT with the known corruption: length and footer match the snapshot's record, content CRC does not")
                .toString();
        }
        return sb.append("; UNEXPECTED: ").append(String.join("; ", unexpected)).toString();
    }

    /** Lucene footer checksums are recorded in snapshot metadata as base-36 longs; scans report them as 8 hex digits. */
    static String hexChecksum(String base36) {
        try {
            return String.format(Locale.ROOT, "%08x", Long.parseLong(base36, Character.MAX_RADIX));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public static String format(Report report) {
        final StringBuilder sb = new StringBuilder();
        final Map<Classification, Integer> counts = new TreeMap<>();
        for (Finding finding : report.findings()) {
            counts.merge(finding.classification(), 1, Integer::sum);
        }
        if (report.clusterId() != null) {
            sb.append("== cluster: ").append(report.clusterId()).append('\n');
            if (report.location() != null) {
                sb.append("== deployment: ")
                    .append(report.location().deploymentId())
                    .append(" ref_id=")
                    .append(report.location().refId())
                    .append('\n')
                    .append("== proxy base URI: ")
                    .append(report.location().proxyBaseUri())
                    .append("  (append an Elasticsearch path, e.g. /_slm/policy; send X-Management-Request: true)\n");
            } else if (report.locationNote() != null) {
                sb.append("== deployment lookup failed: ").append(report.locationNote()).append('\n');
            }
            if (report.clusterInfo() != null) {
                ClusterInfoFormatter.formatCluster(sb, report.clusterInfo());
            }
        }
        sb.append("== blobs by classification: ").append(counts).append('\n');
        for (Finding f : report.findings()) {
            sb.append(f.classification()).append(' ').append(f.path());
            if (f.indexName() != null) {
                sb.append("  index=").append(f.indexName()).append(" shard=").append(f.shard());
            }
            if (f.physicalName() != null) {
                sb.append("  file=").append(f.physicalName()).append(" len=").append(f.length());
            }
            if (f.snapshots().isEmpty() == false) {
                sb.append("  snapshots=").append(f.snapshots().stream().map(SnapshotRef::name).toList());
            }
            final String liveMatch = ClusterInfoFormatter.liveMatch(report.clusterInfo(), f.indexName(), f.shard(), f.physicalName());
            if (liveMatch != null && f.classification() == Classification.REFERENCED) {
                sb.append("  ").append(liveMatch);
            }
            sb.append('\n');
            final BlobScanResult scan = report.scanResults().get(f.path());
            if (scan != null) {
                sb.append("   scan: ").append(describeScan(f, scan)).append('\n');
            }
        }
        sb.append("== per-index summary\n");
        for (IndexSummary s : report.indexSummaries()) {
            sb.append(s.indexName())
                .append(" shards=")
                .append(s.affectedShards())
                .append(" affected=")
                .append(s.affectedSnapshots().stream().map(SnapshotRef::name).toList())
                .append(" unaffected=")
                .append(s.unaffectedSnapshots().stream().map(SnapshotRef::name).toList())
                .append(" newestUnaffectedSuccess=")
                .append(s.newestUnaffected() == null ? "NONE (no good snapshot: needs live copy or salvage)" : s.newestUnaffected().name())
                .append('\n');
            if (report.clusterInfo() != null) {
                ClusterInfoFormatter.formatIndexLine(sb, report.clusterInfo(), s.indexName());
                final ForceMergeAdvice.Advice advice = ForceMergeAdvice.adviseFor(report, s);
                sb.append("   force-merge mitigation: ").append(advice.verdict()).append('\n');
                advice.lines().forEach(l -> sb.append("      ").append(l).append('\n'));
            }
        }
        return sb.toString();
    }

    /** Distinct snapshot names in the affected lists, handy for building the delete list once replacements are verified. */
    public static Set<String> affectedSnapshotNames(Report report) {
        final Set<String> names = new HashSet<>();
        for (IndexSummary s : report.indexSummaries()) {
            s.affectedSnapshots().forEach(r -> names.add(r.name()));
        }
        return names;
    }
}
