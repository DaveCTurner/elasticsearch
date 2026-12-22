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
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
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
 * <p>The input is a directory laid out like the repository container, plus a list of repository-relative blob paths such as
 * {@code indices/<indexUUID>/<shardId>/__<blobId>} or {@code .../__<blobId>.part2}.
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
        List<SnapshotRef> snapshots
    ) {}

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

    public record Report(List<Finding> findings, List<IndexSummary> indexSummaries) {}

    private record ParsedPath(String path, String indexUuid, int shard, String canonicalBlobName) {}

    private static final ProjectRepo PROJECT_REPO = new ProjectRepo(ProjectId.DEFAULT, "incident-copy");

    private final Path root;

    public CorruptBlobAnalyser(Path root) {
        this.root = root;
    }

    public Report analyse(List<String> corruptBlobPaths) throws IOException {
        final RepositoryData repositoryData = readRepositoryData();
        final Map<String, IndexId> indicesById = new HashMap<>();
        for (IndexId indexId : repositoryData.getIndices().values()) {
            indicesById.put(indexId.getId(), indexId);
        }

        final Map<String, SnapshotId> snapshotsByName = new HashMap<>();
        for (SnapshotId snapshotId : repositoryData.getSnapshotIds()) {
            snapshotsByName.put(snapshotId.getName(), snapshotId);
        }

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
                    new Finding(path, Classification.INDEX_UNKNOWN, null, parsed.indexUuid(), parsed.shard(), null, null, List.of())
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
        return new Report(findings, summaries);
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

    private static ParsedPath parsePath(String path) {
        final String[] parts = path.strip().split("/");
        if (parts.length != 4
            || parts[0].equals("indices") == false
            || parts[3].startsWith(BlobStoreRepository.UPLOADED_DATA_BLOB_PREFIX) == false) {
            throw new IllegalArgumentException("not a shard data blob path: [" + path + "]");
        }
        return new ParsedPath(path.strip(), parts[1], Integer.parseInt(parts[2]), FileInfo.canonicalName(parts[3]));
    }

    public static List<String> readList(Path listFile) throws IOException {
        return Files.readAllLines(listFile)
            .stream()
            .map(String::strip)
            .filter(l -> l.isEmpty() == false && l.startsWith("#") == false)
            .toList();
    }

    public static String format(Report report) {
        final StringBuilder sb = new StringBuilder();
        final Map<Classification, Integer> counts = new TreeMap<>();
        for (Finding finding : report.findings()) {
            counts.merge(finding.classification(), 1, Integer::sum);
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
            sb.append('\n');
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
