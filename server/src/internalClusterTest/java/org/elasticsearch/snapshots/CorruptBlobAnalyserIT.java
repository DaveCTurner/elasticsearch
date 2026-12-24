/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshot;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshot.FileInfo;
import org.elasticsearch.repositories.ProjectRepo;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Classification;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Finding;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Report;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.SnapshotRef;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * THROWAWAY: builds a real {@code fs} repository with several snapshots and merges, picks some data blobs to be "corrupt", and
 * checks {@link CorruptBlobAnalyser}'s metadata-only answers against ground truth computed independently from every per-snapshot
 * {@code snap-<uuid>.dat} blob (which the analyser never reads).
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1)
public class CorruptBlobAnalyserIT extends AbstractSnapshotIntegTestCase {

    /** Unlike {@code indexRandomDocs}, adds new documents (random ids) so that successive snapshots see different segment files. */
    private void addDocs(String index, int numDocs) {
        final IndexRequestBuilder[] builders = new IndexRequestBuilder[numDocs];
        for (int i = 0; i < numDocs; i++) {
            builders[i] = prepareIndex(index).setId(randomAlphaOfLength(12)).setSource("field1", randomAlphaOfLength(20));
        }
        indexRandom(true, builders);
        flushAndRefresh(index);
    }

    public void testAnalysisAgainstSyntheticRepository() throws Exception {
        final String repoName = "test-repo";
        final Path repoPath = randomRepoPath();
        createRepository(repoName, "fs", repoPath);

        final List<String> indices = List.of("idx-a", "idx-b", "idx-c");
        for (String index : indices) {
            createIndex(index, indexSettings(between(1, 2), 0).build());
            addDocs(index, between(50, 100));
        }
        createFullSnapshot(repoName, "snap-1");

        for (String index : indices) {
            addDocs(index, between(50, 100));
        }
        createFullSnapshot(repoName, "snap-2");

        // Merge idx-a away so that snap-1/snap-2 hold segment files that snap-3 does not reference.
        addDocs("idx-a", between(50, 100));
        assertNoFailures(indicesAdmin().prepareForceMerge("idx-a").setMaxNumSegments(1).get());
        createFullSnapshot(repoName, "snap-3");

        addDocs("idx-b", between(50, 100));
        createFullSnapshot(repoName, "snap-4");

        // Ground truth: for every snapshot x index x shard, read the per-snapshot blob and note which data blobs it uses.
        final Map<String, Set<String>> snapshotsUsingBlob = new HashMap<>(); // "indices/<uuid>/<shard>/<blob>" -> snapshot names
        final ProjectRepo projectRepo = new ProjectRepo(ProjectId.DEFAULT, "test-repo");
        final List<String> allDataBlobs = new ArrayList<>();
        try (Stream<Path> files = Files.walk(repoPath.resolve("indices"))) {
            for (Path p : files.filter(Files::isRegularFile).toList()) {
                final String name = p.getFileName().toString();
                final String rel = repoPath.relativize(p).toString();
                if (name.startsWith(BlobStoreRepository.UPLOADED_DATA_BLOB_PREFIX)) {
                    allDataBlobs.add(rel);
                } else if (name.startsWith(BlobStoreRepository.SNAPSHOT_PREFIX)) {
                    final Path shardDir = p.getParent();
                    final BlobStoreIndexShardSnapshot snapshot;
                    try (InputStream in = Files.newInputStream(p)) {
                        snapshot = BlobStoreRepository.INDEX_SHARD_SNAPSHOT_FORMAT.deserialize(
                            projectRepo,
                            NamedXContentRegistry.EMPTY,
                            in
                        );
                    }
                    for (FileInfo fileInfo : snapshot.indexFiles()) {
                        for (int part = 0; part < fileInfo.numberOfParts(); part++) {
                            final String key = repoPath.relativize(shardDir.resolve(fileInfo.partName(part))).toString();
                            snapshotsUsingBlob.computeIfAbsent(key, k -> new TreeSet<>()).add(snapshot.snapshot());
                        }
                    }
                }
            }
        }
        assertThat(allDataBlobs, not(empty()));

        // Declare roughly half the data blobs corrupt, plus one orphan and one blob from an index the repo has never heard of.
        Collections.shuffle(allDataBlobs, random());
        final List<String> corrupt = new ArrayList<>(allDataBlobs.subList(0, Math.max(1, allDataBlobs.size() / 2)));
        final String someShardDir = repoPath.relativize(repoPath.resolve(allDataBlobs.get(0)).getParent()).toString();
        final String orphan = someShardDir + "/__orphanblob";
        Files.writeString(repoPath.resolve(orphan), "left behind by a failed snapshot");
        final String unknownIndex = "indices/not-a-real-index-uuid/0/__whatever";
        corrupt.add(orphan);
        corrupt.add(unknownIndex);
        corrupt.replaceAll(p -> p.replace('\\', '/'));

        // The incident listing always carries a storage prefix including the cluster ID, so every path given to the analyser does too.
        final String clusterId = "6765ec22906f341ec74b6bad1ea25b1d";
        final String prefix = "snapshots/" + clusterId + "/";
        final List<String> listed = corrupt.stream().map(p -> prefix + p).toList();

        final Report report = new CorruptBlobAnalyser(repoPath).analyse(listed);
        logger.info("--> analysis report:\n{}", CorruptBlobAnalyser.format(report));

        assertThat(report.clusterId(), equalTo(clusterId));
        assertThat(report.findings(), hasSize(corrupt.size()));
        for (Finding finding : report.findings()) {
            assertThat(finding.path(), startsWith(prefix));
            final String unprefixed = finding.path().substring(prefix.length());
            if (unprefixed.equals(orphan)) {
                assertThat(finding.classification(), equalTo(Classification.UNREFERENCED));
            } else if (unprefixed.equals(unknownIndex)) {
                assertThat(finding.classification(), equalTo(Classification.INDEX_UNKNOWN));
            } else {
                assertThat(finding.path(), finding.classification(), equalTo(Classification.REFERENCED));
                final Set<String> expected = snapshotsUsingBlob.get(unprefixed);
                final Set<String> actual = new TreeSet<>(finding.snapshots().stream().map(SnapshotRef::name).toList());
                assertThat(finding.path(), actual, equalTo(expected));
            }
        }

        // With a locator the report also says where the cluster lives. The JsonPoster seam is stubbed because a real admin console needs
        // credentials and a network; AdminConsoleClusterLocatorTests covers the real HTTP client.
        final Report located = new CorruptBlobAnalyser(repoPath).analyse(
            listed,
            new AdminConsoleClusterLocator(
                URI.create("https://admin.example"),
                "ApiKey unused",
                (uri, auth, body) -> "{\"deployments\":[{\"id\":\"dep42\",\"resources\":{\"elasticsearch\":"
                    + "[{\"ref_id\":\"main-elasticsearch\",\"info\":{\"cluster_id\":\""
                    + clusterId
                    + "\"}}]}}]}"
            )
        );
        assertThat(located.location().deploymentId(), equalTo("dep42"));
        assertThat(
            located.location().proxyBaseUri().toString(),
            equalTo("https://admin.example/api/v1/deployments/dep42/elasticsearch/main-elasticsearch/proxy")
        );
        assertThat(located.locationNote(), equalTo(null));
        assertThat(
            CorruptBlobAnalyser.format(located),
            containsString("== proxy base URI: https://admin.example/api/v1/deployments/dep42")
        );

        // Live cluster information is joined into the report. The getter is stubbed (a real admin console needs credentials);
        // ClusterInfoCollectorTests covers the real HTTP client and the parsing of realistic responses.
        final Report inspected = new CorruptBlobAnalyser(repoPath).analyse(
            listed,
            new AdminConsoleClusterLocator(
                URI.create("https://admin.example"),
                "ApiKey unused",
                (uri, auth, body) -> "{\"deployments\":[{\"id\":\"dep42\",\"resources\":{\"elasticsearch\":"
                    + "[{\"ref_id\":\"main-elasticsearch\",\"info\":{\"cluster_id\":\""
                    + clusterId
                    + "\"}}]}}]}"
            ),
            new ClusterInfoCollector((uri, headers) -> {
                final String path = uri.getPath();
                if (path.endsWith("/proxy/")) {
                    return "{\"version\":{\"number\":\"9.9.9\"}}";
                } else if (path.contains("/_resolve/index/")) {
                    final String name = path.substring(path.lastIndexOf('/') + 1);
                    return "{\"indices\":[{\"name\":\"" + name + "\"}]}";
                }
                return "{}";
            }, 100)
        );
        final String inspectedText = CorruptBlobAnalyser.format(inspected);
        assertThat(inspectedText, containsString("== elasticsearch version: 9.9.9"));
        assertThat(inspected.clusterInfo().liveIndices().keySet(), equalTo(Set.of("idx-a", "idx-b", "idx-c")));
        for (String line : inspectedText.split("\n")) {
            if (line.startsWith("REFERENCED ")) {
                assertThat(line, containsString("live: "));
            }
        }

        // A failed lookup must not fail the analysis: the blob findings do not depend on it.
        final Report lookupFailed = new CorruptBlobAnalyser(repoPath).analyse(
            listed,
            new AdminConsoleClusterLocator(URI.create("https://admin.example"), "ApiKey unused", (uri, auth, body) -> {
                throw new IOException("admin console returned HTTP 503 for POST /api/v1/deployments/_search");
            })
        );
        assertThat(lookupFailed.location(), equalTo(null));
        assertThat(lookupFailed.locationNote(), containsString("HTTP 503"));
        assertThat(lookupFailed.findings(), equalTo(report.findings()));
        assertThat(CorruptBlobAnalyser.format(lookupFailed), containsString("== deployment lookup failed"));

        // Many repositories, laid out as the blob scanner leaves them: <dir>/results.jsonl (+ summary.json) next to
        // <dir>/metadata/<account>/<container>/snapshots/<clusterId>/. Cases: a consistent scan, a scan that disagrees with the snapshot's
        // record plus an unknown status and an incomplete summary, a scan with no summary, a scan that found nothing, and a scan whose
        // metadata was never fetched.
        final Path evidence = createTempDir();
        final String clusterA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        final String clusterB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        final String clusterClean = "dddddddddddddddddddddddddddddddd";
        final String clusterMissing = "cccccccccccccccccccccccccccccccc";
        final Map<String, Finding> referenced = new HashMap<>();
        for (Finding f : report.findings()) {
            if (f.classification() == Classification.REFERENCED) {
                referenced.put(f.path().substring(prefix.length()), f);
            }
        }
        final String okLine = "{\"cluster_id\":\"x\",\"blob\":\"snapshots/x/indices/u/0/__ok\",\"status\":\"OK\",\"size\":1,"
            + "\"computed\":\"00000001\",\"footer\":\"00000001\",\"account\":\"acct\",\"container\":\"cont\"}";
        for (String cluster : List.of(clusterA, clusterB, clusterClean, clusterMissing)) {
            final Path dir = evidence.resolve("region").resolve(cluster);
            Files.createDirectories(dir);
            final List<String> lines = new ArrayList<>();
            lines.add(okLine);
            if (cluster.equals(clusterClean) == false) {
                for (String blob : corrupt) {
                    final Finding f = referenced.get(blob);
                    // A is consistent with the snapshot's record; B claims a different size and footer; the rest are arbitrary.
                    final long size = f == null ? 5 : cluster.equals(clusterB) ? f.length() + 1 : f.length();
                    final String footer = f == null ? "00000002"
                        : cluster.equals(clusterB) ? "ffffffff"
                        : CorruptBlobAnalyser.hexChecksum(f.checksum());
                    lines.add(
                        "{\"cluster_id\":\""
                            + cluster
                            + "\",\"blob\":\"snapshots/"
                            + cluster
                            + "/"
                            + blob
                            + "\",\"status\":\"CRC_MISMATCH\",\"size\":"
                            + size
                            + ",\"computed\":\"00000003\",\"footer\":\""
                            + footer
                            + "\",\"account\":\"acct\",\"container\":\"cont\"}"
                    );
                }
            }
            if (cluster.equals(clusterB)) {
                lines.add(okLine.replace("\"OK\"", "\"READ_ERROR\"").replace("__ok", "__broken"));
            }
            Files.write(dir.resolve("results.jsonl"), lines);
            if (cluster.equals(clusterB) == false) {
                Files.writeString(
                    dir.resolve("summary.json"),
                    "{\"cluster_id\":\""
                        + cluster
                        + "\",\"verdict\":\"v\",\"coverage\":\"complete\",\"evidence\":\"complete\",\"storage_locations\":["
                        + "{\"account\":\"acct\",\"container\":\"cont\",\"status\":\"s\",\"coverage\":\"complete\","
                        + "\"metadata\":\"complete\",\"exit_code\":0,\"scanned\":1,\"listed\":{\"unverified_parts\":0}}]}"
                );
            }
            if (cluster.equals(clusterMissing) == false) {
                final Path metadata = dir.resolve("metadata").resolve("acct").resolve("cont").resolve("snapshots").resolve(cluster);
                try (Stream<Path> files = Files.walk(repoPath)) {
                    for (Path p : files.filter(Files::isRegularFile).toList()) {
                        if (p.getFileName().toString().startsWith(BlobStoreRepository.UPLOADED_DATA_BLOB_PREFIX) == false) {
                            final Path dest = metadata.resolve(repoPath.relativize(p).toString());
                            Files.createDirectories(dest.getParent());
                            Files.copy(p, dest);
                        }
                    }
                }
            }
        }

        final List<CorruptBlobMultiAnalyser.ClusterResult> results = CorruptBlobMultiAnalyser.analyseEvidenceTree(
            evidence,
            Set.of(),
            null,
            null
        );
        assertThat(results, hasSize(4));
        for (var result : results) {
            final String text = CorruptBlobMultiAnalyser.format(List.of(result));
            if (result.prefix().endsWith(clusterA)) {
                assertThat(result.failure(), equalTo(null));
                assertThat(result.report().findings(), hasSize(corrupt.size()));
                assertThat(result.report().clusterId(), equalTo(clusterA));
                assertThat(text, containsString("CONSISTENT with the known corruption"));
                assertThat(text, not(containsString("UNEXPECTED")));
                // The only caveat is that the fixture has no metadata-reports directory.
                assertThat(text, containsString("WARNING: no metadata-reports found"));
                assertThat(text, not(containsString("summary.json")));
            } else if (result.prefix().endsWith(clusterB)) {
                assertThat(result.failure(), equalTo(null));
                assertThat(text, containsString("UNEXPECTED"));
                assertThat(text, not(containsString("CONSISTENT with")));
                assertThat(text, containsString("no readable summary.json"));
                assertThat(text, containsString("READ_ERROR=1"));
            } else if (result.prefix().endsWith(clusterMissing)) {
                assertThat(result.report(), equalTo(null));
                assertThat(result.failure(), containsString("no metadata directory"));
            } else {
                assertThat(result.prefix(), containsString(clusterClean));
                assertThat(result.report(), equalTo(null));
                assertThat(result.failure(), equalTo(null));
                assertThat(text, containsString("scan found NO corrupt blobs"));
            }
        }
        final String overview = CorruptBlobMultiAnalyser.format(results);
        assertThat(overview, containsString("== OVERVIEW: 4 repositories, 2 analysed, 1 failed, 1 with no corrupt blobs"));
        assertThat(overview, containsString("== FAILED repositories (not analysed)"));
        assertThat(overview, containsString("scan evidence has caveats"));

        // Rerunning just one repository.
        final var onlyB = CorruptBlobMultiAnalyser.analyseEvidenceTree(evidence, Set.of(clusterB), null, null);
        assertThat(onlyB.stream().filter(r -> r.report() != null).map(r -> r.report().clusterId()).toList(), equalTo(List.of(clusterB)));

        // The prefix is mandatory: a bare repository-relative path is rejected, not silently accepted.
        expectThrows(IllegalArgumentException.class, () -> new CorruptBlobAnalyser(repoPath).analyse(corrupt));

        // Mixed prefixes mean mixed repositories, which must be rejected rather than silently analysed against one repo.
        expectThrows(
            IllegalArgumentException.class,
            () -> new CorruptBlobAnalyser(repoPath).analyse(List.of("snapshots/aaa/" + corrupt.get(0), "snapshots/bbb/" + corrupt.get(0)))
        );

        // Index roll-up must be consistent with the per-blob findings: affected + unaffected = all snapshots of the index.
        for (var summary : report.indexSummaries()) {
            assertThat(summary.affectedSnapshots(), not(empty()));
            assertThat(summary.affectedShards(), not(empty()));
            final Set<String> all = new TreeSet<>();
            summary.affectedSnapshots().forEach(s -> all.add(s.name()));
            summary.unaffectedSnapshots().forEach(s -> all.add(s.name()));
            assertThat(all.size(), equalTo(summary.affectedSnapshots().size() + summary.unaffectedSnapshots().size()));
        }
    }
}
