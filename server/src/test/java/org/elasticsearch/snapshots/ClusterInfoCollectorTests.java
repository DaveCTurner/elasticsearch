/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import com.sun.net.httpserver.HttpServer;

import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.mocksocket.MockHttpServer;
import org.elasticsearch.snapshots.AdminConsoleClusterLocator.ClusterLocation;
import org.elasticsearch.snapshots.ClusterInfoCollector.ClusterInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.LiveIndex;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Classification;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Finding;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.IndexSummary;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.Report;
import org.elasticsearch.snapshots.CorruptBlobAnalyser.SnapshotRef;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Drives the real {@link ClusterInfoCollector#overHttp} client against a loopback server that stands in for the admin console's
 * management proxy and serves canned, realistically shaped Elasticsearch responses, since the real thing needs credentials and a network.
 */
@SuppressForbidden(reason = "use a http server")
public class ClusterInfoCollectorTests extends ESTestCase {

    private static final String AUTH = "ApiKey s3cr3t-value-that-must-never-leak";
    private static final String MOUNT_SNAPSHOT_UUID = "uuid-of-affected-snapshot";

    private HttpServer httpServer;
    /** path (below the proxy base) to response body; anything else is a 404 */
    private final Map<String, String> routes = new ConcurrentHashMap<>();
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private final List<String> badRequests = new CopyOnWriteArrayList<>();

    @Before
    public void startServer() throws Exception {
        httpServer = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        httpServer.createContext("/proxy", exchange -> {
            final String path = exchange.getRequestURI().getPath().substring("/proxy".length());
            requests.add(exchange.getRequestMethod() + " " + path);
            if ("GET".equals(exchange.getRequestMethod()) == false
                || "true".equals(exchange.getRequestHeaders().getFirst("X-Management-Request")) == false
                || AUTH.equals(exchange.getRequestHeaders().getFirst("Authorization")) == false) {
                badRequests.add(exchange.getRequestMethod() + " " + path);
            }
            final String body = routes.get(path.isEmpty() ? "/" : path);
            final byte[] bytes = (body == null ? "{}" : body).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(body == null ? 404 : 200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        httpServer.start();
        registerClusterRoutes();
    }

    @After
    public void stopServer() {
        httpServer.stop(0);
    }

    private ClusterLocation location() {
        return new ClusterLocation(
            "dep",
            "main-elasticsearch",
            URI.create("http://" + httpServer.getAddress().getHostString() + ":" + httpServer.getAddress().getPort() + "/proxy")
        );
    }

    private void registerClusterRoutes() {
        routes.put("/", "{\"version\":{\"number\":\"9.2.1\"}}");
        routes.put(
            "/_nodes/settings",
            "{\"nodes\":{\"n1\":{\"name\":\"instance-0\",\"version\":\"9.2.1\","
                + "\"settings\":{\"thread_pool\":{\"repository_azure\":{\"max\":\"8\"}}}},"
                + "\"n2\":{\"name\":\"instance-1\",\"version\":\"9.2.1\"}}}"
        );
        routes.put(
            "/_snapshot",
            "{\"found-snapshots\":{\"type\":\"azure\",\"settings\":{\"container\":\"c\",\"base_path\":\"snapshots/x\",\"readonly\":\"false\"}}}"
        );
        routes.put("/_slm/status", "{\"operation_mode\":\"RUNNING\"}");
        routes.put("/_slm/stats", "{\"retention_runs\":5,\"total_snapshots_deleted\":10}");
        routes.put(
            "/_slm/policy",
            "{\"cloud-snapshot-policy\":{\"policy\":{\"schedule\":\"0 */30 * * * ?\",\"repository\":\"found-snapshots\","
                + "\"retention\":{\"expire_after\":\"30d\",\"min_count\":5,\"max_count\":100}},"
                + "\"last_success\":{\"snapshot_name\":\"cloud-snapshot-1\",\"time\":1700000000000},"
                + "\"next_execution\":\"2026-12-22T12:00:00Z\"}}"
        );
        routes.put(
            "/_ilm/policy",
            "{\"logs\":{\"policy\":{\"phases\":{\"hot\":{\"min_age\":\"0ms\",\"actions\":{}},"
                + "\"cold\":{\"min_age\":\"7d\",\"actions\":{\"searchable_snapshot\":{\"snapshot_repository\":\"r\"}}},"
                + "\"delete\":{\"min_age\":\"30d\",\"actions\":{\"delete\":{\"delete_searchable_snapshot\":true}}}}}}}"
        );
        // One mount reads an affected snapshot (and so is reported), the other reads an unrelated one (and is not).
        routes.put(
            "/_settings",
            "{\"restored-idx-a\":{\"settings\":{\"index\":{\"store\":{\"type\":\"snapshot\",\"snapshot\":{"
                + "\"repository_name\":\"found-snapshots\",\"snapshot_name\":\"snap-1\",\"snapshot_uuid\":\""
                + MOUNT_SNAPSHOT_UUID
                + "\",\"index_name\":\"idx-a\",\"partial\":\"false\"}}}}},"
                + "\"unrelated-mount\":{\"settings\":{\"index\":{\"store\":{\"type\":\"snapshot\",\"snapshot\":{"
                + "\"repository_name\":\"found-snapshots\",\"snapshot_name\":\"other\",\"snapshot_uuid\":\"someone-elses\","
                + "\"index_name\":\"x\"}}}}}}"
        );
    }

    /** Registers everything {@code inspect} asks about one live index. */
    private void serveLiveIndex(String index, String dataStream, boolean withSegments) {
        routes.put(
            "/_resolve/index/" + index,
            "{\"indices\":[{\"name\":\""
                + index
                + "\",\"attributes\":[\"open\"]"
                + (dataStream == null ? "" : ",\"data_stream\":\"" + dataStream + "\"")
                + "}],\"aliases\":[],\"data_streams\":[]}"
        );
        routes.put(
            "/" + index + "/_stats/docs,store",
            "{\"indices\":{\"" + index + "\":{\"primaries\":{\"docs\":{\"count\":42}},\"total\":{\"store\":{\"size_in_bytes\":1234}}}}}"
        );
        routes.put(
            "/" + index + "/_settings",
            "{\""
                + index
                + "\":{\"settings\":{\"index\":{\"creation_date\":\"1700000000000\",\"number_of_shards\":\"2\","
                + "\"number_of_replicas\":\"1\",\"lifecycle\":{\"name\":\"logs\"}}}}}"
        );
        routes.put(
            "/" + index + "/_ilm/explain",
            "{\"indices\":{\""
                + index
                + "\":{\"managed\":true,\"policy\":\"logs\",\"phase\":\"cold\",\"action\":\"searchable_snapshot\","
                + "\"step\":\"wait-for-index-color\",\"age\":\"8d\",\"failed_step\":\"mount-snapshot\"}}}"
        );
        routes.put(
            "/_cat/shards/" + index,
            "[{\"index\":\""
                + index
                + "\",\"shard\":\"0\",\"prirep\":\"p\",\"state\":\"STARTED\"},"
                + "{\"index\":\""
                + index
                + "\",\"shard\":\"0\",\"prirep\":\"r\",\"state\":\"STARTED\"},"
                + "{\"index\":\""
                + index
                + "\",\"shard\":\"1\",\"prirep\":\"p\",\"state\":\"UNASSIGNED\","
                + "\"unassigned.reason\":\"ALLOCATION_FAILED\",\"unassigned.details\":\"failed shard on node, CorruptIndexException\"}]"
        );
        if (withSegments) {
            routes.put(
                "/" + index + "/_segments",
                "{\"indices\":{\""
                    + index
                    + "\":{\"shards\":{"
                    + "\"0\":[{\"routing\":{\"primary\":true,\"state\":\"STARTED\"},\"segments\":{\"_0\":{\"num_docs\":1},\"_1\":{\"num_docs\":2}}},"
                    + "{\"routing\":{\"primary\":false,\"state\":\"STARTED\"},\"segments\":{\"_0\":{\"num_docs\":1}}}],"
                    + "\"1\":[{\"routing\":{\"primary\":true,\"state\":\"STARTED\"},\"segments\":{\"_2\":{\"num_docs\":3}}}]}}}}"
            );
        }
    }

    private ClusterInfo collect(int maxIndices, String... indices) {
        return ClusterInfoCollector.overHttp(AUTH, maxIndices)
            .collect("cluster-1", location(), List.of(indices), Set.of(MOUNT_SNAPSHOT_UUID));
    }

    private static Finding referenced(String index, int shard, String physicalName) {
        return new Finding("p/" + physicalName, Classification.REFERENCED, index, "uuid", shard, physicalName, 10L, "1", List.of());
    }

    private static IndexSummary summary(String index, Set<Integer> shards, SnapshotRef newestUnaffected) {
        return new IndexSummary(index, "uuid", shards, List.of(), List.of(), newestUnaffected);
    }

    /**
     * Uses the stubbed cluster, whose primaries hold: shard 0 segments {_0, _1}, shard 1 segment {_2} only. The stubbed data stream's
     * write index is .ds-logs-000002, so .ds-logs-000001 has rolled over.
     */
    public void testForceMergeAdvice() {
        serveLiveIndex("idx-live", null, true);
        serveLiveIndex(".ds-logs-000001", "logs", true);
        serveLiveIndex(".ds-logs-000002", "logs", true);
        routes.put(
            "/_data_stream/logs",
            "{\"data_streams\":[{\"name\":\"logs\",\"indices\":[{\"index_name\":\".ds-logs-000001\"},{\"index_name\":\".ds-logs-000002\"}]}]}"
        );
        // Two settled indices (every copy STARTED): in one no copy has _9, in the other only the replica still has _0.
        for (String settled : List.of("idx-settled", "idx-replica-only")) {
            serveLiveIndex(settled, null, true);
            routes.put(
                "/_cat/shards/" + settled,
                "[{\"index\":\""
                    + settled
                    + "\",\"shard\":\"0\",\"prirep\":\"p\",\"state\":\"STARTED\"},"
                    + "{\"index\":\""
                    + settled
                    + "\",\"shard\":\"0\",\"prirep\":\"r\",\"state\":\"STARTED\"}]"
            );
        }
        routes.put(
            "/idx-replica-only/_segments",
            "{\"indices\":{\"idx-replica-only\":{\"shards\":{\"0\":["
                + "{\"routing\":{\"primary\":true,\"state\":\"STARTED\"},\"segments\":{\"_5\":{\"num_docs\":1},\"_6\":{\"num_docs\":2}}},"
                + "{\"routing\":{\"primary\":false,\"state\":\"STARTED\"},\"segments\":{\"_0\":{\"num_docs\":1},\"_1\":{\"num_docs\":2}}}]}}}}"
        );
        final ClusterInfo info = collect(100, "idx-live", ".ds-logs-000001", ".ds-logs-000002", "idx-settled", "idx-replica-only");
        final List<Finding> findings = List.of(
            referenced(".ds-logs-000001", 0, "_1.cfs"),
            referenced(".ds-logs-000002", 0, "_1.cfs"),
            referenced("idx-live", 0, "_9.cfs"),
            referenced("idx-live", 1, "_2.cfs")
        );
        final SnapshotRef clean = new SnapshotRef("clean-one", "u", null, 0L, null);
        final Report noClean = new Report(
            "cluster-1",
            null,
            null,
            info,
            Map.of(),
            findings,
            List.of(
                summary(".ds-logs-000001", Set.of(0), null),
                summary(".ds-logs-000002", Set.of(0), clean),
                summary("idx-live", Set.of(0, 1), null)
            )
        );
        final var byIndex = noClean.indexSummaries().stream().collect(Collectors.toMap(IndexSummary::indexName, x -> x));

        // Rolled-over backing index, bad segment still on a primary that has other segments: merge directly, and it is a priority.
        final var rolledOver = ForceMergeAdvice.adviseFor(noClean, byIndex.get(".ds-logs-000001"));
        assertThat(rolledOver.verdict(), equalTo(ForceMergeAdvice.Verdict.FORCE_MERGE_WOULD_HELP));
        final String rolledOverText = String.join("\n", rolledOver.lines());
        assertThat(rolledOverText, containsString("not the write index"));
        assertThat(rolledOverText, containsString("PRIORITY: no clean snapshot"));
        assertThat(rolledOverText, containsString("POST /.ds-logs-000001/_forcemerge?max_num_segments=1&wait_for_completion=false"));
        assertThat(rolledOverText, not(containsString("_rollover")));

        // The write index needs a rollover first, and a clean snapshot lowers the priority rather than the verdict.
        final var writeIndex = ForceMergeAdvice.adviseFor(noClean, byIndex.get(".ds-logs-000002"));
        assertThat(writeIndex.verdict(), equalTo(ForceMergeAdvice.Verdict.FORCE_MERGE_WOULD_HELP));
        final String writeIndexText = String.join("\n", writeIndex.lines());
        assertThat(writeIndexText, containsString("this IS the write index: POST /logs/_rollover first"));
        assertThat(writeIndexText, containsString("a clean snapshot exists (clean-one)"));
        assertThat(writeIndexText, not(containsString("PRIORITY")));

        // idx-live: shard 0's bad file _9 is not on the primary (merged away) but shard 1's _2 is the primary's only segment.
        final var plain = ForceMergeAdvice.adviseFor(noClean, byIndex.get("idx-live"));
        assertThat(plain.verdict(), equalTo(ForceMergeAdvice.Verdict.FORCE_MERGE_IS_NO_OP));

        // Gone from every copy but the stub cluster has an unassigned shard, so a stale copy might still have it: not yet safe.
        final Report goneButUnsettled = new Report(
            "cluster-1",
            null,
            null,
            info,
            Map.of(),
            List.of(referenced("idx-live", 0, "_9.cfs")),
            List.of(summary("idx-live", Set.of(0), null))
        );
        final var unsettled = ForceMergeAdvice.adviseFor(goneButUnsettled, goneButUnsettled.indexSummaries().get(0));
        assertThat(unsettled.verdict(), equalTo(ForceMergeAdvice.Verdict.NOT_YET_SAFE));
        assertThat(String.join("\n", unsettled.lines()), containsString("not all STARTED"));

        // Gone from every copy and everything STARTED: nothing left to do but refresh the metadata.
        final Report goneAndSettled = new Report(
            "cluster-1",
            null,
            null,
            info,
            Map.of(),
            List.of(referenced("idx-settled", 0, "_9.cfs")),
            List.of(summary("idx-settled", Set.of(0), null))
        );
        assertThat(
            ForceMergeAdvice.adviseFor(goneAndSettled, goneAndSettled.indexSummaries().get(0)).verdict(),
            equalTo(ForceMergeAdvice.Verdict.ALREADY_MERGED_AWAY)
        );

        // The primary no longer has the segment but a replica does: not "already merged away", because a promotion would bring it back.
        final Report replicaHolds = new Report(
            "cluster-1",
            null,
            null,
            info,
            Map.of(),
            List.of(referenced("idx-replica-only", 0, "_0.cfs")),
            List.of(summary("idx-replica-only", Set.of(0), null))
        );
        final var replicaOnly = ForceMergeAdvice.adviseFor(replicaHolds, replicaHolds.indexSummaries().get(0));
        assertThat(replicaOnly.verdict(), equalTo(ForceMergeAdvice.Verdict.FORCE_MERGE_WOULD_HELP));
        final String replicaOnlyText = String.join("\n", replicaOnly.lines());
        assertThat(replicaOnlyText, containsString("on [replica]"));
        assertThat(replicaOnlyText, containsString("would snapshot the bad blob again if promoted"));

        // No live cluster information, or the index absent from the cluster: not applicable.
        final Report offline = new Report("cluster-1", null, null, null, Map.of(), findings, noClean.indexSummaries());
        assertThat(
            ForceMergeAdvice.adviseFor(offline, offline.indexSummaries().get(0)).verdict(),
            equalTo(ForceMergeAdvice.Verdict.NOT_APPLICABLE)
        );

        // The advice appears in the formatted report and in the cross-cluster overview.
        assertThat(CorruptBlobAnalyser.format(noClean), containsString("force-merge mitigation: FORCE_MERGE_WOULD_HELP"));
        assertThat(
            ForceMergeAdvice.overview(noClean).get(ForceMergeAdvice.Verdict.FORCE_MERGE_WOULD_HELP),
            equalTo(List.of("cluster-1 .ds-logs-000001 (no clean snapshot)", "cluster-1 .ds-logs-000002"))
        );
    }

    public void testCollectsClusterAndIndexInformation() {
        serveLiveIndex("idx-live", null, true);
        serveLiveIndex(".ds-logs-000001", "logs", true);
        serveLiveIndex("restored-idx-a", null, false);
        routes.put("/_resolve/index/idx-gone", "{\"indices\":[],\"aliases\":[],\"data_streams\":[]}");
        routes.put(
            "/_data_stream/logs",
            "{\"data_streams\":[{\"name\":\"logs\",\"ilm_policy\":\"logs\",\"next_generation_managed_by\":\"Index Lifecycle Management\","
                + "\"indices\":[{\"index_name\":\".ds-logs-000001\"},{\"index_name\":\".ds-logs-000002\"}]}]}"
        );

        final ClusterInfo info = collect(100, "idx-live", "idx-gone", ".ds-logs-000001");

        assertThat(info.errors(), empty());
        assertThat(info.esVersion(), equalTo("9.2.1"));

        assertThat(info.nodes(), hasSize(2));
        assertThat(info.nodes().get(0).name(), equalTo("instance-0"));
        assertThat(info.nodes().get(0).azureThreadPool(), equalTo(Map.of("max", "8")));
        assertThat(info.nodes().get(1).azureThreadPool(), equalTo(Map.of()));

        assertThat(info.repositories(), hasSize(1));
        assertThat(info.repositories().get(0).type(), equalTo("azure"));
        assertThat(info.repositories().get(0).settings().get("base_path"), equalTo("snapshots/x"));

        assertThat(info.slmStatus(), equalTo("RUNNING"));
        assertThat(info.slmStats().get("retention_runs"), equalTo(5));
        assertThat(info.slmPolicies(), hasSize(1));
        assertThat(info.slmPolicies().get(0).minCount(), equalTo(5L));
        assertThat(info.slmPolicies().get(0).expireAfter(), equalTo("30d"));
        assertThat(info.slmPolicies().get(0).lastSuccess(), containsString("cloud-snapshot-1"));

        assertThat(info.ilmPolicies().get("logs").deleteMinAge(), equalTo("30d"));
        assertThat(info.ilmPolicies().get("logs").searchableSnapshotPhases(), equalTo(List.of("cold")));
        assertThat(info.ilmPolicies().get("logs").deleteSearchableSnapshot(), equalTo(true));

        // Only the mount reading an affected snapshot is reported, and it is found by settings, not by name.
        assertThat(info.mounts(), hasSize(1));
        assertThat(info.mounts().get(0).liveIndex(), equalTo("restored-idx-a"));
        assertThat(info.mounts().get(0).originalIndex(), equalTo("idx-a"));
        assertThat(info.mounts().get(0).live().exists(), equalTo(true));
        assertThat(info.mounts().get(0).live().segmentsByShard(), nullValue());

        assertThat(info.liveIndices().get("idx-gone").exists(), equalTo(false));
        final LiveIndex live = info.liveIndices().get("idx-live");
        assertThat(live.docs(), equalTo(42L));
        assertThat(live.shards(), equalTo(2));
        assertThat(live.replicas(), equalTo(1));
        assertThat(live.ilmPhase(), equalTo("cold"));
        assertThat(live.ilmFailedStep(), equalTo("mount-snapshot"));
        assertThat(live.shardStateCounts(), equalTo(Map.of("STARTED", 2, "UNASSIGNED", 1)));
        assertThat(live.unassignedDetails(), hasSize(1));
        assertThat(live.unassignedDetails().get(0), containsString("CorruptIndexException"));
        assertThat(live.segmentsByShard().get(0), hasSize(2));
        assertThat(live.segmentsByShard().get(1), hasSize(1));

        assertThat(info.liveIndices().get(".ds-logs-000001").dataStream(), equalTo("logs"));
        assertThat(info.dataStreams().get("logs").managedBy(), equalTo("Index Lifecycle Management"));
        // The write index is the last backing index, so .ds-logs-000001 has been rolled over.
        assertThat(info.dataStreams().get("logs").writeIndex(), equalTo(".ds-logs-000002"));
        assertThat(info.dataStreams().get("logs").backingIndexCount(), equalTo(2));
        final StringBuilder indexLine = new StringBuilder();
        ClusterInfoFormatter.formatIndexLine(indexLine, info, ".ds-logs-000001");
        assertThat(indexLine.toString(), containsString("not the write index (write index is .ds-logs-000002)"));

        // Safety: only GETs, always with the management header and credentials, and never the expensive or mutating endpoints.
        assertThat(badRequests, empty());
        assertThat(requests, not(empty()));
        for (String request : requests) {
            for (String forbidden : List.of("_status", "_verify_integrity", "_analyze", "_snapshot/", "_search", "_restore")) {
                assertThat(request, not(containsString(forbidden)));
            }
        }
    }

    public void testFailureOfOneCallIsRecordedAndTheRestCarryOn() {
        routes.remove("/_slm/policy");
        // The canned cluster has a mount reading the affected snapshot, so its live state is fetched too.
        serveLiveIndex("restored-idx-a", null, false);
        final ClusterInfo info = collect(100);
        assertThat(info.errors(), hasSize(1));
        assertThat(info.errors().get(0), containsString("SLM policies"));
        assertThat(info.errors().get(0), containsString("HTTP 404"));
        assertThat(info.errors().get(0), not(containsString("s3cr3t")));
        assertThat(info.slmPolicies(), empty());
        assertThat(info.esVersion(), equalTo("9.2.1"));
        assertThat(info.slmStatus(), equalTo("RUNNING"));
    }

    public void testIndexInspectionIsCapped() {
        serveLiveIndex("idx-a", null, true);
        serveLiveIndex("idx-b", null, true);
        serveLiveIndex("restored-idx-a", null, false);
        final ClusterInfo info = collect(1, "idx-a", "idx-b");
        assertThat(info.liveIndices().keySet(), equalTo(Set.of("idx-a")));
        assertThat(info.errors(), hasSize(1));
        assertThat(info.errors().get(0), containsString("skipped live inspection of [idx-b]"));
    }

    public void testSegmentNameParsing() {
        assertThat(ClusterInfoFormatter.segmentNameOf("_3a.cfs"), equalTo("_3a"));
        assertThat(ClusterInfoFormatter.segmentNameOf("_3a_1.fnm"), equalTo("_3a"));
        assertThat(ClusterInfoFormatter.segmentNameOf("_3a_1_Lucene90_0.dvd"), equalTo("_3a"));
        assertThat(ClusterInfoFormatter.segmentNameOf("_0_Lucene90_0.dvm"), equalTo("_0"));
        assertThat(ClusterInfoFormatter.segmentNameOf("segments_5"), nullValue());
        assertThat(ClusterInfoFormatter.segmentNameOf("write.lock"), nullValue());

        assertThat(ClusterInfoFormatter.isGenerationSpecific("_3a_1.fnm"), equalTo(true));
        assertThat(ClusterInfoFormatter.isGenerationSpecific("_3a_1_Lucene90_0.dvd"), equalTo(true));
        assertThat(ClusterInfoFormatter.isGenerationSpecific("_3a.cfs"), equalTo(false));
        // A codec name is not a generation.
        assertThat(ClusterInfoFormatter.isGenerationSpecific("_0_Lucene90_0.dvm"), equalTo(false));
    }

    public void testLiveMatchJoinsCorruptFilesToLiveSegments() {
        serveLiveIndex("idx-live", null, true);
        routes.put("/_resolve/index/idx-gone", "{\"indices\":[],\"aliases\":[],\"data_streams\":[]}");
        serveLiveIndex("restored-idx-a", null, false);
        final ClusterInfo info = collect(100, "idx-live", "idx-gone");

        // Shard 0 has two copies: _0 on both, _1 only on the primary.
        assertThat(ClusterInfoFormatter.liveMatch(info, "idx-live", 0, "_0.cfs"), containsString("present on 2/2 copies incl. primary"));
        assertThat(ClusterInfoFormatter.liveMatch(info, "idx-live", 0, "_1.cfs"), containsString("present on 1/2 copies incl. primary"));
        // _2 exists only on shard 1, so for shard 0 it is gone: the file was merged away.
        assertThat(ClusterInfoFormatter.liveMatch(info, "idx-live", 0, "_2.cfs"), containsString("absent from all 2 copies"));
        assertThat(ClusterInfoFormatter.liveMatch(info, "idx-live", 1, "_0.cfs"), containsString("absent from all 1 copies"));
        assertThat(ClusterInfoFormatter.liveMatch(info, "idx-live", 0, "_0_1.fnm"), containsString("generation-specific"));
        assertThat(ClusterInfoFormatter.liveMatch(info, "idx-live", 0, "segments_5"), containsString("not a segment file"));
        assertThat(ClusterInfoFormatter.liveMatch(info, "idx-gone", 0, "_0.cfs"), containsString("index absent"));
        assertThat(ClusterInfoFormatter.liveMatch(info, "never-inspected", 0, "_0.cfs"), containsString("not inspected"));
        assertThat(ClusterInfoFormatter.liveMatch(null, "idx-live", 0, "_0.cfs"), nullValue());
        assertThat(info.liveIndices().get("idx-live"), notNullValue());
    }

    public void testFormattedClusterSections() {
        serveLiveIndex("idx-live", null, true);
        serveLiveIndex("restored-idx-a", null, false);
        final ClusterInfo info = collect(100, "idx-live");

        final StringBuilder sb = new StringBuilder();
        ClusterInfoFormatter.formatCluster(sb, info);
        ClusterInfoFormatter.formatIndexLine(sb, info, "idx-live");
        final String text = sb.toString();
        logger.info("--> formatted sections:\n{}", text);

        assertThat(text, containsString("== elasticsearch version: 9.2.1; nodes by version: {9.2.1=2}"));
        // One node has the thread pool setting and one does not, which is exactly what a mitigation roll-out looks like part-way.
        assertThat(text, containsString("repository_azure thread pool settings (value -> node count): {<unset>=1, {max=8}=1}"));
        assertThat(text, containsString("== repository found-snapshots type=azure"));
        assertThat(text, containsString("slm policy cloud-snapshot-policy repo=found-snapshots"));
        assertThat(text, containsString("retention{expire_after=30d, min_count=5, max_count=100}"));
        assertThat(text, containsString("searchable-snapshot indices reading affected snapshots"));
        assertThat(text, containsString("restored-idx-a <- found-snapshots/snap-1 original=idx-a (fully mounted)"));
        assertThat(text, containsString("ilm=logs/cold/searchable_snapshot/wait-for-index-color age=8d deleteAfter=30d"));
        assertThat(text, containsString("FAILED_STEP=mount-snapshot"));
        assertThat(text, containsString("unassigned: shard 1 p: ALLOCATION_FAILED"));
    }

    public void testRawResponsesAreArchivedWithAManifest() throws Exception {
        serveLiveIndex("idx-live", null, true);
        serveLiveIndex("restored-idx-a", null, false);
        routes.remove("/_slm/policy");
        final Path dir = createTempDir();

        ClusterInfoCollector.overHttp(AUTH, 100, new DirectoryResponseArchive(dir))
            .collect("cluster-1", location(), List.of("idx-live"), Set.of(MOUNT_SNAPSHOT_UUID));

        final Path clusterDir = dir.resolve("cluster-1");
        final List<String> manifest = Files.readAllLines(clusterDir.resolve("_manifest.tsv"));
        // Every request the collector made has exactly one manifest line.
        assertThat(manifest, hasSize(requests.size()));

        int failed = 0;
        for (String line : manifest) {
            final String[] columns = line.split("\t", -1);
            assertThat(line, columns.length, equalTo(6));
            assertThat(columns[2], equalTo("GET"));
            if (columns[4].equals("OK")) {
                // The file holds the body exactly as the server sent it.
                final String route = columns[3].contains("?") ? columns[3].substring(0, columns[3].indexOf('?')) : columns[3];
                assertThat(line, Files.readString(clusterDir.resolve(columns[5])), equalTo(routes.get(route)));
            } else {
                failed++;
                assertThat(columns[4], containsString("HTTP 404"));
                assertThat("a failed call has no response file", columns[5], equalTo(""));
            }
        }
        assertThat(failed, equalTo(1));

        // Credentials never reach the disk.
        try (var files = Files.walk(dir)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                final String content = Files.readString(file);
                assertThat(file.toString(), content, not(containsString("s3cr3t")));
                assertThat(file.toString(), content.toLowerCase(java.util.Locale.ROOT), not(containsString("authorization")));
            }
        }
    }

    public void testArchivedFilesAreOwnerOnly() throws Exception {
        assumeTrue("needs POSIX permissions", PathUtils.getDefaultFileSystem().supportedFileAttributeViews().contains("posix"));
        final Path dir = createTempDir();
        new DirectoryResponseArchive(dir).forCluster("c").record("GET", "/x", null, "{}", null);
        assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(dir.resolve("c"))), equalTo("rwx------"));
        // Only the archive's own files: the test file system also injects "extra*" files into directories to catch sloppy listing.
        for (String name : List.of("001_GET__x.json", "_manifest.tsv")) {
            final Path file = dir.resolve("c").resolve(name);
            assertThat(file.toString(), PosixFilePermissions.toString(Files.getPosixFilePermissions(file)), equalTo("rw-------"));
        }
    }
}
