/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.snapshots.AdminConsoleClusterLocator.ClusterLocation;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * THROWAWAY incident tooling (do not merge): gathers, through the admin console's management proxy, the read-only cluster information
 * that helps decide what to do about each corrupt snapshot blob: versions and the {@code repository_azure} thread pool setting, SLM and
 * ILM configuration, repository settings, searchable-snapshot mounts that read affected snapshots, and the live state of each affected
 * index including its segments.
 *
 * <p>Only {@code GET}s are issued. Deliberately NOT called, because they are expensive or not read-only: snapshot {@code _status},
 * {@code _snapshot/_all}, repository {@code _verify_integrity} and {@code _analyze}. Every call is independent: a failure is recorded
 * in {@link ClusterInfo#errors()} and the rest carry on.
 */
public class ClusterInfoCollector {

    /** Seam over the HTTP call so tests can serve canned responses. */
    @FunctionalInterface
    public interface JsonGetter {
        /** GETs {@code uri} with the given headers and returns the body; throws {@link IOException} on any non-2xx status. */
        String get(URI uri, Map<String, String> headers) throws IOException, InterruptedException;
    }

    public record NodeInfo(String name, String version, Map<String, String> azureThreadPool) {}

    public record RepositoryInfo(String name, String type, Map<String, String> settings) {}

    public record SlmPolicyInfo(
        String name,
        String repository,
        String schedule,
        String expireAfter,
        Long minCount,
        Long maxCount,
        String lastSuccess,
        String lastFailure,
        String nextExecution
    ) {}

    public record IlmPolicyInfo(
        String name,
        String deleteMinAge,
        List<String> searchableSnapshotPhases,
        Boolean deleteSearchableSnapshot
    ) {}

    /** One copy of one shard, as reported by {@code _segments}. */
    public record ShardCopySegments(boolean primary, String state, Set<String> segmentNames) {}

    public record LiveIndex(
        String name,
        boolean exists,
        String dataStream,
        Long docs,
        Long storeBytes,
        Integer shards,
        Integer replicas,
        String creationDate,
        String ilmPolicy,
        String ilmPhase,
        String ilmAction,
        String ilmStep,
        String ilmAge,
        String ilmFailedStep,
        String ilmStepInfo,
        Map<String, Integer> shardStateCounts,
        List<String> unassignedDetails,
        /** shard number to its copies; null if segments were not requested or the call failed */
        Map<Integer, List<ShardCopySegments>> segmentsByShard
    ) {}

    /**
     * @param writeIndex the backing index that currently receives writes (the last of the stream's backing indices), or null if the
     *                   response did not list any
     * @param backingIndexCount how many backing indices the stream has
     */
    public record DataStreamInfo(
        String name,
        String ilmPolicy,
        String lifecycle,
        String managedBy,
        String writeIndex,
        int backingIndexCount,
        Boolean rolloverOnWrite
    ) {}

    /** A searchable-snapshot index that reads one of the affected snapshots, and so has live exposure to the corruption. */
    public record MountInfo(
        String liveIndex,
        String repository,
        String snapshotName,
        String snapshotUuid,
        String originalIndex,
        boolean partial,
        LiveIndex live
    ) {}

    /**
     * @param liveIndices live state of each affected index, keyed by the index name recorded in the snapshots
     */
    public record ClusterInfo(
        String esVersion,
        List<NodeInfo> nodes,
        List<RepositoryInfo> repositories,
        String slmStatus,
        Map<String, Object> slmStats,
        List<SlmPolicyInfo> slmPolicies,
        Map<String, IlmPolicyInfo> ilmPolicies,
        Map<String, LiveIndex> liveIndices,
        Map<String, DataStreamInfo> dataStreams,
        List<MountInfo> mounts,
        List<String> errors
    ) {}

    private final JsonGetter getter;
    private final int maxIndices;
    private final ResponseArchive archive;

    public ClusterInfoCollector(JsonGetter getter, int maxIndices) {
        this(getter, maxIndices, ResponseArchive.NONE);
    }

    /** @param archive where every raw response (and failure) is kept, per cluster; it is never given the credentials */
    public ClusterInfoCollector(JsonGetter getter, int maxIndices, ResponseArchive archive) {
        this.getter = getter;
        this.maxIndices = maxIndices;
        this.archive = archive;
    }

    /** A collector that really talks HTTP; every request carries the management header the proxy route requires. */
    public static ClusterInfoCollector overHttp(String authorization, int maxIndices) {
        return overHttp(authorization, maxIndices, ResponseArchive.NONE);
    }

    public static ClusterInfoCollector overHttp(String authorization, int maxIndices, ResponseArchive archive) {
        final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build();
        return new ClusterInfoCollector((uri, headers) -> {
            final HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(120))
                .header("Authorization", authorization)
                .header("X-Management-Request", "true")
                .GET();
            headers.forEach(request::header);
            final HttpResponse<String> response = client.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() / 100 != 2) {
                // The response body is deliberately left out: it is not needed to diagnose a status code and could echo the request.
                throw new IOException("HTTP " + response.statusCode());
            }
            return response.body();
        }, maxIndices, archive);
    }

    /**
     * @param clusterId              identifies the cluster in the response archive
     * @param indexNames             the affected indices, as named in the snapshots
     * @param affectedSnapshotUuids  snapshots affected by corruption; mounts of these are reported as at risk
     */
    public ClusterInfo collect(
        String clusterId,
        ClusterLocation location,
        Collection<String> indexNames,
        Set<String> affectedSnapshotUuids
    ) {
        final Run run = new Run(location.proxyBaseUri(), archive.forCluster(clusterId));

        final Map<String, Object> root = run.get("version", "/");
        final String esVersion = str(path(root, "version", "number"));

        final List<NodeInfo> nodes = new ArrayList<>();
        final Map<String, Object> nodesInfo = run.get(
            "node settings",
            "/_nodes/settings?filter_path=nodes.*.name,nodes.*.version,nodes.*.settings.thread_pool"
        );
        for (Object node : asMap(nodesInfo.get("nodes")).values()) {
            final Map<String, Object> n = asMap(node);
            final Map<String, String> azure = new TreeMap<>();
            final Map<String, Object> settings = asMap(n.get("settings"));
            asMap(path(settings, "thread_pool", "repository_azure")).forEach((k, v) -> azure.put(k, str(v)));
            settings.forEach((k, v) -> {
                if (k.startsWith("thread_pool.repository_azure.")) {
                    azure.put(k.substring("thread_pool.repository_azure.".length()), str(v));
                }
            });
            nodes.add(new NodeInfo(str(n.get("name")), str(n.get("version")), azure));
        }
        nodes.sort((a, b) -> String.valueOf(a.name()).compareTo(String.valueOf(b.name())));

        final List<RepositoryInfo> repositories = new ArrayList<>();
        // Repository definitions only: this does not read any snapshot or blob.
        for (Map.Entry<String, Object> e : new TreeMap<>(run.get("repositories", "/_snapshot")).entrySet()) {
            final Map<String, Object> repo = asMap(e.getValue());
            final Map<String, String> settings = new TreeMap<>();
            asMap(repo.get("settings")).forEach((k, v) -> settings.put(k, str(v)));
            repositories.add(new RepositoryInfo(e.getKey(), str(repo.get("type")), settings));
        }

        final String slmStatus = str(run.get("SLM status", "/_slm/status").get("operation_mode"));
        final Map<String, Object> slmStats = run.get("SLM stats", "/_slm/stats");
        final List<SlmPolicyInfo> slmPolicies = new ArrayList<>();
        for (Map.Entry<String, Object> e : new TreeMap<>(run.get("SLM policies", "/_slm/policy")).entrySet()) {
            final Map<String, Object> p = asMap(e.getValue());
            final Map<String, Object> policy = asMap(p.get("policy"));
            final Map<String, Object> retention = asMap(policy.get("retention"));
            slmPolicies.add(
                new SlmPolicyInfo(
                    e.getKey(),
                    str(policy.get("repository")),
                    str(policy.get("schedule")),
                    str(retention.get("expire_after")),
                    lng(retention.get("min_count")),
                    lng(retention.get("max_count")),
                    describeSlmOutcome(p.get("last_success")),
                    describeSlmOutcome(p.get("last_failure")),
                    str(p.get("next_execution") != null ? p.get("next_execution") : p.get("next_execution_millis"))
                )
            );
        }

        final Map<String, IlmPolicyInfo> ilmPolicies = new TreeMap<>();
        for (Map.Entry<String, Object> e : run.get("ILM policies", "/_ilm/policy").entrySet()) {
            final Map<String, Object> phases = asMap(path(asMap(e.getValue()), "policy", "phases"));
            final List<String> searchable = new ArrayList<>();
            phases.forEach((phase, def) -> {
                if (asMap(path(asMap(def), "actions")).containsKey("searchable_snapshot")) {
                    searchable.add(phase);
                }
            });
            final Object deleteSearchable = path(asMap(phases.get("delete")), "actions", "delete", "delete_searchable_snapshot");
            ilmPolicies.put(
                e.getKey(),
                new IlmPolicyInfo(
                    e.getKey(),
                    str(path(phases, "delete", "min_age")),
                    searchable,
                    deleteSearchable instanceof Boolean b ? b : null
                )
            );
        }

        // Mounts are found cluster-wide by their settings, not by name: ILM renames them (restored-/partial- prefixes).
        final List<MountInfo> mounts = new ArrayList<>();
        final Map<String, Object> allSettings = run.get(
            "mount settings",
            "/_settings?expand_wildcards=all&filter_path=*.settings.index.store.type,*.settings.index.store.snapshot"
        );
        for (Map.Entry<String, Object> e : new TreeMap<>(allSettings).entrySet()) {
            final Map<String, Object> snapshot = asMap(path(asMap(e.getValue()), "settings", "index", "store", "snapshot"));
            if (affectedSnapshotUuids.contains(str(snapshot.get("snapshot_uuid")))) {
                mounts.add(
                    new MountInfo(
                        e.getKey(),
                        str(snapshot.get("repository_name")),
                        str(snapshot.get("snapshot_name")),
                        str(snapshot.get("snapshot_uuid")),
                        str(snapshot.get("index_name")),
                        "true".equals(str(snapshot.get("partial"))),
                        run.inspect(e.getKey(), false)
                    )
                );
            }
        }

        final Map<String, LiveIndex> liveIndices = new TreeMap<>();
        final Map<String, DataStreamInfo> dataStreams = new TreeMap<>();
        int inspected = 0;
        for (String indexName : new TreeSet<>(indexNames)) {
            if (inspected++ >= maxIndices) {
                run.errors.add("skipped live inspection of [" + indexName + "] and later indices: over the limit of " + maxIndices);
                break;
            }
            final LiveIndex live = run.inspect(indexName, true);
            liveIndices.put(indexName, live);
            if (live.dataStream() != null && dataStreams.containsKey(live.dataStream()) == false) {
                final Map<String, Object> ds = run.get(
                    "data stream " + live.dataStream(),
                    // Unfiltered: the whole description is archived, since which index is the write index is a key input to remediation.
                    "/_data_stream/" + enc(live.dataStream())
                );
                final Map<String, Object> first = asMap(asList(ds.get("data_streams")).stream().findFirst().orElse(null));
                dataStreams.put(
                    live.dataStream(),
                    new DataStreamInfo(
                        live.dataStream(),
                        str(first.get("ilm_policy")),
                        first.get("lifecycle") == null ? null : first.get("lifecycle").toString(),
                        str(first.get("next_generation_managed_by")),
                        writeIndexOf(first),
                        asList(first.get("indices")).size(),
                        first.get("rollover_on_write") instanceof Boolean b ? b : null
                    )
                );
            }
        }

        return new ClusterInfo(
            esVersion,
            nodes,
            repositories,
            slmStatus,
            slmStats,
            slmPolicies,
            ilmPolicies,
            liveIndices,
            dataStreams,
            mounts,
            run.errors
        );
    }

    private static String describeSlmOutcome(Object outcome) {
        final Map<String, Object> o = asMap(outcome);
        if (o.isEmpty()) {
            return null;
        }
        final Object time = o.get("time_string") != null ? o.get("time_string") : o.get("time");
        String details = str(o.get("details"));
        if (details != null && details.length() > 160) {
            details = details.substring(0, 160) + "...";
        }
        return str(o.get("snapshot_name")) + " at " + time + (details == null ? "" : " [" + details.replace('\n', ' ') + "]");
    }

    /** One collection pass: shares the error list and wraps each call so that a failure is recorded, not thrown. */
    private final class Run {
        final URI base;
        final ResponseArchive clusterArchive;
        final List<String> errors = new ArrayList<>();

        Run(URI proxyBaseUri, ResponseArchive clusterArchive) {
            this.base = proxyBaseUri;
            this.clusterArchive = clusterArchive;
        }

        Map<String, Object> get(String label, String pathAndQuery) {
            final List<Object> result = getAny(label, pathAndQuery);
            return result.isEmpty() ? Map.of() : asMap(result.get(0));
        }

        /** @return a one-element list holding the parsed top-level JSON value (object or array), or empty on failure */
        List<Object> getAny(String label, String pathAndQuery) {
            String body = null;
            try {
                body = getter.get(URI.create(base + pathAndQuery), Map.of());
                final List<Object> parsed;
                if (body.stripLeading().startsWith("[")) {
                    parsed = List.of(XContentHelper.convertToMap(XContentType.JSON.xContent(), "{\"v\":" + body + "}", false).get("v"));
                } else {
                    parsed = List.of(XContentHelper.convertToMap(XContentType.JSON.xContent(), body, false));
                }
                clusterArchive.record("GET", pathAndQuery, null, body, null);
                return parsed;
            } catch (IOException | RuntimeException e) {
                // A response that arrived but did not parse is still worth keeping.
                clusterArchive.record("GET", pathAndQuery, null, body, e.getMessage());
                errors.add(label + ": " + e.getMessage());
                return List.of();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                clusterArchive.record("GET", pathAndQuery, null, null, "interrupted");
                errors.add(label + ": interrupted");
                return List.of();
            }
        }

        LiveIndex inspect(String index, boolean withSegments) {
            final String e = enc(index);
            final Map<String, Object> resolved = get("resolve " + index, "/_resolve/index/" + e + "?expand_wildcards=all");
            String dataStream = null;
            boolean exists = false;
            for (Object o : asList(resolved.get("indices"))) {
                if (index.equals(asMap(o).get("name"))) {
                    exists = true;
                    dataStream = str(asMap(o).get("data_stream"));
                }
            }
            if (exists == false) {
                return new LiveIndex(
                    index,
                    false,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    Map.of(),
                    List.of(),
                    null
                );
            }

            final Map<String, Object> stats = first(
                asMap(
                    get(
                        "stats " + index,
                        "/" + e + "/_stats/docs,store?filter_path=indices.*.primaries.docs.count,indices.*.total.store.size_in_bytes"
                    ).get("indices")
                )
            );
            final Map<String, Object> settings = asMap(
                path(
                    first(
                        get(
                            "settings " + index,
                            "/"
                                + e
                                + "/_settings?filter_path=*.settings.index.creation_date,*.settings.index.number_of_shards,"
                                + "*.settings.index.number_of_replicas,*.settings.index.lifecycle.name"
                        )
                    ),
                    "settings",
                    "index"
                )
            );
            final Map<String, Object> ilm = first(asMap(get("ILM explain " + index, "/" + e + "/_ilm/explain").get("indices")));

            final Map<String, Integer> shardStates = new TreeMap<>();
            final List<String> unassigned = new ArrayList<>();
            for (Object row : getAny(
                "shards " + index,
                "/_cat/shards/" + e + "?format=json&h=index,shard,prirep,state,unassigned.reason,unassigned.details"
            ).stream().flatMap(v -> asList(v).stream()).toList()) {
                final Map<String, Object> r = asMap(row);
                shardStates.merge(str(r.get("state")), 1, Integer::sum);
                if (r.get("unassigned.reason") != null && unassigned.size() < 3) {
                    String d = "shard " + r.get("shard") + " " + r.get("prirep") + ": " + r.get("unassigned.reason");
                    if (r.get("unassigned.details") != null) {
                        d += ": " + str(r.get("unassigned.details")).replace('\n', ' ');
                    }
                    unassigned.add(d.length() > 400 ? d.substring(0, 400) + "..." : d);
                }
            }

            Map<Integer, List<ShardCopySegments>> segmentsByShard = null;
            if (withSegments) {
                final Map<String, Object> segments = get(
                    "segments " + index,
                    "/"
                        + e
                        + "/_segments?filter_path=indices.*.shards.*.routing.primary,indices.*.shards.*.routing.state,"
                        + "indices.*.shards.*.segments.*.num_docs"
                );
                if (segments.isEmpty() == false) {
                    segmentsByShard = new TreeMap<>();
                    for (Map.Entry<String, Object> shard : asMap(first(asMap(segments.get("indices"))).get("shards")).entrySet()) {
                        final List<ShardCopySegments> copies = new ArrayList<>();
                        for (Object copy : asList(shard.getValue())) {
                            final Map<String, Object> c = asMap(copy);
                            copies.add(
                                new ShardCopySegments(
                                    Boolean.TRUE.equals(path(c, "routing", "primary")),
                                    str(path(c, "routing", "state")),
                                    new TreeSet<>(asMap(c.get("segments")).keySet())
                                )
                            );
                        }
                        segmentsByShard.put(Integer.parseInt(shard.getKey()), copies);
                    }
                }
            }

            return new LiveIndex(
                index,
                true,
                dataStream,
                lng(path(stats, "primaries", "docs", "count")),
                lng(path(stats, "total", "store", "size_in_bytes")),
                toInt(settings.get("number_of_shards")),
                toInt(settings.get("number_of_replicas")),
                str(settings.get("creation_date")),
                str(ilm.get("policy")),
                str(ilm.get("phase")),
                str(ilm.get("action")),
                str(ilm.get("step")),
                str(ilm.get("age")),
                str(ilm.get("failed_step")),
                ilm.get("step_info") == null ? null : abbreviate(ilm.get("step_info").toString(), 300),
                shardStates,
                unassigned,
                segmentsByShard
            );
        }
    }

    private static String abbreviate(String s, int max) {
        return s.length() > max ? s.substring(0, max) + "..." : s;
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }

    private static Map<String, Object> first(Map<String, Object> byName) {
        return byName.isEmpty() ? Map.of() : asMap(byName.values().iterator().next());
    }

    /** The write index is the last backing index in the data stream's {@code indices} list. */
    private static String writeIndexOf(Map<String, Object> dataStream) {
        final List<Object> indices = asList(dataStream.get("indices"));
        return indices.isEmpty() ? null : str(asMap(indices.get(indices.size() - 1)).get("index_name"));
    }

    static Map<String, Object> asMap(Object o) {
        if (o instanceof Map<?, ?> m) {
            final Map<String, Object> r = new LinkedHashMap<>();
            m.forEach((k, v) -> r.put(String.valueOf(k), v));
            return r;
        }
        return Map.of();
    }

    static List<Object> asList(Object o) {
        return o instanceof List<?> l ? new ArrayList<>(l) : List.of();
    }

    static Object path(Map<String, Object> map, String... keys) {
        Object current = map;
        for (String key : keys) {
            if (current instanceof Map<?, ?> m) {
                current = m.get(key);
            } else {
                return null;
            }
        }
        return current;
    }

    static String str(Object o) {
        return o == null ? null : o.toString();
    }

    static Long lng(Object o) {
        return o instanceof Number n ? n.longValue() : null;
    }

    private static Integer toInt(Object o) {
        if (o == null) {
            return null;
        }
        try {
            return Integer.parseInt(o.toString());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
