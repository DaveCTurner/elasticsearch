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
import org.elasticsearch.snapshots.CorruptBlobAnalyser.BlobScanResult;
import org.elasticsearch.xcontent.XContentType;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * THROWAWAY incident tooling (do not merge): finds the {@code results.jsonl} files that a blob CRC scan left in an evidence tree, and
 * for each storage location (account and container) extracts the corrupt blobs together with how trustworthy the evidence is.
 *
 * <p>Layout expected, per scanned cluster (all of it treated as data, never executed):
 * <pre>
 * &lt;dir&gt;/results.jsonl            one JSON object per scanned blob: cluster_id, blob, status, size, computed, footer, account, container
 * &lt;dir&gt;/summary.json             the scan's own account of coverage and counts
 * &lt;dir&gt;/metadata-reports/*.jsonl per-directory outcome of fetching the repository metadata (rclone exit code, problems)
 * &lt;dir&gt;/metadata/&lt;account&gt;/&lt;container&gt;/snapshots/&lt;clusterId&gt;/...   the repository metadata, mirroring the blob paths
 * </pre>
 * Only records with status {@code CRC_MISMATCH} are corrupt blobs. Every other status is counted, and anything other than {@code OK} is
 * surfaced rather than ignored.
 */
public final class EvidenceScan {

    private EvidenceScan() {}

    private static final String CORRUPT_STATUS = "CRC_MISMATCH";

    /**
     * @param label            where the results were found, relative to the evidence root
     * @param resultsDir       the directory holding {@code results.jsonl}
     * @param metadataRoot     {@code <resultsDir>/metadata/<account>/<container>}, the root that the blob path prefixes are relative to
     * @param corruptBlobs     paths of blobs with status {@code CRC_MISMATCH}, in file order
     * @param scanResults      the scan's record for each corrupt blob, keyed by path
     * @param statusCounts     how many records had each status
     * @param notes            what the scan's summary says about this location
     * @param warnings         reasons to trust this evidence less (incomplete coverage, fetch problems, odd statuses ...)
     */
    public record EvidenceGroup(
        String label,
        Path resultsDir,
        String account,
        String container,
        Path metadataRoot,
        List<String> corruptBlobs,
        Map<String, BlobScanResult> scanResults,
        Map<String, Integer> statusCounts,
        List<String> notes,
        List<String> warnings
    ) {}

    /** @return one group per (results file, account, container), sorted by label */
    public static List<EvidenceGroup> scan(Path evidenceRoot) throws IOException {
        final List<Path> resultsFiles;
        try (Stream<Path> walk = Files.walk(evidenceRoot, 12)) {
            resultsFiles = walk.filter(p -> p.getFileName().toString().equals("results.jsonl") && Files.isRegularFile(p)).sorted().toList();
        }
        final List<EvidenceGroup> groups = new ArrayList<>();
        for (Path resultsFile : resultsFiles) {
            groups.addAll(scanResultsFile(evidenceRoot, resultsFile));
        }
        return groups;
    }

    private static final class Accumulator {
        final List<String> corrupt = new ArrayList<>();
        final Map<String, BlobScanResult> results = new LinkedHashMap<>();
        final Map<String, Integer> statusCounts = new TreeMap<>();
        final List<String> otherStatusBlobs = new ArrayList<>();
        int unparseable = 0;
    }

    private static List<EvidenceGroup> scanResultsFile(Path evidenceRoot, Path resultsFile) throws IOException {
        final Path dir = resultsFile.getParent();
        final String label = evidenceRoot.relativize(dir).toString();
        final Map<String, Accumulator> byLocation = new TreeMap<>(); // "account/container"

        try (BufferedReader reader = Files.newBufferedReader(resultsFile, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                // The overwhelming majority of records are OK; counting those without a full parse keeps large files quick. Anything
                // else is parsed properly.
                if (line.contains("\"status\": \"OK\"") || line.contains("\"status\":\"OK\"")) {
                    final String location = locationOfOkLine(line);
                    byLocation.computeIfAbsent(location, k -> new Accumulator()).statusCounts.merge("OK", 1, Integer::sum);
                    continue;
                }
                final Map<String, Object> record;
                try {
                    record = XContentHelper.convertToMap(XContentType.JSON.xContent(), line, false);
                } catch (RuntimeException e) {
                    byLocation.computeIfAbsent("?/?", k -> new Accumulator()).unparseable++;
                    continue;
                }
                final String account = String.valueOf(record.get("account"));
                final String container = String.valueOf(record.get("container"));
                final Accumulator acc = byLocation.computeIfAbsent(account + "/" + container, k -> new Accumulator());
                final String status = String.valueOf(record.get("status"));
                acc.statusCounts.merge(status, 1, Integer::sum);
                final String blob = String.valueOf(record.get("blob"));
                if (CORRUPT_STATUS.equals(status)) {
                    acc.corrupt.add(blob);
                    acc.results.put(
                        blob,
                        new BlobScanResult(
                            status,
                            record.get("size") instanceof Number n ? n.longValue() : null,
                            String.valueOf(record.get("computed")),
                            String.valueOf(record.get("footer")),
                            account,
                            container
                        )
                    );
                } else if (acc.otherStatusBlobs.size() < 20) {
                    acc.otherStatusBlobs.add(status + " " + blob);
                }
            }
        }

        final Map<String, Object> summary = readJsonObject(dir.resolve("summary.json"));
        final Map<String, Map<String, Object>> metadataReports = readMetadataReports(dir.resolve("metadata-reports"));

        final List<EvidenceGroup> groups = new ArrayList<>();
        for (Map.Entry<String, Accumulator> entry : byLocation.entrySet()) {
            final String[] location = entry.getKey().split("/", 2);
            final Accumulator acc = entry.getValue();
            final List<String> notes = new ArrayList<>();
            final List<String> warnings = new ArrayList<>();

            describeSummary(summary, location[0], location[1], acc.statusCounts, notes, warnings);
            describeMetadataReports(metadataReports, acc.corrupt, notes, warnings);
            for (Map.Entry<String, Integer> status : acc.statusCounts.entrySet()) {
                if (status.getKey().equals("OK") == false && status.getKey().equals(CORRUPT_STATUS) == false) {
                    warnings.add(
                        "scan statuses other than OK/CRC_MISMATCH are NOT analysed: "
                            + status.getKey()
                            + "="
                            + status.getValue()
                            + " e.g. "
                            + acc.otherStatusBlobs.stream().filter(b -> b.startsWith(status.getKey() + " ")).limit(3).toList()
                    );
                }
            }
            if (acc.unparseable > 0) {
                warnings.add(acc.unparseable + " line(s) of results.jsonl could not be parsed and were skipped");
            }

            groups.add(
                new EvidenceGroup(
                    label,
                    dir,
                    location[0],
                    location[1],
                    dir.resolve("metadata").resolve(location[0]).resolve(location[1]),
                    acc.corrupt,
                    acc.results,
                    acc.statusCounts,
                    notes,
                    warnings
                )
            );
        }
        groups.sort((a, b) -> (a.label() + a.account() + a.container()).compareTo(b.label() + b.account() + b.container()));
        return groups;
    }

    /** Pulls "account/container" out of an OK line cheaply; falls back to a full parse if the line is not in the usual shape. */
    private static String locationOfOkLine(String line) {
        final String account = stringField(line, "account");
        final String container = stringField(line, "container");
        if (account != null && container != null) {
            return account + "/" + container;
        }
        final Map<String, Object> record = XContentHelper.convertToMap(XContentType.JSON.xContent(), line, false);
        return record.get("account") + "/" + record.get("container");
    }

    private static String stringField(String line, String field) {
        for (String needle : new String[] { "\"" + field + "\": \"", "\"" + field + "\":\"" }) {
            final int start = line.indexOf(needle);
            if (start >= 0) {
                final int from = start + needle.length();
                final int end = line.indexOf('"', from);
                if (end > from) {
                    return line.substring(from, end);
                }
            }
        }
        return null;
    }

    private static void describeSummary(
        Map<String, Object> summary,
        String account,
        String container,
        Map<String, Integer> counted,
        List<String> notes,
        List<String> warnings
    ) {
        if (summary.isEmpty()) {
            warnings.add("no readable summary.json next to results.jsonl, so scan coverage is unknown");
            return;
        }
        notes.add(
            "scan summary: verdict="
                + summary.get("verdict")
                + " coverage="
                + summary.get("coverage")
                + " evidence="
                + summary.get("evidence")
                + " since="
                + summary.get("since")
                + " finished_at="
                + summary.get("finished_at")
        );
        for (String key : List.of("coverage", "evidence")) {
            if ("complete".equals(summary.get(key)) == false) {
                warnings.add("summary.json " + key + " is [" + summary.get(key) + "], not complete");
            }
        }
        Map<String, Object> mine = null;
        if (summary.get("storage_locations") instanceof List<?> locations) {
            for (Object o : locations) {
                final Map<String, Object> l = ClusterInfoCollector.asMap(o);
                if (account.equals(l.get("account")) && container.equals(l.get("container"))) {
                    mine = l;
                }
            }
        }
        if (mine == null) {
            warnings.add("summary.json has no storage location for " + account + "/" + container);
            return;
        }
        final Map<String, Object> listed = ClusterInfoCollector.asMap(mine.get("listed"));
        notes.add(
            "location "
                + account
                + "/"
                + container
                + ": status="
                + mine.get("status")
                + " coverage="
                + mine.get("coverage")
                + " metadata="
                + mine.get("metadata")
                + " scanned="
                + mine.get("scanned")
                + " listed blobs="
                + listed.get("blobs")
                + " candidates="
                + listed.get("candidates")
                + " unverified_parts="
                + listed.get("unverified_parts")
        );
        for (String key : List.of("coverage", "metadata")) {
            if ("complete".equals(mine.get(key)) == false) {
                warnings.add("storage location " + key + " is [" + mine.get(key) + "], not complete");
            }
        }
        if (Number.class.isInstance(listed.get("unverified_parts")) && ((Number) listed.get("unverified_parts")).longValue() > 0) {
            warnings.add(
                "summary reports unverified_parts=" + listed.get("unverified_parts") + ": some multi-part blobs were not verified"
            );
        }
        if (Number.class.isInstance(mine.get("exit_code")) && ((Number) mine.get("exit_code")).longValue() != 0) {
            warnings.add("scan exit_code=" + mine.get("exit_code"));
        }
        if (Number.class.isInstance(mine.get("scanned"))
            && Number.class.isInstance(listed.get("candidates"))
            && ((Number) mine.get("scanned")).longValue() != ((Number) listed.get("candidates")).longValue()) {
            warnings.add("scanned=" + mine.get("scanned") + " differs from candidates=" + listed.get("candidates"));
        }
        // The scan's own counts must agree with what is actually in results.jsonl.
        final Map<String, Object> counts = ClusterInfoCollector.asMap(mine.get("counts"));
        for (String status : List.of("OK", CORRUPT_STATUS)) {
            final long inFile = counted.getOrDefault(status, 0);
            final Object inSummary = counts.get(status);
            if (inSummary instanceof Number n && n.longValue() != inFile) {
                warnings.add("results.jsonl has " + inFile + " " + status + " records but summary.json says " + inSummary);
            }
        }
    }

    private static void describeMetadataReports(
        Map<String, Map<String, Object>> reportsByDir,
        List<String> corruptBlobs,
        List<String> notes,
        List<String> warnings
    ) {
        if (reportsByDir.isEmpty()) {
            warnings.add("no metadata-reports found, so the completeness of the metadata copy is unknown");
            return;
        }
        int problems = 0;
        for (Map<String, Object> report : reportsByDir.values()) {
            final boolean badExit = Number.class.isInstance(report.get("rclone_exit"))
                && ((Number) report.get("rclone_exit")).intValue() != 0;
            final boolean hasProblems = ClusterInfoCollector.asList(report.get("problems")).isEmpty() == false;
            if (badExit || hasProblems) {
                problems++;
                warnings.add(
                    "metadata fetch problem for ["
                        + report.get("dir")
                        + "]: rclone_exit="
                        + report.get("rclone_exit")
                        + " problems="
                        + report.get("problems")
                );
            }
        }
        notes.add("metadata reports: " + reportsByDir.size() + " directories fetched, " + problems + " with problems");
        // Each corrupt blob needs its shard's metadata to have been fetched.
        for (String blob : corruptBlobs) {
            final int cut = blob.lastIndexOf('/');
            final String shardDir = cut > 0 ? blob.substring(0, cut) : blob;
            final Map<String, Object> report = reportsByDir.get(shardDir);
            if (report == null) {
                warnings.add("no metadata report for the shard directory of corrupt blob [" + blob + "]");
            }
        }
    }

    private static Map<String, Object> readJsonObject(Path file) {
        try {
            return XContentHelper.convertToMap(XContentType.JSON.xContent(), Files.readString(file, StandardCharsets.UTF_8), false);
        } catch (IOException | RuntimeException e) {
            return Map.of();
        }
    }

    /** @return the records of every {@code *.jsonl} metadata report, keyed by the directory each describes */
    private static Map<String, Map<String, Object>> readMetadataReports(Path dir) throws IOException {
        final Map<String, Map<String, Object>> byDir = new TreeMap<>();
        if (Files.isDirectory(dir) == false) {
            return byDir;
        }
        try (Stream<Path> files = Files.list(dir)) {
            for (Path file : files.filter(f -> f.getFileName().toString().endsWith(".jsonl")).sorted().toList()) {
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    if (line.isBlank() == false) {
                        try {
                            final Map<String, Object> record = XContentHelper.convertToMap(XContentType.JSON.xContent(), line, false);
                            byDir.put(String.valueOf(record.get("dir")), record);
                        } catch (RuntimeException e) {
                            // An unreadable report line leaves its directory unreported, which the caller flags as a warning.
                        }
                    }
                }
            }
        }
        return byDir;
    }
}
