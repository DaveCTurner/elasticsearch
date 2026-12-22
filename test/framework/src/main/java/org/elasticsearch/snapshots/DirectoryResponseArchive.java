/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.PathUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * THROWAWAY incident tooling (do not merge): a {@link ResponseArchive} that writes each response to its own file.
 *
 * <p>Layout, for each cluster: {@code <root>/<clusterId>/NNN_<METHOD>_<path>.json} holding the response body exactly as received,
 * {@code NNN_..._request.json} holding the request body where there was one, and {@code _manifest.tsv} with one line per call:
 * sequence, UTC time, method, path and query, outcome ({@code OK} or {@code ERROR: ...}) and the response file name. Failed calls get a
 * manifest line but no response file.
 *
 * <p>The responses are real cluster and deployment data, so directories and files are created readable by the owner only where the file
 * system supports POSIX permissions.
 */
public final class DirectoryResponseArchive implements ResponseArchive {

    private static final boolean POSIX = PathUtils.getDefaultFileSystem().supportedFileAttributeViews().contains("posix");
    private static final FileAttribute<?> DIR_PERMISSIONS = PosixFilePermissions.asFileAttribute(
        PosixFilePermissions.fromString("rwx------")
    );
    private static final FileAttribute<?> FILE_PERMISSIONS = PosixFilePermissions.asFileAttribute(
        PosixFilePermissions.fromString("rw-------")
    );

    private final Path root;
    private final Map<String, ClusterArchive> clusters = new ConcurrentHashMap<>();

    public DirectoryResponseArchive(Path root) {
        this.root = root;
    }

    public Path root() {
        return root;
    }

    @Override
    public ResponseArchive forCluster(String clusterId) {
        return clusters.computeIfAbsent(clusterId, id -> new ClusterArchive(root.resolve(safe(id, 64))));
    }

    /** Calls recorded without a cluster context have nowhere meaningful to go. */
    @Override
    public void record(
        String method,
        String pathAndQuery,
        @Nullable String requestBody,
        @Nullable String responseBody,
        @Nullable String error
    ) {
        forCluster("_unattributed").record(method, pathAndQuery, requestBody, responseBody, error);
    }

    private static String safe(String s, int maxLength) {
        final String cleaned = s.replaceAll("[^A-Za-z0-9._-]", "_");
        return cleaned.length() > maxLength ? cleaned.substring(0, maxLength) : cleaned;
    }

    private static final class ClusterArchive implements ResponseArchive {
        private final Path dir;
        private int sequence = 0;

        ClusterArchive(Path dir) {
            this.dir = dir;
        }

        @Override
        public ResponseArchive forCluster(String clusterId) {
            return this;
        }

        @Override
        public synchronized void record(
            String method,
            String pathAndQuery,
            @Nullable String requestBody,
            @Nullable String responseBody,
            @Nullable String error
        ) {
            try {
                if (Files.isDirectory(dir) == false) {
                    if (POSIX) {
                        Files.createDirectories(dir, DIR_PERMISSIONS);
                    } else {
                        Files.createDirectories(dir);
                    }
                }
                final String stem = String.format(Locale.ROOT, "%03d_%s_%s", ++sequence, method, safe(pathAndQuery, 120));
                String responseFile = "";
                if (responseBody != null) {
                    responseFile = stem + ".json";
                    write(dir.resolve(responseFile), responseBody);
                }
                if (requestBody != null) {
                    write(dir.resolve(stem + "_request.json"), requestBody);
                }
                final String line = String.join(
                    "\t",
                    String.valueOf(sequence),
                    Instant.now().toString(),
                    method,
                    pathAndQuery,
                    error == null ? "OK" : "ERROR: " + error.replace('\n', ' ').replace('\t', ' '),
                    responseFile
                ) + "\n";
                final Path manifest = dir.resolve("_manifest.tsv");
                if (Files.exists(manifest) == false && POSIX) {
                    Files.write(manifest, new byte[0], StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                    Files.setPosixFilePermissions(manifest, PosixFilePermissions.fromString("rw-------"));
                }
                Files.writeString(manifest, line, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                // Losing the archive must not lose the analysis, but it must not be silent either.
                throw new UncheckedIOException("could not archive response for " + method + " " + pathAndQuery, e);
            }
        }

        private static void write(Path file, String content) throws IOException {
            if (POSIX) {
                Files.deleteIfExists(file);
                Files.write(file, content.getBytes(StandardCharsets.UTF_8), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
            } else {
                Files.writeString(file, content, StandardCharsets.UTF_8);
            }
        }
    }
}
