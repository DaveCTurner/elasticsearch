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

/**
 * THROWAWAY incident tooling (do not merge): somewhere to keep the raw API responses the analyser's cluster lookups received, so that
 * they can be revisited later instead of surviving only as a summary in the text report.
 *
 * <p>Implementations must never be handed credentials: callers pass only the request path and body and what came back.
 */
public interface ResponseArchive {

    /** An archive that keeps nothing. */
    ResponseArchive NONE = new ResponseArchive() {
        @Override
        public ResponseArchive forCluster(String clusterId) {
            return this;
        }

        @Override
        public void record(
            String method,
            String pathAndQuery,
            @Nullable String requestBody,
            @Nullable String responseBody,
            @Nullable String error
        ) {}
    };

    /** @return the archive for one cluster; calls with the same cluster ID share one sequence and one manifest */
    ResponseArchive forCluster(String clusterId);

    /**
     * Records one API call.
     *
     * @param method       the HTTP method
     * @param pathAndQuery the request path and query, relative to the proxy base (or the admin console root for the deployment search)
     * @param requestBody  the request body, or null if there was none
     * @param responseBody the response body exactly as received, or null if the call failed
     * @param error        why the call failed, or null if it succeeded
     */
    void record(String method, String pathAndQuery, @Nullable String requestBody, @Nullable String responseBody, @Nullable String error);
}
