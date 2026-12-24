# Azure snapshot corruption: investigation notes and tooling

Read this first if you are an agent (or person) picking up the Azure snapshot corruption incident work on this branch.
It is incident tooling, **not for merging to `main`**. Everything here is throwaway.

## The incident, in short

- A race in the Azure repository implementation corrupted some `__<UUID>` data blobs in snapshot repositories on Elastic Cloud Hosted
  (ECH) deployments. The race is fixed, and older clusters were mitigated with a settings change: the `repository_azure` thread pool
  size, visible per node in `GET _nodes/settings`.
- The corruption is a **duplicated 64KiB block replacing a different 64KiB block** in the blob. The blob length is unchanged, the
  original block is gone, so **byte-level repair is not feasible**. A length check does not detect it; only the Lucene footer CRC32 does.
- Colleagues produce the list of corrupt blobs by verifying CRC32 checksums. Our job is to decide a **remedy per corruption**. Only ECH
  deployments are in scope.

## Facts about snapshot repositories that drive every decision

- Data blobs `indices/<indexUUID>/<shard>/__<id>` (or `.partN`) are write-once and never overwritten. A corrupt blob was corrupt from
  the moment it was written. Soft delete, blob versions and GRS replicas hold the same corrupt bytes, so they do not help.
- Blobs are shared across snapshots. Incremental snapshots dedupe against the shard's `index-<gen>` by file name, length and checksum,
  and never re-read blob contents, so **a new snapshot never replaces a corrupt blob**. Every later snapshot that still contains that
  segment file keeps referencing it.
- Deleting snapshots only reads metadata, so it works with corrupt data blobs. A blob is removed once nothing references it. Never
  hand-delete or hand-edit blobs in the container; replacing one is only safe with a byte-identical copy verified against the recorded
  length and checksum.
- Restore fails loudly with `CorruptIndexException` on checksum verification. Affected snapshots still look `SUCCESS`, so they are latent
  traps. There is no dry-run restore.
- Searchable-snapshot mounts read blobs directly, so a corrupt blob is a **live failure** there. Snapshot deletion is refused while
  indices are mounted from the snapshot.
- SLM retention counts snapshots, not healthy snapshots, so corrupt snapshots can occupy `min_count` slots while good ones expire.
  There is no API that pauses retention alone: use `POST _slm/stop` (also stops scheduled snapshots) or move `slm.retention_schedule`.
  ILM's delete phase with `delete_searchable_snapshot` also deletes snapshots.

## Decision framework per corrupt blob

| Situation | Remedy |
|---|---|
| File still on a live primary or replica | Take a fresh full snapshot into a **new repository or new `base_path`** from a fixed or mitigated node, verify, test-restore, then delete the corrupt snapshots from the old repo. Take the new snapshot first so nobody is without a backup. |
| Index live but the segment has merged away | The affected snapshots are dead for that shard. A fresh snapshot covers the current data; then delete the old ones. |
| Another good copy exists (CCR follower, another cluster's repo, an earlier clone) | Restore or re-snapshot from it, or copy the blob back only after verifying length and CRC. |
| Searchable-snapshot mount | Get a good snapshot, remount from it, drop the old mounts, then delete the old snapshot. If the data is expendable, delete the index early (ILM `delete_searchable_snapshot` also removes the snapshot). |
| No good copy anywhere | Restore the unaffected shards, treat the damaged ones as lost. Optional salvage: reassemble the shard offline and run Lucene `CheckIndex -exorcise` (drops whole segments, so loses every document in them). Often acceptable for short-retention ILM indices. |
| Expendable and unmounted | Leave to age out, or delete early if a newer good snapshot covers the index. Record which snapshots are affected so nobody restores from them. |

Always record per index or snapshot what was decided: left to expire, deleted, or data lost.

## The analyser

Code (all on branch `2026/12/22/azure-corruption-investigation`, in `server/` tests and `test/framework`, package
`org.elasticsearch.snapshots`):

| File | Role |
|---|---|
| `test/framework/.../CorruptBlobAnalyser.java` | Core. Reads repository metadata and the corrupt blob list, classifies each blob, rolls up per index. |
| `test/framework/.../CorruptBlobMultiAnalyser.java` | Runs the analyser over many repositories; isolates per-repository failures; writes the cross-repository overview. |
| `test/framework/.../AdminConsoleClusterLocator.java` | Resolves a cluster ID to a deployment via the admin console `POST /api/v1/deployments/_search` and derives the proxy base URI. |
| `test/framework/.../ClusterInfoCollector.java`, `ClusterInfoFormatter.java` | Read-only `GET`s through the management proxy; formatting; joins corrupt files to live segments. |
| `test/framework/.../ResponseArchive.java`, `DirectoryResponseArchive.java` | Keeps every raw API response on disk with a manifest. |
| `server/src/test/.../CorruptBlobAnalyserRunnerTests.java` | The command-line entry point (a gated test). |
| `server/src/internalClusterTest/.../CorruptBlobAnalyserIT.java` | Builds a real `fs` repo with snapshots and merges and checks the analyser against ground truth. |
| `server/src/test/.../ClusterInfoCollectorTests.java`, `AdminConsoleClusterLocatorTests.java` | Unit tests against a loopback server standing in for the admin console. |

### Inputs

An **evidence tree**: any directory tree containing, per scanned cluster, the output of the blob CRC scan:

```
<dir>/results.jsonl             one JSON object per scanned blob: cluster_id, blob, status (OK | CRC_MISMATCH), size, computed, footer, account, container
<dir>/summary.json              the scan's own coverage/evidence/verdict and per-storage-location counts
<dir>/metadata-reports/*.jsonl  per-directory outcome of fetching the metadata (rclone exit code, problems)
<dir>/metadata/<account>/<container>/snapshots/<clusterId>/...   repository metadata, mirroring the blob paths
```

The tool walks the tree for `results.jsonl`, takes the `CRC_MISMATCH` records as the corrupt blobs, and analyses the metadata under
`metadata/<account>/<container>` next to each. Needed per repository: `index.latest`, the latest root `index-N` (`RepositoryData`), and for
each shard with a corrupt blob its current `indices/<indexUUID>/<shard>/index-<gen>`. **No data blobs are needed or read.** Each scan
record's size and footer are cross-checked against the snapshot's record of the file (expected: same length and footer, different content
CRC), and the scan's own caveats are surfaced as `WARNING` lines (incomplete coverage/metadata, unverified multi-part blobs, non-zero
exit codes, rclone problems, statuses other than OK/CRC_MISMATCH, summary counts disagreeing with `results.jsonl`, missing summary).
Optionally the admin console URL plus an `Authorization` header can be given, to look up live cluster information.

### Running it

```
export CORRUPT_ADMIN_AUTHORIZATION="ApiKey $(security find-generic-password -s ADMIN_EC_API_KEY -w | jq -r .key)"

./gradlew :server:test --rerun --tests org.elasticsearch.snapshots.CorruptBlobAnalyserRunnerTests \
  -Dtests.corrupt.evidence=/path/to/evidence-tree \
  -Dtests.corrupt.report=/path/to/report.txt \
  -Dtests.corrupt.responses_dir=/path/to/responses \
  -Dtests.corrupt.admin_url=https://<admin console>
```

- Without `tests.corrupt.admin_url` only the offline metadata analysis runs and nothing touches the network.
- With it, `tests.corrupt.responses_dir` is **required**.
- `-Dtests.corrupt.only=<clusterId>[,<clusterId>...]` reruns just some repositories.
- `-Dtests.corrupt.inspect=false` does the deployment lookup but skips the live cluster inspection.
- `-Dtests.corrupt.max_indices=N` caps live inspection per cluster (default 100). Each index costs several proxied GETs.
- Use `--rerun`: Gradle otherwise treats the task as up to date when only file contents or the environment changed.
- The auth header is read **only from the environment variable** `CORRUPT_ADMIN_AUTHORIZATION` (full header value), never from a system
  property, so it stays out of the process list and out of Gradle build-scan command lines.
- The test fails at the end if any repository could not be analysed, after the full report has been written.

### Force-merge mitigation advice

With live inspection on, each affected index gets a `force-merge mitigation:` verdict, and the overview lists them. The idea: a snapshot
only uploads files in the primary's current commit, so once the primary rewrites the bad segment under a new name, new snapshots stop
referencing the bad blob. Force-merging to one segment (after a rollover if the index is a data stream's write index) forces that.

Every active copy matters, not just the primary: a replica still holding the bad segment would snapshot the bad blob again if it were
promoted. So a segment only counts as gone once no active copy holds it **and** the shards are settled (all copies STARTED, the expected
number of copies present, none relocating, so stale copies get deleted).

- `FORCE_MERGE_WOULD_HELP`: some active copy still holds the bad segment and has other segments. The lines say which copies hold it
  (and warn if the primary has already dropped it but a replica has not), whether to roll over first, give the `_forcemerge` request (not
  executed by the tool), warn if there is no replica, and mark `PRIORITY` if no clean snapshot of the index exists. Force-merge runs on every copy.
- `ALREADY_MERGED_AWAY`: no active copy holds the segment and every shard is settled. Refresh the metadata copy and rerun to confirm a clean
  snapshot exists.
- `NOT_YET_SAFE`: no active copy holds it, but a copy is unassigned, relocating or initialising and may still have it. Rerun once green.
- `FORCE_MERGE_IS_NO_OP`: the bad segment is its copy's only segment.
- `NOT_APPLICABLE`: index gone, a searchable-snapshot mount, or live segments unavailable.

It does not repair existing snapshots (they stay bad until SLM retention expires them) and deliberately ignores the merge's cost. Whether
the live copy itself is sound cannot be seen through the API.

### Output

The report starts with an overview across all repositories (counts per cluster; indices with **no unaffected `SUCCESS` snapshot**;
searchable-snapshot mounts at risk; failed repositories), followed by one block per repository:

1. cluster ID, deployment ID, `ref_id`, proxy base URI (or `deployment lookup failed: ...`);
2. live cluster information: Elasticsearch and node versions; the `repository_azure` thread pool setting as value to node count;
   repository definitions; SLM status, stats and policies (retention, last success and failure, next run); mounts reading affected
   snapshots with shard states and unassigned reasons; inspection errors;
3. blob counts by classification: `REFERENCED`, `UNREFERENCED` (garbage from a failed snapshot, harmless), `INDEX_UNKNOWN`,
   `SHARD_METADATA_UNAVAILABLE`;
4. one line per corrupt blob: index, shard, Lucene file, length, referencing snapshots, and a `live:` note saying whether the segment is
   still on a live shard copy, merged away, or the index is gone;
5. a per-index summary: affected shards, affected and unaffected snapshots, newest unaffected `SUCCESS` snapshot, and a live-state line
   (docs, size, shards, ILM phase and delete timing, shard states).

Raw API responses are saved as `<responses_dir>/<clusterId>/NNN_<METHOD>_<path>.json`, with `NNN_..._request.json` for POSTs and a
`_manifest.tsv` listing every call (sequence, UTC time, method, path and query, `OK` or `ERROR: ...`, file). Failed calls have a manifest
line but no file. These are real cluster data: files are owner-only and **must not be put anywhere shared**. The `Authorization` header is
never written.

## Reaching an ECH cluster's admin API

- `estc` has no command for this. `estc es-serverless` is serverless only (a project lookup for an ECH cluster ID returns "not found"),
  and `estc observability ... api` talks to Elastic's own observability cluster. `fetch-ech-logs` is logs only.
- The analyser talks to the admin console directly:
  - `POST /api/v1/deployments/_search` with a `nested` query on `resources.elasticsearch` and a `term` on
    `resources.elasticsearch.info.cluster_id` gives the deployment ID and the Elasticsearch `ref_id`.
  - The management proxy is
    `GET /api/v1/deployments/{deployment_id}/elasticsearch/{ref_id}/proxy/{es_path}` and **requires the header
    `X-Management-Request: true`**. The spec describes it as management-only, not high performance.
- The admin API spec was read from a local `~/src/cloud` checkout (`scala-services/adminconsole/.../apidocs-full.json`). That checkout was
  about two years old, so confirm against the live API. A `clusters/elasticsearch/{cluster_id}/proxy` route does **not** exist in it.

## Safety rules for agents working on this

- **Read-only.** The collector issues `GET`s only. It deliberately never calls snapshot `_status` (very expensive), `_snapshot/_all`,
  `_verify_integrity` or `_analyze` (read-heavy or not read-only); a test asserts those paths are never requested. Do not add them
  without the user's say-so.
- Do not run any mutating call (SLM stop, snapshot deletion, restore, settings change) without explicit confirmation from the user.
  Decide the plan first.
- Never read credentials out of the keychain on your own, and never write them to files, logs or commit messages. The user supplies the
  `Authorization` header through the environment.
- Treat cluster IDs, deployment IDs, repository settings and archived responses as private. Do not send them to external services.
  Use made-up IDs in tests and examples.
- Follow `AGENTS.md`: no AI attribution trailers on commits (50/72 commit messages), no wildcard imports, run `spotlessApply`.
  Test code must use `PathUtils.get` rather than `Path.of`, and the repo's forbidden-APIs checks apply.

## Verifying changes

```
./gradlew :server:internalClusterTest --tests org.elasticsearch.snapshots.CorruptBlobAnalyserIT
./gradlew :server:test --tests org.elasticsearch.snapshots.ClusterInfoCollectorTests --tests org.elasticsearch.snapshots.AdminConsoleClusterLocatorTests
./gradlew :test:framework:forbiddenApisMain :server:forbiddenApisTest :test:framework:spotlessJavaCheck :server:spotlessJavaCheck
```

## Known limitations and unverified assumptions

- **The tool has not been run against real data or the real admin console.** Everything was tested against synthetic repositories and
  canned responses. Check the first real output, especially the response shapes (`deployments[].id`,
  `resources.elasticsearch[].ref_id` and `.info.cluster_id`) and the `_nodes/settings` thread pool path.
- **Segment-name matching is a hint, not proof** that the exact file is still on disk. Generation-specific files (`_3a_1.fnm`, `.liv`,
  per-field docvalues) can be superseded while the segment lives on; the report flags these. The definitive check is the new snapshot's
  shard `index-<gen>`.
- **"Newest unaffected snapshot" is only as good as the corrupt list.** If the list is incomplete a snapshot can look unaffected when it
  is not.
- Shard-level metadata keys snapshots by name; the analyser joins that to `SnapshotId` assuming names are unique within a repository.
- Cluster lookups run sequentially. A very large number of clusters or indices will be slow, and the proxy is not built for volume.
- The min/max timestamp aggregation (to size the time window lost) is not implemented because it needs a POST body.
- Repository-level verification (`_verify_integrity` with `verify_blob_contents`) is the authoritative cross-check of the corrupt list but
  was intentionally left out of this tooling because of its cost.

## Where this lives

Branch `2026/12/22/azure-corruption-investigation`, several WIP and feature commits on top of `main`. The analyser classes sit in
`test/framework`, so they ship in the shared test-framework jar: squash and keep the branch out of any PR to `main`.
