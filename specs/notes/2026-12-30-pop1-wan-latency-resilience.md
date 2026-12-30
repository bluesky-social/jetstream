# Disaggregated WAN Latency Resilience: POP1 Outage Root Causes & Code Improvements

**Date:** 2026-12-30
**Incident:** APP-4511 / PD #5994 (`pop1` Jetstream writer-session restart storm and pod startup crashes)
**Branch:** `fix/disagg-db-latency-resilience` (built on `main` `0a3a541` / PR #395)
**Related:** `specs/notes/2026-12-30-wan-chaos-testing-tier1-results.md`, `specs/notes/2026-12-30-wan-chaos-testing-tier2.md`, `specs/notes/2026-09-25-disaggregated-storage-v2-design.md`, `specs/invariants.md`

---

## Summary

On 2026-12-30 (00:00–04:15 UTC), `pop1` Jetstream suffered a 3+ hour writer-session restart storm (**87 session restarts**, **66 full-catalog `read` timeouts**, **55 `meta_read` timeouts**, **23 `Maintainer.Rebuild` runs averaging 63.1 s / p99 81.5 s**, downstream lag up to 267 s), followed by **4 CrashLoopBackOff container exits** (PD #5994) during mitigation rollout. `pop2` had zero errors and zero restarts over the same window.

Jetstream's hot write path was already pipelined for WAN latency, so steady-state `hot_batch` and `read_changes` handled `pop1`'s ~78 ms baseline RTT to `us-east-2` RDS. The defects lived in **control-plane and cold-path assumptions inherited from local Pebble**—six identified directly from the incident and two more surfaced during local WAN chaos testing (`specs/notes/2026-12-30-wan-chaos-testing-tier1-results.md`).

All eight fixes landed as atomic commits, each individually reviewed with cross-model Roast (`claude-opus-5-5` finder + `gpt-6.3-astra` verifier, 0 findings), backed by focused property-based tests and full CI + real-Postgres verification (`0` lint issues, `3,916` short tests passing).

---

## 1. Incident Telemetry (`pop1` vs `pop2`, 2026-12-30)

Steady-state Prometheus measurements (2026-12-30 05:00–08:00 UTC, post-mitigation) vs incident window (00:00–04:00 UTC):

| PG txn `kind` | `pop1` steady p50 | `pop2` steady p50 | `pop1` steady mean | `pop2` steady mean | `pop1` incident mean (00–04Z) |
|---|---:|---:|---:|---:|---:|
| `hot_batch` | 77.5 ms | 22.2 ms | 68.4 ms | 27.9 ms | 79.7 ms |
| `meta_read` | 78.2 ms | 19.9 ms | 66.1 ms | 30.4 ms | 67.1 ms |
| `read_changes` | 77.8 ms | 20.4 ms | 65.3 ms | 24.9 ms | 116.2 ms |
| `metadata` | 160.6 ms | 42.9 ms | 155.6 ms | 64.1 ms | 164.9 ms |
| `objects` | 160.2 ms | 45.5 ms | 147.2 ms | 78.0 ms | 160.5 ms |
| `fold` | 172.3 ms | 82.8 ms | 213.0 ms | 98.4 ms | 250.8 ms |
| `seal` | 1228.8 ms | 614.4 ms | 861.9 ms | 491.2 ms | 2266.7 ms |
| `read` (full snapshot) | >1638 ms* | 614.4 ms | **10,407 ms** | **563.8 ms** | **14,213 ms** |

*\*Top histogram bucket is `1.6384 s`; `sum/count` gives the true mean.*

Loki `ERROR` breakdown on `pop1` (00:00–04:30 UTC):
- **58×** `maintainer: rebuild: load snapshot: pgstore: read generations` → `SQLSTATE 57014`
- **8×** `maintainer: rebuild: load snapshot: pgstore: read generation_blocks` → `SQLSTATE 57014`
- **21×** `hot writer failed` (`19×` hot batch, `2×` durable metadata) cascaded from `metadata iterate: pgstore: meta scan` → `SQLSTATE 57014`

PR #395 (`0a3a541`) isolated `RunFailedRepoRetry` onto a read-only `ScanStore` and deferred transient scan errors, stopping that specific trigger. The fixes below address the blast radius and underlying control-plane bottlenecks.

---

## 2. Code Improvements & Preserved Invariants

### 2.1 Chunk `Generations` reads & $O(\text{active + hot})$ `Maintainer.Rebuild` (`6b376e1`)
- **Files:** `internal/pgstore/read.go`, `internal/catalog/invariants.go`, `internal/ingest/maintainer/rebuild.go`
- **Problem:** `readTx.Generations` queried all ~9.7k generations in a single unchunked statement (58 of 66 snapshot timeouts), and `Maintainer.Rebuild` called full `catalog.LoadSnapshot` (dumping ~9.7k generations, ~7.4M `generation_blocks`, ~7.4M `objects`) plus a redundant second `HotBatches` read on every session start.
- **Fix:**
  - Chunked `pgstore.readTx.Generations` by `r.limits.generations`.
  - Added `catalog.LoadActiveSnapshot(ctx, rtx, framesFrom)` and `catalog.InvariantOptions.ActiveOnly`; switched `Maintainer.Rebuild` to load only `archive`, `segments`, `active_blocks`, `hot_batches` (once, with inline frames), active/hot `objects`, and `SnapshotMetaKeys`.
- **Invariants preserved:** Segment index contiguity (`0..n-1`), active-vs-sealed `GenerationID` checks, active block and hot batch seq contiguity + vacancy bridging, active/hot object availability, zero-seq rejection, and `RelayCursor` checks still run on every session start.

### 2.2 Bounded exponential backoff + jitter on leader restarts & acquire errors (`4c86b2b`)
- **Files:** `internal/leader/leader.go`
- **Problem:** After `ErrRestartSession` (or repeated DB acquire errors), `leader.Run` slept a flat `AcquireInterval` (`500 ms`), causing 3 pods to hot-potato the lease and hammer RDS with concurrent rebuilds.
- **Fix:** Added `RestartBackoffMax` (`30 s`) and `RestartBackoffReset` (`30 s`) to `leader.Config`. First failover stays fast (`AcquireInterval`); consecutive rapid failures and consecutive non-`ErrLockHeld` acquire errors double up to `RestartBackoffMax` with equal jitter `[max(base, d/2), d]`.
- **Invariants preserved:** Restart backoff resets only on a healthy session (`ran >= RestartBackoffReset`), `ErrStandby`, or a **sustained** lock hold by another leader (`heldFor >= RestartBackoffReset`)—brief `ErrLockHeld` polls during multi-pod hot-potato cannot clear backoff.

### 2.3 Retry transient errors on startup `first catalog load` (`f26f090`)
- **Files:** `internal/catalog/follower/follower.go`, `internal/jetstreamd/disagg.go`
- **Problem:** `Build` exited non-zero on any `f.Refresh(ctx)` error during startup, causing CrashLoopBackOff during DB pressure (2026-11-05 and PD #5994).
- **Fix:** Exported `follower.IsFatal(err)` (catalog corruption or foreign `archive_id`) and wrapped initial `f.Refresh(ctx)` in `firstCatalogLoad` (`500 ms`..`30 s` exponential backoff with equal jitter on every attempt including attempt 1), keeping memory-budget verification against `mft.ResidentBytes()` intact before listeners start.
- **Invariants preserved:** Corruption, foreign `archive_id`, and caller cancellation still stop immediately; cancellation preserves the last load error.

### 2.4 Bounded retry on autocommit metadata reads before `sessionStore` ends session (`d19fca1`, `a95d09b`)
- **Files:** `internal/metastore/metastore.go`, `internal/metastore/pg/pg.go`, `internal/jetstreamd/sessionstore.go`
- **Problem:** `sessionStore` called `sess.End()` on the first non-`ErrNotFound` read error, so a single transient timeout or TCP reset on any leader read (e.g. `syncstate` misses at ~36 `meta_read`/s in `pop1`) tore down live ingest.
- **Fix:**
  - Added `metastore.ErrReadUnavailable` and `metastore.IsTemporaryReadError`; classified transient PG availability errors on `Get`/`GetMany` in `metastore/pg` while guarding against misclassifying caller context cancellation.
  - Retried transient `Get`, `GetMany`, `NewIter`, and mid-scan `sessionIter.Next()` (resuming strictly after `lastKey` via `append(lastKey, 0)`) up to 4 attempts (`100 ms`..`1 s` equal jitter) before calling `sess.End()`.
- **Invariants preserved:** Non-transient/corruption errors never retry; exhausted retries still call `sess.End()` (clean `ErrRestartSession`, never fatal pod exit); `ScanStore` (`RunFailedRepoRetry`) bypasses `sessionStore` and still fails fast to defer.

### 2.5 Decouple bulk-read `statement_timeout` from short-txn write timeout (`3d018d1`)
- **Files:** `internal/pgstore/pgstore.go`, `internal/pgstore/read.go`, `internal/pgstore/meta.go`, `internal/jetstreamd/storage.go`, `internal/jetstreamd/disagg.go`, `cmd/jetstream/main.go`
- **Problem:** One hardcoded `10 s` `statement_timeout` governed both locked write transactions and read-only catalog snapshots / `MetaScan` pages; `GenerationBlocks` chunks of `256` (~256k rows) still timed out 8× during the incident.
- **Fix:**
  - Kept pool connection `statement_timeout = 10 s` for writes; added `pgstore.DefaultReadStatementTimeout = 30 s` wired through `JETSTREAM_PG_READ_STATEMENT_TIMEOUT` / `--pg-read-statement-timeout`.
  - Applied transaction-locally via `SELECT set_config('statement_timeout', $1, true)` in `BeginRead` and in a single-round-trip pipelined `BEGIN READ ONLY ... COMMIT` batch in `metaScan`.
  - Clamped sub-millisecond positive durations in `durationParam` to `1ms` (avoiding PostgreSQL `0ms` = disabled timeout) and halved `readStatementGenerations` to `128`.
- **Invariants preserved:** Pool `SHOW statement_timeout` stays `10s`; `MetaScan` remains 1 network RTT.

### 2.6 `retry/failed/<did>` secondary index + migration key rules (`1651505`, `8309056`)
- **Files:** `internal/ingest/backfill/status.go`, `internal/ingest/backfill/store.go`, `internal/ingest/backfill/retry.go`, `internal/migrate/keys.go`
- **Problem:** Steady-state `RunFailedRepoRetry` full-scanned ~45M `repo/*` rows (~4,500 sequential 10k-row pages, ~350 s RTT floor at 78 ms) to locate a tiny set of `StatusFailed` repos.
- **Fix:**
  - Maintained `retry/failed/<did> = "1"` atomically alongside `repo/<did>` across `stageRepoStatusUpdate`, `stageCompletions`, and `stageDiscovered`, staging **0** extra ops on healthy `not_started → complete` transitions.
  - Steady-state `scanDue` checks `backfill/failed_retry_index_v1`: when present, iterates `retry/failed/*` ($O(\text{failed})$) and batch-reads authoritative `repo/<did>` via `GetMany` (1,000 keys/batch), race-safely pruning stale entries under `countsMu`.
  - New empty archives set the readiness marker in `SeedCounts`; legacy archives run one full `repo/*` scan, backfill `retry/failed/*` additively in 5,000-key batches (never `DeleteRange`, preserving concurrent `OnFail` writes), and commit the marker.
  - Classified `retry/failed/` (`copyPrefixes`) and `backfill/failed_retry_index_v1` (`copyKeys`) in `internal/migrate/keys.go`.

### 2.7 Decouple `leader_lease` from `archive` row-lock stalls (`e02a1d2`)
- **Files:** `internal/pgstore/lease.go`, `internal/pgstore/migrate.go`, `internal/pgstore/pgstore.go`
- **Problem:** Surfaced by local chaos testing: fenced write transactions (`hot_batch`, `fold`, `seal`, `metadata`) acquire a row lock on `archive (id=1)` at `FenceBump` and hold it until `COMMIT`. Any write stalling >= `3 s` (e.g. a `metadata_kv` lock wait) starved `Lease.Renew` on the same `archive` row, causing false `lease_lost` teardowns before `lock_timeout` (`5 s`) even fired.
- **Fix:**
  - Added single-row `leader_lease` table outside `migrations/0001_init.sql` (created in `Initialize` and lazily via advisory-locked DDL on first `Acquire`, preserving `SchemaVersion = 1` and `TestSchemaMatchesDesignDoc`).
  - Strict lock order `leader_lease → archive` (deadlock-free):
    - `Acquire` checks `leader_lease FOR UPDATE` first and returns `ErrLockHeld` immediately without touching `archive` (standby polls never hold `leader_lease` while waiting on writes); when free, locks `archive`, respects higher-epoch or still-renewing legacy binaries on `archive`, and bumps `writer_epoch` on both tables.
    - `Renew` updates `leader_lease` in 1 RTT with a non-blocking MVCC `EXISTS (SELECT 1 FROM archive WHERE id = 1 AND writer_epoch = $1)` check, mirrors `l.lease_expires_at` to `archive` via `FOR NO KEY UPDATE SKIP LOCKED`, and if skipped under write load attempts a brief bounded `lock_timeout` (`50–250 ms`) mirror for rolling-upgrade compatibility without risking lease loss.
    - `Release` clears `leader_lease` immediately and mirrors via `SKIP LOCKED`.

### 2.8 Lazy on-demand sealed `generation_blocks` & `objects` loading in `Follower` (`6c26c4e`)
- **Files:** `internal/catalog/follower/genblocks.go`, `follower.go`, `mirror.go`, `tick.go`, `read.go`, `archive.go`, `feed.go`
- **Problem:** Surfaced by local chaos testing: cold pod startup (`Follower.readTx` with `old == nil`) still transferred all $O(\text{archive})$ `generation_blocks` and sealed-block `objects` rows (~1 GB wire at POP1 scale), arriving stale (`> MaxViewAge`) at 2 MB/s and timing out (`> 120 s`) at 512 KB/s.
- **Fix:**
  - Skipped `rtx.GenerationBlocks` and sealed-block `rtx.Objects` on full loads (`c.full`); header-vs-footer block-offset validation remains eager on boot, and incremental `ReadChanges` seals remain eager.
  - Added bounded single-flight LRU `genBlockCache` (`256` generations ≈ `~175k` objects / `~25 MiB` cap) with reference-counted `ObjectRow` lookup, loaded on demand in `Fetch`, `GenerationParts`, `SealedMetadata`, and `tickFetcher`.
  - Checks `rtx.Generations` on block-count mismatch during lazy load so generations retired by compaction/GC return `catalog.ErrStaleRef` instead of false corruption.
  - Keyed sealed blocks in `BlockCacheKey` by immutable `sealedBlockKey{gen, checksum, block}` (zero I/O, no `context.Background()` blocking, stable across cold start and LRU evictions).

---

## 3. Property-Based Test Coverage (`1c3ac36`, `eafb022`)

| File | Invariants Verified |
|---|---|
| `internal/catalog/invariants_proptest_test.go` | Differential refinement of `LoadActiveSnapshot` + `ActiveOnly` vs `LoadSnapshotFrames` across randomized sealed/active/hot archives and `framesFrom` cutoffs |
| `internal/pgstore/read_chunks_proptest_test.go` | `readChunks` sorted/deduped chunk homomorphism (including `int64` boundary IDs) and `durationParam` positive lower bound (never `0ms`) |
| `internal/leader/backoff_proptest_test.go` | `synctest` state-machine refinement of restart/acquire backoff bounds and reset rules (rapid vs healthy sessions, standby, brief vs sustained other-leader holds, infra errors) |
| `internal/jetstreamd/resilience_proptest_test.go` | `synctest` fault schedules for `firstCatalogLoad` and `memstore`-refinement of `sessionStore` `Get`/`GetMany`/`NewIter`/mid-scan `Next` resume over NUL/`0xff` binary keys |
| `internal/ingest/backfill/retry_index_proptest_test.go` | Stateful `retry/failed/*` index conservation, legacy backfill, stale-key pruning, and exact `scanDue` equivalence vs brute-force map model |
| `internal/catalog/follower/genblocks_proptest_test.go` | Bounded LRU + ref-counted `ObjectRow` conservation across shared object IDs and evictions, plus `synctest`-deterministic single-flight & leader-cancel waiter-retry |
| `internal/pgstore/lease_proptest_test.go` | Real-Postgres stateful `Lease` refinement across `Acquire`, `Renew` (with held `archive` row locks), `Release`, and legacy-binary `archive` takeovers |

---

## 4. Rollout & Open Follow-Ups

- **Zero-downtime rollout:** No `SchemaVersion` bump or manual SQL migration is required. `leader_lease` creates itself idempotently on first `Acquire` and interoperates with `SchemaVersion = 1` binaries during rolling deploys. Existing archives without `backfill/failed_retry_index_v1` run one full `repo/*` scan on their first enabled retry pass (under the `30 s` `JETSTREAM_PG_READ_STATEMENT_TIMEOUT` default), populate `retry/failed/*`, and run $O(\text{failed})$ thereafter.
- **Unresolved external trigger:** What pushed the first `pop1` query over `10 s` at 2026-12-30 00:07 UTC still needs RDS Performance Insights / wait events / `pg_stat_statements` inspection for 00:00–03:35 UTC.
- **Pre-merge check:** Re-run `just mutation-gate` on a clean tree before merging to verify no curated mutant in `internal/pgstore`, `internal/leader`, or `internal/ingest/maintainer` went `STALE`.
- **Chaos & CI follow-ups:** See `specs/notes/2026-12-30-wan-chaos-testing-tier1-results.md` (Tier 1 harness & A/B proof) and `specs/notes/2026-12-30-wan-chaos-testing-tier2.md` (Tier 2 CI TCP chaos proxy & virtual-time WAN oracle).
