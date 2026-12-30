# Tier 2 Automated WAN Chaos & Storage-Latency Regression Tests (Future Work)

Date: 2026-12-30
Status: Proposed follow-up to Tier 1 (`compose.yaml` Toxiproxy + `testing/devenv/net-profile.sh`)

## Motivation

Tier 1 gives developers an interactive local sandbox (`just up`, `just net-profile pop1-degraded`, `just storagebench-wan`) to reproduce POP1's ~78 ms WAN RTT, bandwidth caps, silent blackholes, TCP resets, and PostgreSQL lock stalls against real Postgres and S3.

Tier 1 is intentionally manual and wall-clock bound. Tier 2 turns the same failure modes into fast, deterministic, CI-gated regression tests across two complementary layers:

1. **Wire-level real-Postgres chaos tests (`internal/pgstore/pgtest`)** — proves real `pgx`/`pgxpool` connection handling, pipelined `ROLLBACK`, `set_config` transaction-local timeout isolation, and `metastore/pg` SQLSTATE classification over faulted TCP sockets.
2. **Virtual-time multi-pod WAN oracle tests (`internal/storagefake` + `internal/oracle`)** — proves 3-pod leader election, backoff, startup retry, and read-retry behavior across simulated minutes of WAN latency in under 1 s of wall time inside `testing/synctest`.

---

## Component 1: Stdlib Go TCP Chaos Proxy (`internal/pgstore/pgtest`)

Add a small (~150 LoC, zero external dependencies) in-process TCP proxy helper in `internal/pgstore/pgtest` listening on `127.0.0.1:0` and forwarding to `pgtest.Open`'s real PostgreSQL address.

### Capabilities
- **Per-read/write latency & jitter** (programmable on either direction).
- **Byte-count triggers**: e.g., inject `RST` (`(*net.TCPConn).SetLinger(0)` + `Close()`) after `N` downstream bytes on connection `#k` to reliably abort `MetaScan` mid-page or `BeginRead` mid-`Generations` chunk.
- **Silent blackhole window**: pause forwarding for duration `D`, then resume or close, testing `pgxpool` liveness and lease-renewal cancellation.
- **Accounting**: record how many triggers armed/fired so tests assert every injected fault actually happened (matching `specs/oracle.md`'s fail-loud rule).

### Target Regressions
- `MetaScan` pipelined batch hits TCP `RST` / `statement_timeout` (`57014`) mid-page → `pgstore` rolls back or evicts the broken connection cleanly, `metastore/pg` classifies it as `ErrScanUnavailable`, and `sessionStore`'s `sessionIter` resumes strictly after `lastKey` with zero duplicate or skipped keys.
- `BeginRead` with `ReadStatementTimeout: 30s` completes a multi-chunk `Generations`/`GenerationBlocks` read that exceeds the 10 s write timeout while subsequent write transactions on the same pool connection still enforce 10 s.
- `firstCatalogLoad` recovers when the proxy blackholes Postgres during initial startup and clears after 2–3 attempts.

---

## Component 2: Virtual-Time WAN Faults in `storagefake` & `internal/oracle`

Extend `internal/storagefake` (`internal/storagefake/faults.go` and `db.go`) to model WAN RTT and transient metadata read errors inside `testing/synctest`:

### Additions to `storagefake`
- `Config.BaseRTT` and `Config.Jitter` (virtual `time.Sleep` on DB round trips inside `synctest` bubbles—taking care to respect the `specs/gotchas.md` per-DID lock / scheduler note for `syncstate` reads).
- `FaultMetaUnavailable`: returns `metastore.ErrReadUnavailable` (for `MetaGet`/`MetaGetMany`) or `metastore.ErrScanUnavailable` (for `MetaScan` page `#N`), with `Fired()` / `Unfired()` accounting.
- `FaultSlowRead` already exists for `BeginRead`; extend or pair with `FaultReadTimeout` returning a transient error on the N-th `BeginRead` to exercise `firstCatalogLoad` and `Maintainer.Rebuild` failure paths.

### Target Oracle Scenario (`internal/oracle/disagg_wan_test.go`)
Run a 3-pod disaggregated cluster inside `synctest` with `BaseRTT: 80ms`:
1. Inject transient `FaultReadTimeout` during pod 3's startup → assert pod 3 retries and reaches readiness without exiting.
2. Inject recoverable `FaultMetaUnavailable` bursts on the active leader → assert `sessionStore` absorbs them with **0 leader session restarts** and **0 event loss**.
3. Inject a sustained outage exceeding `sessionStore`'s retry budget → assert leader restarts back off exponentially (bounded restarts/min across all 3 pods) and recover to full event-log equivalence once faults clear.
4. Exercise steady-state `RunFailedRepoRetry` with legacy backfill (`failedRetryIndexReadyKey` absent) interrupted by `FaultMetaUnavailable` on pass 1, then succeeding on pass 2 and switching to the `retry/failed/*` fast path on pass 3.
