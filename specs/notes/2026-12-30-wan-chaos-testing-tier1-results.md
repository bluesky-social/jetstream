# Local WAN Chaos Testing (Tier 1): Harness Design & Live A/B Results

**Date:** 2026-12-30
**Commit:** `a16f81b` (harness), tested against `main` (`0a3a541`) vs `fix/disagg-db-latency-resilience` (`a16f81b` and `eafb022`)
**Related:** `specs/notes/2026-12-30-pop1-wan-latency-resilience.md` (code improvements), `specs/notes/2026-12-30-wan-chaos-testing-tier2.md` (future CI/oracle automation)

---

## 1. Motivation & Constraints

Local unit and `just test-storage` runs talk to localhost PostgreSQL and S3 at `< 1 ms` RTT over tiny tables, which hides WAN round-trip amplification, bandwidth-induced timeouts, lock-wait lease starvation, and $O(\text{archive})$ cold-start wire transfer.

Tier 1 adds a developer-runnable local WAN fault harness with three constraints:
- **Stateless & light on disk:** Zero host disk storage—all state lives in `compose.yaml`'s tmpfs mounts, and `just down` removes every container and network cleanly.
- **Zero new Go dependencies** (`AGENTS.md` dependency whitelist intact) and **no root / `tc netem`** (works identically on Linux and macOS).
- **Fast local iteration:** Direct ports (`:15432`, `:18333`, `:19000`) stay untouched so normal tests and fixture seeding run at full localhost speed, while timed probes and live `jetstream serve` instances traverse the faulted proxy ports.

---

## 2. Harness Architecture (`a16f81b`)

```mermaid
flowchart LR
  subgraph Host["Local developer"]
    JS["jetstream serve / storagebench probe"]
    SEED["storagebench fixture seed (fast)"]
  end

  subgraph Compose["compose.yaml (tmpfs-only, just up / just down)"]
    TP["Toxiproxy 2.12.0\n:15433 (PG) / :18334 (SeaweedFS) / :19002 (MinIO)\ncontrol API :8474"]
    PG["postgres:18.6 (:15432)"]
    SW["seaweedfs (:18333)"]
    MN["minio (:19000)"]
  end

  SEED -->|"direct localhost"| PG
  SEED -->|"direct localhost"| SW
  JS -->|"faulted WAN path"| TP
  TP --> PG
  TP --> SW
  TP --> MN
```

### Components
- **`compose.yaml` + `testing/devenv/toxiproxy.json`:** Digest-pinned `ghcr.io/shopify/toxiproxy:2.12.0`, read-only config mount, `127.0.0.1`-only ports (`8474`, `15433`, `18334`, `19002`).
- **`testing/devenv/net-profile.sh` + `just net-profile` / `just net-reset`:**
  | Profile | Effect | Failure mode modeled |
  |---|---|---|
  | `pop1-steady` | PG `39 ms ±8 ms` each way (~78 ms RTT ±16 ms); S3 ~10 ms RTT | POP1 normal WAN baseline |
  | `pop1-degraded` | PG `60 ms ±30 ms` each way (~120 ms RTT ±60 ms) + `2048 KB/s` cap; S3 ~30 ms | Congested WAN / elevated RTT |
  | `pop1-severe` | PG `100 ms ±50 ms` each way (~200 ms RTT ±100 ms) + `512 KB/s` cap; S3 ~50 ms | Severe WAN saturation / TCP retransmit collapse |
  | `pg-blackhole [sec=8]` | Silent drop (`timeout: 0`) on `:15433` for `N` s, auto-clears on exit/`INT`/`TERM` | NAT/route blackhole > 3 s lease TTL |
  | `pg-reset-storm [prob=0.15]` | PG ~80 ms RTT + `reset_peer` (`timeout: 200 ms`) at probability `prob` | Mid-query TCP `RST` / `unexpected EOF` storm |
  | `pg-lock-stall [sec=6] [db]` | Holds `ACCESS EXCLUSIVE` lock on `<db>.metadata_kv` in Postgres for `N` s | Deterministic `SQLSTATE 55P03` (`lock_timeout`) / `57014` (`statement_timeout`) |
  | `s3-slow` | SeaweedFS & MinIO `150 ms ±30 ms` each way + `512 KB/s` cap | S3 upload/footer backpressure |
  | `status` / `reset` | Print active toxics / remove all toxics | Control & cleanup |
- **`cmd/storagebench` + `just storagebench-wan`:**
  - Added `--probe-pg-url` (`JETSTREAM_BENCH_PROBE_PG_URL`), `--probe-s3-endpoint` (`JETSTREAM_BENCH_PROBE_S3_ENDPOINT`), and `--pg-read-statement-timeout`. Fixtures seed over direct `:15432`/`:18333` in seconds; timed pod-start and scan probes run over `:15433`/`:18334` (automatically switching to `:19002` when MinIO `:19000` is selected, and refusing mismatched custom endpoints without an explicit probe override).
  - `footers` measures cold start (`Follower.Refresh`) + active-only `Maintainer.Rebuild` invariant check without uploading block objects (only tiny synthetic footers, ~60 MiB tmpfs for 600 segments).
  - `retryscan` times both the indexed `retry/failed/*` scan and the legacy full `repo/*` scan on the same database.

### Developer Quickstart
```sh
just up
just net-profile pop1-degraded
just storagebench-wan footers --segments 600 --blocks-per-segment 680 --dids-per-block 8
just storagebench-wan retryscan --repos 100000 --failed-share 0.005 --passes 1
just net-reset && just down
```

---

## 3. Live A/B Chaos Results (`main` vs Fix Branch)

All live runs used the same tmpfs archive (`600` sealed segments / `408,000` `generation_blocks` / `408,600` `objects` / `61.8 MiB` footers / `228 MiB` DB; plus `100,000` `repo/*` rows at `0.5%` failed for `retryscan`) driven against `cmd/simulator` (`500` accounts, `30 commits/sec`) through Toxiproxy `:15433`/`:18334`.

### Round 1 (`main` `0a3a541` vs Initial 6 Fixes `a16f81b`)

| Scenario | `main` (`0a3a541`) | Branch (`a16f81b`) | Finding |
|---|---:|---:|---|
| **`Maintainer.Rebuild` (`pop1-steady`, ~78 ms)** | `2.76 s` ($O(\text{archive})$) | **`0.65 s`** ($O(\text{active + hot})$) | **4.3× faster** at 600 segs; constant at 9.7k segs |
| **Startup `first catalog load` during 7 s `segment_generations` lock** | **Crashed exit 1** (`55P03`) | **Survived & ready** (retried both `55P03` and `57014`) | Startup CrashLoopBackOff eliminated |
| **Retry scan (`100k` repos, `0.5%` failed) under `pop1-steady`** | `1.19–1.67 s` (`7m57s–11m9s` POP1 extrap.) | **`351 ms`** (`retry/failed/*` + `GetMany`) | **3.4–4.8× faster** ($O(\text{failed})$) |
| **Retry scan (`100k` repos, `0.5%` failed) under `pop1-severe`** | **`1m 16.7 s`** (`8h31m` POP1 extrap.) | **`1.35 s`** | **56.7× faster** |
| **Live 18 s `pg-reset-storm 0.85`** | `3` restarts, `13.64 s` rebuild, **0** backoff logs, `100` `meta_read` errs | `4` restarts, `4.34 s` rebuild, **3** backoff logs, `275` retried `meta_read`s | Backoff + read retry + fast rebuild verified |
| **Cold pod start under `pop1-degraded` / `pop1-severe`** | Timeout (`40.7 s` stale / `>120 s`) | `43.5 s` PG reads / `>120 s` timeout | **Exposed Gap #1:** cold start still read 408k sealed block rows |
| **Live 5.3 s `metadata_kv` lock (`pg-lock-stall`)** | `lease_lost = 1`, still rebuilding at +3 s | `lease_lost = 1`, rebuilt 55 hot batches in `725 ms` | **Exposed Gap #2:** `hot_batch` holding `archive (id=1)` starved `Lease.Renew` |

### Round 2 (`main` `0a3a541` vs Final Branch `eafb022`, after Gaps #1 & #2 fixed)

| Scenario | `main` (`0a3a541`) | Intermediate (`a16f81b`) | Final (`eafb022`) |
|---|---:|---:|---:|
| **Cold pod start (`pop1-steady`, `storagebench`)** | — | `5.37 s` load, `287 MiB` heap ex-cache | **`2.33 s` load** (2.3× faster), **`202 MiB` heap ex-cache** |
| **Cold pod start (`pop1-degraded`, 120 ms / 2 MB/s)** | **Timeout > 55 s** (`40.7 s` stale) | `43.5 s` PG reads | **Booted & rebuilt in `11 s`** (`5.47 s` PG reads — **8× faster**, `0.98 s` rebuild) |
| **Cold pod start (`pop1-severe`, 200 ms / 512 KB/s)** | **Timeout > 55 s** (`> 120 s`) | **Timeout > 120 s** | **Booted & rebuilt in `19 s`** (`8.64 s` PG reads, `0` errors/restarts) |
| **Live `3.8 s` `metadata_kv` lock (>3 s lease, <5 s `lock_timeout`)** | **`lease_lost = 1`**, session torn down, `12` `meta_read` errs, `1,643` events | — | **`lease_lost = 0`, `restart = 0`, `0` PG errs**, `3,658` events appended |
| **Live `5.5 s` `metadata_kv` lock (>5 s `lock_timeout`)** | `restart = 1`, `87` `meta_read` errs, still rebuilding at +3 s | `lease_lost = 1` | **`lease_lost = 0`**, clean `restart = 1`, `3` `meta_read` errs, rebuilt in **`0.85 s`** |

---

## 4. Next Steps (Tier 2)

Tier 1 is manual and wall-clock bound. Automated CI/oracle regression coverage (stdlib Go TCP chaos proxy in `internal/pgstore/pgtest` + virtual-time `BaseRTT`/`FaultMetaUnavailable` oracle scenario in `internal/storagefake` / `internal/oracle`) is specified in `specs/notes/2026-12-30-wan-chaos-testing-tier2.md`.
