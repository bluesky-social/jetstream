set shell := ["bash", "-cu"]
set dotenv-load

# Runs the linter and tests
default: lint test

# Lints the code
lint:
    golangci-lint run --timeout 5m ./...

# Scans module dependencies and reachable code for known Go vulnerabilities.
vuln *ARGS="./...":
    govulncheck {{ARGS}}

# Apply Go modernization rewrites
modernize *ARGS="./...":
    modernize -fix -test {{ARGS}}

# Build static command binaries into ./bin, stamping build info
# (version/commit/date) into internal/version via -ldflags. VERSION comes from
# `git describe`; a dirty tree gets a -dirty suffix on the commit.
build:
    #!/usr/bin/env bash
    set -euo pipefail
    pkg="github.com/bluesky-social/jetstream/internal/version"
    version="$(git describe --tags --always --dirty 2>/dev/null || echo dev)"
    commit="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
    if ! git diff --quiet HEAD 2>/dev/null; then
        commit="${commit}-dirty"
    fi
    date="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    ldflags="-extldflags=-static -X ${pkg}.Version=${version} -X ${pkg}.Commit=${commit} -X ${pkg}.Date=${date}"
    export CGO_ENABLED=0
    for cmd in ./cmd/*/; do
        name="$(basename "${cmd}")"
        go build -trimpath -ldflags "${ldflags}" -o "bin/${name}" "${cmd}"
    done

    if [[ "$(go env GOOS)" == "linux" ]]; then
        for cmd in ./cmd/*/; do
            name="$(basename "${cmd}")"
            description="$(LC_ALL=C file -b "bin/${name}")"
            if [[ "${description}" != *"statically linked"* ]]; then
                echo "build: bin/${name} is not statically linked: ${description}" >&2
                exit 1
            fi
        done
    fi

    go build -o bin/ ./examples/...

# Build the Docker image locally, stamping the same build info as `just build`.
# `--load` intentionally keeps this to one platform so the image can be run
# immediately for smoke checks (`docker run --rm jetstream:local version`).
docker-build TAG="jetstream:local" PLATFORM="linux/amd64":
    #!/usr/bin/env bash
    set -euo pipefail
    version="$(git describe --tags --always --dirty 2>/dev/null || echo dev)"
    commit="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
    if ! git diff --quiet HEAD 2>/dev/null; then
        commit="${commit}-dirty"
    fi
    date="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    docker buildx build \
        --load \
        --platform "{{PLATFORM}}" \
        --build-arg "VERSION=${version}" \
        --build-arg "COMMIT=${commit}" \
        --build-arg "DATE=${date}" \
        --tag "{{TAG}}" \
        .

# Remove build artifacts and local data.
clean:
    rm -rf bin
    rm -rf data*

# Start the local dev dependencies (PostgreSQL, SeaweedFS, MinIO; see
# compose.yaml) and wait until they are healthy and provisioned. Idempotent.
# All state lives in tmpfs, so `just down` discards it; `just down up` resets.
up:
    docker compose up --detach --wait --wait-timeout 120 --remove-orphans --quiet-pull postgres seaweedfs minio toxiproxy
    @# One-shot provisioning runs via `run` so its exit status gates this
    @# recipe; `up --wait` does not wait for or check one-shot containers.
    docker compose run --rm --quiet-pull s3-init
    @echo
    @echo "postgres   postgres://jetstream:jetstream@127.0.0.1:15432/jetstream?sslmode=disable (toxiproxy :15433)"
    @echo "           read-only: postgres://jetstream_reader:jetstream_reader@127.0.0.1:15432/jetstream?sslmode=disable"
    @echo "seaweedfs  http://127.0.0.1:18333 (path-style; toxiproxy :18334)"
    @echo "minio      http://127.0.0.1:19000 (path-style; toxiproxy :19002); console http://127.0.0.1:19001 (admin / admin-dev-secret)"
    @echo "toxiproxy  http://127.0.0.1:8474 (\`just net-profile status\`)"
    @echo "s3         bucket=jetstream AWS_ACCESS_KEY_ID=jetstream AWS_SECRET_ACCESS_KEY=jetstream-dev-secret AWS_REGION=us-east-1"

# Apply a local WAN/fault network profile on the `just up` Toxiproxy sidecar
# (or hold a Postgres lock stall). Run `just net-profile` with no args for help.
[positional-arguments]
net-profile *ARGS:
    bash ./testing/devenv/net-profile.sh "$@"

# Clear all Toxiproxy network faults on the local dev stack.
net-reset:
    bash ./testing/devenv/net-profile.sh reset

# Stop the local dev dependencies and delete their containers, networks, and
# volumes. Fails if anything from the compose project survives.
down:
    #!/usr/bin/env bash
    set -euo pipefail
    # Every data dir is a tmpfs, so there is nothing to shut down gracefully.
    docker compose down --volumes --remove-orphans --timeout 1
    # Must match `name:` in compose.yaml.
    filter="label=com.docker.compose.project=jetstream-dev"
    leftover="$(docker ps -aq --filter "${filter}"; docker volume ls -q --filter "${filter}"; docker network ls -q --filter "${filter}")"
    if [[ -n "${leftover}" ]]; then
        echo "down: resources survived docker compose down:" >&2
        echo "${leftover}" >&2
        exit 1
    fi

# Open psql on the dev database as the application role (`just up` first).
# Arguments pass through, e.g. `just psql -c 'select 1'`.
[positional-arguments]
psql *ARGS:
    docker compose exec postgres psql -U jetstream -d jetstream "$@"

# Run the storage contract and fault suites (design §20 layer 4) against the
# `just up` environment: every package whose tests use pgtest or s3test, with
# SeaweedFS as the object store, then the object-store packages again with
# MinIO. It needs `just up` running and does not start or stop it, so a
# failed run leaves the environment up to inspect. Arguments pass through
# to go test, e.g. `just test-storage -run TestReaderRole`.
test-storage *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    running="$(docker compose ps --status running --services)"
    for svc in postgres seaweedfs minio; do
        if ! grep -qx "${svc}" <<<"${running}"; then
            echo "test-storage: ${svc} is not running; run \`just up\` first" >&2
            exit 1
        fi
    done
    # Discovered, not listed, so a new storage suite cannot be left out.
    storage_pkgs() {
        go list -f '{{{{.ImportPath}} {{{{join .TestImports " "}} {{{{join .XTestImports " "}}' ./... \
            | grep -E "$1" | cut -d' ' -f1
    }
    mapfile -t all < <(storage_pkgs '/internal/(pgstore/pgtest|objstore/s3/s3test)( |$)')
    mapfile -t s3 < <(storage_pkgs '/internal/objstore/s3/s3test( |$)')
    # Dev credentials from compose.yaml, never real secrets.
    export JETSTREAM_TEST_STORAGE_REQUIRED=1
    export JETSTREAM_TEST_PG_URL='postgres://jetstream:jetstream@127.0.0.1:15432/jetstream?sslmode=disable'
    export JETSTREAM_TEST_S3_REGION=us-east-1
    export JETSTREAM_TEST_S3_BUCKET=jetstream
    export JETSTREAM_TEST_S3_ACCESS_KEY_ID=jetstream
    export JETSTREAM_TEST_S3_SECRET_ACCESS_KEY=jetstream-dev-secret
    echo "test-storage: PostgreSQL + SeaweedFS"
    JETSTREAM_TEST_S3_ENDPOINT=http://127.0.0.1:18333 \
        gotestsum --format-hide-empty-pkg --format-icons hivis --hide-summary=skipped -- -count=1 {{ARGS}} "${all[@]}"
    echo "test-storage: PostgreSQL + MinIO"
    JETSTREAM_TEST_S3_ENDPOINT=http://127.0.0.1:19000 \
        gotestsum --format-hide-empty-pkg --format-icons hivis --hide-summary=skipped -- -count=1 {{ARGS}} "${s3[@]}"

# Measure disaggregated storage against the `just up` services (design
# §22), e.g. `just storagebench write` or `just storagebench footers`. S3 is
# SeaweedFS; STORAGEBENCH_S3_ENDPOINT=http://127.0.0.1:19000 selects MinIO,
# which has more room. Objects are left behind (the dev credentials cannot
# list), so `just down && just up` between large runs.
storagebench *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    running="$(docker compose ps --status running --services)"
    for svc in postgres seaweedfs minio; do
        if ! grep -qx "${svc}" <<<"${running}"; then
            echo "storagebench: ${svc} is not running; run \`just up\` first" >&2
            exit 1
        fi
    done
    # Dev credentials from compose.yaml, never real secrets.
    export JETSTREAM_BENCH_PG_URL="${STORAGEBENCH_PG_URL:-postgres://jetstream:jetstream@127.0.0.1:15432/jetstream?sslmode=disable}"
    export JETSTREAM_S3_ENDPOINT="${STORAGEBENCH_S3_ENDPOINT:-http://127.0.0.1:18333}"
    export JETSTREAM_S3_REGION=us-east-1
    export JETSTREAM_S3_BUCKET=jetstream
    export AWS_ACCESS_KEY_ID=jetstream
    export AWS_SECRET_ACCESS_KEY=jetstream-dev-secret
    go run ./cmd/storagebench {{ARGS}}

# Same as `just storagebench`, except fixtures seed over direct local ports
# (:15432 / :18333) and the timed pod-start / scan probes run through the
# Toxiproxy WAN ports (:15433 / :18334). Pair with `just net-profile pop1-*`.
storagebench-wan *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    running="$(docker compose ps --status running --services)"
    for svc in postgres seaweedfs minio toxiproxy; do
        if ! grep -qx "${svc}" <<<"${running}"; then
            echo "storagebench-wan: ${svc} is not running; run \`just up\` first" >&2
            exit 1
        fi
    done
    export JETSTREAM_BENCH_PG_URL="${STORAGEBENCH_PG_URL:-postgres://jetstream:jetstream@127.0.0.1:15432/jetstream?sslmode=disable}"
    export JETSTREAM_BENCH_PROBE_PG_URL="${STORAGEBENCH_PROBE_PG_URL:-postgres://jetstream:jetstream@127.0.0.1:15433/jetstream?sslmode=disable}"
    export JETSTREAM_S3_ENDPOINT="${STORAGEBENCH_S3_ENDPOINT:-http://127.0.0.1:18333}"
    default_probe_s3=""
    case "${JETSTREAM_S3_ENDPOINT%/}" in
    http://127.0.0.1:19000|http://localhost:19000) default_probe_s3="http://127.0.0.1:19002" ;;
    http://127.0.0.1:18333|http://localhost:18333) default_probe_s3="http://127.0.0.1:18334" ;;
    *)
        if [[ -z "${STORAGEBENCH_PROBE_S3_ENDPOINT:-}" ]]; then
            echo "storagebench-wan: set STORAGEBENCH_PROBE_S3_ENDPOINT for custom S3 endpoint ${JETSTREAM_S3_ENDPOINT}" >&2
            exit 1
        fi
        ;;
    esac
    export JETSTREAM_BENCH_PROBE_S3_ENDPOINT="${STORAGEBENCH_PROBE_S3_ENDPOINT:-${default_probe_s3}}"
    export JETSTREAM_S3_REGION=us-east-1
    export JETSTREAM_S3_BUCKET=jetstream
    export AWS_ACCESS_KEY_ID=jetstream
    export AWS_SECRET_ACCESS_KEY=jetstream-dev-secret
    go run ./cmd/storagebench {{ARGS}}

# Run jetstream against the local simulator (default).
# Picks up JETSTREAM_RELAY_URL and JETSTREAM_PLC_URL from .env.
run *ARGS:
    go run ./cmd/jetstream {{ARGS}}

# Run jetstream with the race detector enabled.
run-race *ARGS:
    go run -race ./cmd/jetstream {{ARGS}}

# Run jetstream against real production services. Arguments are the
# subcommand and its flags, e.g. `just run-prod serve`. Storage is local
# (./data-prod) unless JETSTREAM_STORAGE=disaggregated is set, which targets
# the `just up` services; see _run-prod.
run-prod *ARGS: (_run-prod "" ARGS)

# Run jetstream against real production services with the race detector enabled.
run-prod-race *ARGS: (_run-prod "-race" ARGS)

# Shared body of run-prod and run-prod-race. In disaggregated mode, `just up`
# must be running and `JETSTREAM_STORAGE=disaggregated just run-prod storage
# init` must have run once since the last `just down`. Every connection
# setting defaults to the dev services in compose.yaml and can be overridden
# from the environment, e.g. JETSTREAM_S3_ENDPOINT=http://127.0.0.1:19000 for
# MinIO.
[private]
_run-prod GOFLAGS *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    export JETSTREAM_RELAY_URL=https://bsky.network
    export JETSTREAM_PLC_URL=https://plc.directory
    case "${JETSTREAM_STORAGE:-local}" in
    local)
        export JETSTREAM_DATA_DIR=./data-prod
        ;;
    disaggregated)
        # .env sets it, and disaggregated mode refuses any data dir.
        unset JETSTREAM_DATA_DIR
        # Dev credentials from compose.yaml, never real secrets.
        export JETSTREAM_PG_URL="${JETSTREAM_PG_URL:-postgres://jetstream:jetstream@127.0.0.1:15432/jetstream?sslmode=disable}"
        export JETSTREAM_S3_ENDPOINT="${JETSTREAM_S3_ENDPOINT:-http://127.0.0.1:18333}"
        export JETSTREAM_S3_PATH_STYLE="${JETSTREAM_S3_PATH_STYLE:-true}"
        export JETSTREAM_S3_REGION="${JETSTREAM_S3_REGION:-us-east-1}"
        export JETSTREAM_S3_BUCKET="${JETSTREAM_S3_BUCKET:-jetstream}"
        export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-jetstream}"
        export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-jetstream-dev-secret}"
        # Disaggregated mode refuses to start without it (design §17).
        export GOMEMLIMIT="${GOMEMLIMIT:-8GiB}"
        # The `just up` stores live in 4GB tmpfs mounts, far short of a
        # full-network backfill, so cap it unless a backfill limit is
        # already given. The flags check matters because --backfill-repos
        # cannot be combined with a cap.
        if [[ -z "${JETSTREAM_MAX_BACKFILL_REPOS:-}${JETSTREAM_BACKFILL_REPOS:-}" && " {{ARGS}} " != *"backfill-repos"* ]]; then
            export JETSTREAM_MAX_BACKFILL_REPOS=5000
        fi
        ;;
    *)
        echo "run-prod: JETSTREAM_STORAGE must be local or disaggregated, got ${JETSTREAM_STORAGE}" >&2
        exit 1
        ;;
    esac
    exec go run {{GOFLAGS}} ./cmd/jetstream {{ARGS}}

# Run the websocket load-test client against a running jetstream server.
run-client *ARGS:
    go run ./cmd/client {{ARGS}}

run-example PROGRAM *ARGS:
    go run ./examples/{{PROGRAM}} {{ARGS}}

# Run the local simulator (PLC + PDS + relay + firehose).
simulator *ARGS:
    go run ./cmd/simulator {{ARGS}}

# Wipe the simulator's pebble db so the next `just simulator` re-bootstraps.
simulator-reset:
    rm -rf ./data/simulator

# Runs the full, long test suite
test-long *ARGS="./...":
    gotestsum --format-hide-empty-pkg --format-icons hivis --hide-summary=skipped -- -count=1 {{ARGS}}

# Run short tests; omit the expected skipped-test summary.
test *ARGS="./...":
    gotestsum --format-hide-empty-pkg --format-icons hivis --hide-summary=skipped -- -count=1 -short {{ARGS}}

# Exercise GC session semantics and capture the actual PostgreSQL query plans.
test-gc-plans ROWS="20000":
    JETSTREAM_TEST_STORAGE_REQUIRED=1 JETSTREAM_TEST_GC_PLAN_ROWS={{ROWS}} gotestsum --format-hide-empty-pkg --format-icons hivis -- -count=1 -v ./internal/pgstore -run '^TestGC(QueryPlans(MixedMark)?|SessionPlanModes|PlanStatementCapture|ClaimPreservesRowLock)$'

# Check GC scan work across catalog sizes; retain actual PostgreSQL plans.
test-gc-scans ROWS="100000,1000000":
    JETSTREAM_TEST_STORAGE_REQUIRED=1 JETSTREAM_TEST_GC_SCAN_ROWS={{ROWS}} gotestsum --format-hide-empty-pkg --format-icons hivis -- -count=1 -v ./internal/pgstore -run '^TestGC(ScanWork|PlanWork.*)$'

# Benchmark GC SQL and scratch-index variants against captured production SQL.
bench-gc-queries ROWS="100000,1000000":
    JETSTREAM_TEST_STORAGE_REQUIRED=1 JETSTREAM_TEST_GC_VARIANT_ROWS={{ROWS}} gotestsum --format-hide-empty-pkg --format-icons hivis -- -count=1 -v ./internal/pgstore -run '^TestGCQueryVariants$'

# Benchmark compaction publication and captured query variants on real PostgreSQL.
bench-compaction-queries ROWS="100000,1000000":
    JETSTREAM_TEST_STORAGE_REQUIRED=1 JETSTREAM_TEST_COMPACTION_QUERY_ROWS={{ROWS}} gotestsum --format-hide-empty-pkg --format-icons hivis -- -count=1 -v ./internal/pgstore -run '^TestCompactionQueryVariants$'

# Measure a full indexed GC sweep against real hot ingest and lease renewal.
test-gc-contention ROWS="1000000" DURATION="15s" RATE="1000" TAIL_PERCENT="10" CASE="both":
    JETSTREAM_TEST_STORAGE_REQUIRED=1 JETSTREAM_TEST_GC_CONTENTION_ROWS={{ROWS}} JETSTREAM_TEST_GC_CONTENTION_DURATION={{DURATION}} JETSTREAM_TEST_GC_CONTENTION_RATE={{RATE}} JETSTREAM_TEST_GC_CONTENTION_TAIL_PERCENT={{TAIL_PERCENT}} JETSTREAM_TEST_GC_CONTENTION_CASE={{CASE}} gotestsum --format-hide-empty-pkg --format-icons hivis -- -count=1 -v ./internal/pgstore -run '^TestGCCollectorContention$'

# Runs the tests with the race detector enabled
test-race *ARGS="./...":
    just test-long -race {{ARGS}}

# Runs the CI race lane with raw diagnostics preserved for flaky race reports.
test-race-ci *ARGS="./...":
    #!/usr/bin/env bash
    set -euo pipefail

    # Do not use the JETSTREAM_ prefix here. The jetstream binary reserves that
    # namespace for runtime config and intentionally rejects unknown keys.
    artifact_dir="${RACE_ARTIFACT_DIR:-race-artifacts}"
    mkdir -p "${artifact_dir}"

    echo "test-race-ci: writing diagnostics to ${artifact_dir}"
    if ! GOTRACEBACK=all gotestsum \
        --format standard-verbose \
        --jsonfile "${artifact_dir}/gotestsum.jsonl" \
        -- -count=1 -race {{ARGS}} \
        2>&1 | tee "${artifact_dir}/test-output.log"; then
        echo "test-race-ci: failed; diagnostics are in ${artifact_dir}" >&2
        exit 1
    fi

# Runs the heavier simulator oracle mode. Deterministic transient getRepo and
# steady-state subscribeRepos disconnect fault injection is ON by default
# (JETSTREAM_ORACLE_FAULT_MODE=swarm, see internal/oracle/config.go); set
# JETSTREAM_ORACLE_FAULT_MODE=none to opt out.
oracle:
    JETSTREAM_ORACLE_MODE=stress gotestsum --format-hide-empty-pkg --format-icons hivis -- -count=1 ./internal/oracle -run TestOracle_DefaultLifecycle

# Run stress and restart checks across random seeds. CI supplies one fixed
# seed per matrix job. Workload sizing comes from stress mode in
# internal/oracle/config.go; change SEEDS to control local coverage. Swarm
# faults exercise retry and reconnect recovery by default.
oracle-sweep SEEDS="10" RACE="" FIXED_SEED="":
    #!/usr/bin/env bash
    set -euo pipefail

    # Keep traces and test output outside temporary test directories so
    # failures remain diagnosable. CI uploads this directory.
    artifact_root="${ORACLE_ARTIFACT_DIR:-oracle-artifacts}"
    mkdir -p "${artifact_root}"

    # A fixed CI seed repeats the interrupted workload on retry. Local sweeps
    # use fresh seeds by default.
    fixed_seed="{{FIXED_SEED}}"
    if [[ -n "${fixed_seed}" ]]; then
        if [[ "{{SEEDS}}" != "1" ]]; then
            echo "oracle-sweep: FIXED_SEED requires SEEDS=1" >&2
            exit 2
        fi
        if [[ ! "${fixed_seed}" =~ ^[0-9]+$ ]]; then
            echo "oracle-sweep: FIXED_SEED must be an unsigned decimal integer" >&2
            exit 2
        fi
    fi

    # RACE enables the detector and raises the per-seed timeout from 30m to
    # 90m. Restart children re-execute the same binary, so they inherit race
    # instrumentation.
    race_flag=()
    per_seed_timeout="30m"
    if [[ -n "{{RACE}}" ]]; then
        race_flag=(-race)
        per_seed_timeout="90m"
        echo "oracle-sweep: race detector ENABLED (per-seed timeout ${per_seed_timeout})"
    fi

    for i in $(seq 1 "{{SEEDS}}"); do
        # Use a fresh uint64 seed unless CI supplied one. /dev/urandom works
        # on Linux and macOS; print the seed for reproduction.
        if [[ -n "${fixed_seed}" ]]; then
            seed="${fixed_seed}"
        else
            seed="$(od -An -N8 -tu8 /dev/urandom | tr -d ' ')"
        fi
        seed_dir="${artifact_root}/seed-${i}-${seed}"
        mkdir -p "${seed_dir}"
        echo "::group::oracle ${i}/{{SEEDS}} seed=${seed}"
        echo "oracle run ${i}/{{SEEDS}} seed=${seed} artifacts=${seed_dir}"
        # Keep the test timeout below CI’s 45m/110m job limit so goroutine
        # dumps and artifacts survive a hang. Persist the harness trace, raw
        # test2json output, and console output in the per-seed directory.
        if ! GOTRACEBACK=all \
            JETSTREAM_ORACLE_MODE=stress \
            JETSTREAM_ORACLE_SEED="${seed}" \
            JETSTREAM_ORACLE_TRACE_DIR="${seed_dir}" \
            gotestsum --format-hide-empty-pkg --format-icons hivis --jsonfile "${seed_dir}/gotestsum.jsonl" -- -count=1 -timeout "${per_seed_timeout}" "${race_flag[@]}" ./internal/oracle -run TestOracle_DefaultLifecycle -v \
            2>&1 | tee "${seed_dir}/test-output.log"; then
            echo "::endgroup::"
            echo "::error::oracle failed at seed ${seed} (artifacts: ${seed_dir})"
            echo "Repro (NOTE: the seed fixes the INPUTS only — the world,"
            echo "the runtime RNG, and the fault schedule. The oracle runs the"
            echo "real jetstreamd runtime concurrently against real time and"
            echo "real sockets, so goroutine scheduling, fault-vs-retry timing,"
            echo "and socket ordering are NOT seeded. A single run may pass on a"
            echo "faster or less-contended machine; the failure is interleaving-"
            echo "dependent. To surface it, force the schedule rather than"
            echo "trusting a single replay:"
            echo "  JETSTREAM_ORACLE_MODE=stress \\"
            echo "  JETSTREAM_ORACLE_SEED=${seed} \\"
            echo "  GOMAXPROCS=2 go test ./internal/oracle -run TestOracle_DefaultLifecycle \\"
            echo "    -count=200 -failfast -timeout 360m -v"
            echo "(add -race to catch a data race directly; raise -count or lower"
            echo "GOMAXPROCS to bias the scheduler toward the CI interleaving.)"
            exit 1
        fi
        echo "::endgroup::"

        # Run crash/restart coverage for every seed. The durable chains
        # include updates, deletes, syncs, and account tombstones that
        # final-state lifecycle comparison alone cannot check. This tier must
        # run without -short.
        echo "::group::oracle-restart ${i}/{{SEEDS}} seed=${seed}"
        echo "oracle-restart run ${i}/{{SEEDS}} seed=${seed} artifacts=${seed_dir}"
        if ! GOTRACEBACK=all \
            JETSTREAM_ORACLE_SEED="${seed}" \
            JETSTREAM_ORACLE_TRACE_DIR="${seed_dir}" \
            gotestsum --format-hide-empty-pkg --format-icons hivis --jsonfile "${seed_dir}/gotestsum-restart.jsonl" -- -count=1 -timeout "${per_seed_timeout}" "${race_flag[@]}" ./internal/oracle -run 'TestOracle_Restart' -v \
            2>&1 | tee "${seed_dir}/test-output-restart.log"; then
            echo "::endgroup::"
            echo "::error::oracle restart tier failed at seed ${seed} (artifacts: ${seed_dir})"
            echo "Repro (seed fixes the world + chain shape; crash TIMING is real"
            echo "wall-clock scheduling, not seeded — force the schedule):"
            echo "  JETSTREAM_ORACLE_SEED=${seed} \\"
            echo "  GOMAXPROCS=2 go test ./internal/oracle -run 'TestOracle_Restart' \\"
            echo "    -count=50 -failfast -timeout 60m -v"
            exit 1
        fi
        echo "::endgroup::"
    done

# Runs the disaggregated-storage oracle (layer 3, specs/oracle.md): leader
# and reader pods over storagefake + memblob under the seeded scheduler, with
# the full fault mix. SEEDS is a comma-separated list; each seed is its own
# child process, and the parent runs them in parallel.
oracle-disagg SEEDS="1,2,3":
    JETSTREAM_ORACLE_DISAGG_SEEDS="{{SEEDS}}" gotestsum --format-hide-empty-pkg --format-icons hivis -- -count=1 ./internal/oracle -run '^TestDisagg_(Oracle|Determinism)$'

# Runs the disaggregated-storage oracle over COUNT fresh random seeds. The
# seed fixes the fault plan and the traffic; the interleaving is not
# replayable (the D4 fallback), so rerun a failing seed a few times. RACE
# enables the race detector.
oracle-disagg-sweep COUNT="20" RACE="":
    #!/usr/bin/env bash
    set -euo pipefail
    seeds=()
    for _ in $(seq 1 "{{COUNT}}"); do
        seeds+=("$(od -An -N8 -tu8 /dev/urandom | tr -d ' ')")
    done
    list="$(IFS=,; echo "${seeds[*]}")"
    echo "oracle-disagg-sweep: seeds ${list}"
    race_flag=()
    if [[ -n "{{RACE}}" ]]; then
        race_flag=(-race)
    fi
    JETSTREAM_ORACLE_DISAGG_SEEDS="${list}" gotestsum --format-hide-empty-pkg --format-icons hivis -- -count=1 -timeout 30m "${race_flag[@]}" ./internal/oracle -run '^TestDisagg_Oracle$'

# Runs the oracle mutation campaign: applies each curated mutant patch in
# testing/mutation/mutants one at a time and verifies the oracle kills it.
# Pass a mutant id to run one (e.g. `just mutation-campaign m019`), or
# `m002 --seeds 5` for a stress-mode seed sweep of a survivor. Scorecard
# lives in testing/mutation/RESULTS.md.
mutation-campaign *ARGS="":
    testing/mutation/run.sh {{ARGS}}

# Run the mutation campaign and compare with the committed baseline. Fail on
# lost detection, stale or broken patches, or catalog drift. Improvements are
# reported for baseline refresh. CI uploads MUTATION_RESULT_JSON.
mutation-gate:
    #!/usr/bin/env bash
    set -euo pipefail
    result_json="${MUTATION_RESULT_JSON:-mutation-result.json}"
    mkdir -p "$(dirname "${result_json}")"
    testing/mutation/run.sh --json "${result_json}"
    echo "::group::mutation gate vs baseline"
    go run ./testing/mutation/gate -baseline testing/mutation/baseline.json -result "${result_json}"
    echo "::endgroup::"

# Regenerate the mutation baseline after reviewing improvements or catalog
# changes. Requires a clean tree; review and commit the result.
mutation-baseline:
    testing/mutation/run.sh --json testing/mutation/baseline.json
    @echo "baseline written to testing/mutation/baseline.json — review the diff and commit"

# Runs performance benchmarks.
bench *ARGS="./...":
    go test -bench=. -benchmem -count=1 -run='^$' {{ARGS}}

# Runs synthetic delete-compaction benchmarks.
bench-compaction *ARGS="":
    go test -bench='Compaction' -benchmem -count=1 -run='^$' ./internal/ingest/orchestrator {{ARGS}}

# Runs fuzz tests for the given duration (default 10s per target)
fuzz DURATION="10s" *ARGS="./...":
    #!/usr/bin/env bash
    set -euo pipefail
    pkgs="{{ARGS}}"
    for pkg in $(go list $pkgs); do
        targets=$(go test "$pkg" -list '^Fuzz' -run '^$' -count=1 2>/dev/null | grep '^Fuzz' || true)
        for t in $targets; do
            echo "=== FUZZ $t ($pkg) ==="
            go test "$pkg" -run='^$' -fuzz="^${t}$" -fuzztime={{DURATION}}
        done
    done

# Runs exactly one fuzz target. Scheduled CI uses this entry point for matrix
# shards so one runner loss cannot discard the other targets' completed work.
fuzz-target DURATION PACKAGE TARGET:
    #!/usr/bin/env bash
    set -euo pipefail
    pkg="{{PACKAGE}}"
    target="{{TARGET}}"
    if [[ ! "${target}" =~ ^Fuzz[[:alnum:]_]+$ ]]; then
        echo "fuzz-target: invalid target ${target}" >&2
        exit 2
    fi
    listed="$(go test "${pkg}" -list "^${target}$" -run '^$' -count=1)"
    if ! grep -Fxq -- "${target}" <<< "${listed}"; then
        echo "fuzz-target: ${target} does not exist in ${pkg}" >&2
        exit 2
    fi
    echo "=== FUZZ ${target} (${pkg}) ==="
    go test "${pkg}" -run='^$' -fuzz="^${target}$" -fuzztime={{DURATION}}

# Generate XRPC types from lexicons/. Resolve com.atproto references through a
# scratch package; atmos supplies the actual types.
lexgen:
    go run github.com/jcalabro/atmos/cmd/lexgen -lexdir lexicons -config lexgen.json
    rm -rf .lexgen-scratch

# Retrain the v2 subscribe zstd dictionary from live firehose traffic on a
# running jetstream instance's /xrpc/network.bsky.jetstream.subscribeEvents endpoint
# (a few minutes of capture; needs the zstd CLI)
train-subscribe-dict host="localhost:8080":
    go run ./testing/dicttrain --host {{host}}
