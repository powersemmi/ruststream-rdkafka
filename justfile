set shell := ["bash", "-eu", "-o", "pipefail", "-c"]
set dotenv-load := false

export PATH := env("HOME") + "/.cargo/bin:" + env("HOME") + "/.local/bin:" + env("PATH")

# The scenarios `just bench-code` counts, one benchmark file each.
code_benches := "--bench consume --bench reply --bench batch"

# The parts `test-brokers` can run one at a time, which CI does side by side, each on a stand of
# its own. A filter names a module of the live suite; `rest` runs whatever no other part names.
live_parts := "transactions recovery rest"
live_transactions := "live_eos_batch:: live_eos_commit:: live_eos_killed:: live_eos_outage:: live_eos_replies:: live_eos_shared::"
live_recovery := "conformance_rdkafka:: integration_rdkafka:: live_replacement:: live_retry_polling:: transaction_commit::"

default: check

check:
    cargo fmt --all -- --check
    # The benchmark package is left out of the all-features legs on purpose: it is built with the
    # feature set a service ships, and the framework's harness feature is a compile error in it.
    # Its own leg follows each of them.
    cargo clippy --workspace --exclude ruststream-rdkafka-bench --all-targets --all-features -- -D warnings
    cargo clippy -p ruststream-rdkafka-bench --all-targets -- -D warnings
    cargo check --workspace --exclude ruststream-rdkafka-bench --all-targets --all-features
    cargo check -p ruststream-rdkafka-bench --all-targets
    cargo check --workspace --no-default-features
    # CI's stable leg denies rustdoc warnings, and broken intra-doc links are invisible to
    # every step above; running it here is what keeps a local pass from turning CI red.
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features

test:
    # The examples' tests are modules of one test binary, so `--tests` builds none per example;
    # `check` compiles every example on its own. `--tests` leaves the doc examples out, so they
    # run on their own line. `RUN_UI_TESTS` runs the `Schema` derive's compile cases, whose
    # pinned compiler messages are written on stable.
    RUN_UI_TESTS=1 cargo test --workspace --all-features --tests
    cargo test --workspace --all-features --doc

brokers-up:
    docker compose -f docker-compose.test.yml up -d --wait

brokers-down:
    docker compose -f docker-compose.test.yml down -v

# Every test of the workspace against the stand, or with a `part` of `live_parts` those of that part.
test-brokers part="all": brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    filters=$(just --quiet _live-filters {{ part }})
    # This recipe starts the stand, so a gated test that skips itself here is a fault, not a
    # developer without a cluster.
    export KAFKA_TEST_URL=127.0.0.1:9092
    export SCHEMA_REGISTRY_TEST_URL=http://127.0.0.1:8081
    export RUSTSTREAM_REQUIRE_LIVE=1
    cargo test --workspace --all-features --tests -- --test-threads=1 $filters
    # All features include `testing`, which adds the in-process transport to the types a delivery
    # and a publish go through. A service ships without it, so the integration suite runs on that
    # build too.
    case "{{ part }}" in
        all | recovery)
            cargo test -p ruststream-rdkafka --test suite integration_rdkafka:: -- --test-threads=1
            ;;
    esac

# The libtest arguments of one part of `test-brokers`.
_live-filters part:
    #!/usr/bin/env bash
    set -euo pipefail
    case "{{ part }}" in
        all) ;;
        transactions) echo "{{ live_transactions }}" ;;
        recovery) echo "{{ live_recovery }}" ;;
        rest) printf -- '--skip %s ' {{ live_transactions }} {{ live_recovery }} ;;
        *)
            echo "unknown part '{{ part }}': all, {{ live_parts }}" >&2
            exit 1
            ;;
    esac

# Fails when a test of the workspace falls in no part of `test-brokers` or in two, or when CI does
# not run every part. It builds the tests and lists them; it needs no stand.
test-brokers-parts:
    #!/usr/bin/env bash
    set -euo pipefail
    grep -qF 'part: [{{ replace(live_parts, " ", ", ") }}]' .github/workflows/ci.yml || {
        echo "the matrix of ci.yml does not name the parts {{ live_parts }}" >&2
        exit 1
    }
    listed() { cargo test --workspace --all-features --tests -- --list "$@" | grep ': test$'; }
    all=$(listed | sort)
    split=$(for part in {{ live_parts }}; do listed $(just --quiet _live-filters "$part"); done | sort)
    diff <(echo "$all") <(echo "$split") || {
        echo "tests in no part (<) or in two (>)" >&2
        exit 1
    }
    echo "$(echo "$all" | wc -l) tests, each in one part of {{ live_parts }}"

# What this crate costs over the rdkafka client it wraps, and what the runtime costs on top: two
# scenarios, each run three times over - the client driven directly, this crate's own consumer,
# and the whole service - against the stand the tests use. On demand only: it takes about fifteen
# minutes and it wants the machine to itself. It feeds the site's benchmarks pages.
bench *ARGS: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    mkdir -p target
    # RUSTFLAGS is cleared so the numbers are not tied to this machine's CPU: a binary built with
    # `-C target-cpu=native` cannot be reproduced anywhere else.
    RUSTFLAGS="" KAFKA_TEST_URL=127.0.0.1:9092 \
    RUSTSTREAM_BENCH_OUT="$PWD/target/bench-paired.json" \
        cargo bench -p ruststream-rdkafka-bench --bench paired {{ ARGS }}
    python3 scripts/bench_results.py target/bench-paired.json docs/benchmarks/results.json

# What a message costs in this crate's code and the framework above it, counted under valgrind:
# instructions through callgrind and allocations through DHAT, each scenario a service on
# `KafkaBroker` against the stand the tests use. What librdkafka does on its own threads is not
# counted. It takes a minute or two. It feeds the code table of the site's benchmarks pages.
# RUSTFLAGS is cleared because valgrind aborts on the instructions a recent CPU advertises. Needs
# valgrind.
#
# The benchmarks hand the measurement to gungraun's runner, which has to be the release of the
# library the lock file pins. The recipe installs that release into `target/gungraun-runner` on
# the first run and after the library moves, and puts it first on PATH, where the benchmarks look
# the runner up. A `GUNGRAUN_RUNNER` in the environment would win over PATH when the benchmarks
# build, so the recipe clears it.
#
# A leading number is the deliveries per measured run: the default of 1000 is what the published
# document is measured at, a larger count buys a steadier number for a longer run
# (`just bench-code 5000`). The benches read it at build time, so a new count rebuilds them. The
# other arguments reach the benchmark runner: `just bench-code --save-baseline=main` records a
# baseline, `just bench-code --baseline=main` measures against it. Totals over another count are
# not comparable, so each count keeps its runs and baselines in a directory of its own,
# `target/gungraun/<count>`.
#
# A run against a baseline, named with `--baseline` or in `GUNGRAUN_BASELINE`, fails on five
# percent more instructions than the baseline in a scenario; benches/common says why five and not
# the core's two. The limit is relative, so it applies only there: a plain run would be held to
# the previous run, and the counts move with timing because the broker is real. The allocation
# limits are absolute, and every run is held to them.
#
# A benchmark that breaches a limit fails the run, and the run still goes to the end: the table
# prints, every breach under it with the value it was compared against beside the new one, and
# the recipe fails after that. A build error stops it before anything runs.
[positional-arguments]
bench-code *ARGS: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    mkdir -p target
    messages=1000
    if [[ "${1:-}" =~ ^[0-9]+$ ]]; then
        messages="$1"
        shift
    fi
    version="$(cargo pkgid gungraun)"
    version="${version##*@}"
    runner="$PWD/target/gungraun-runner"
    installed="$("$runner/bin/gungraun-runner" --version 2> /dev/null || true)"
    if [ "$installed" != "gungraun-runner $version" ]; then
        cargo install --locked --root "$runner" gungraun-runner --version "=$version"
    fi
    unset GUNGRAUN_RUNNER
    export PATH="$runner/bin:$PATH" RUSTFLAGS="" KAFKA_TEST_URL=127.0.0.1:9092 \
        RUSTSTREAM_BENCH_MESSAGES="$messages" GUNGRAUN_HOME="$PWD/target/gungraun/$messages"
    # A baseline named on the command line or in the environment brings the instruction limit.
    baseline="${GUNGRAUN_BASELINE:-}"
    for arg in "$@"; do
        case "$arg" in --baseline | --baseline=*) baseline="$arg" ;; esac
    done
    limits=()
    if [ -n "$baseline" ]; then
        limits=(--callgrind-limits='ir=5.0%')
    fi
    cargo bench -p ruststream-rdkafka-bench {{ code_benches }} --no-run
    status=0
    cargo bench -p ruststream-rdkafka-bench {{ code_benches }} --no-fail-fast \
        -- --output-format=json "${limits[@]}" "$@" > target/bench-code.json || status=$?
    python3 scripts/bench_results.py --code --messages "$messages" target/bench-code.json \
        docs/benchmarks/results.json
    exit "$status"

fmt:
    cargo fmt --all

build:
    cargo build --workspace --release

security: deny zizmor

# Dependency-graph checks (advisories, licenses, duplicates, sources).
# Needs cargo-deny: cargo install cargo-deny --locked
deny:
    cargo deny check

zizmor:
    uvx zizmor .github/workflows

typo:
    uvx codespell

clean:
    cargo clean
    rm -rf dist wheels

ci: check test typo security
