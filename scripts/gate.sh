#!/usr/bin/env bash
# The verification gate: one reproducible entry point for the whole
# verification surface, run by CI and by a developer with the same command.
#
# What it runs (see docs/verification-gate.md):
#
#   1. cargo fmt --all --check
#   2. cargo check --workspace --all-targets
#   3. cargo clippy --workspace --all-targets -- -D warnings
#   4. scripts/watchdog.sh --self-test   (the per-test watchdog itself)
#   5. cargo test --workspace --all-targets      (watchdog-bounded)
#   6. cargo test --workspace --doc              (watchdog-bounded)
#   7. scripts/build-all.sh            (every wasm prerequisite, including the
#                                       nightly atomics fixtures and the
#                                       pooled system guests)
#   8. the atomics module's shared-memory declaration
#   9. scripts/check-wasm-patches.sh
#  10. scripts/check-engine-boundary.sh (no wasm parser or platform wait-word
#                                       syscall reintroduced downstream)
#  11. scripts/check-traceability.sh   (spec scenario -> test/waiver, including
#                                       every unparked change's delta)
#  12. scripts/check-openspec.sh       (strict deltas, no stale paths)
#  13. scripts/publish.sh --self-test + scripts/smoke-artifact.sh (release tooling)
#  14. stage-2 wait-word conformance    (Linux only; the module is cfg'd away
#                                       elsewhere; watchdog-bounded)
#  15. scripts/flake-check.sh          (the full ignored pack, retried:
#                                       every `#[ignore]`d spine plus the
#                                       failure-injection binaries
#                                       `failure_*`; the soak and crash lanes
#                                       are excluded here and run under --soak;
#                                       each run is watchdog-bounded)
#  16. the known-unknowns register, printed alongside the result
#
# Every step runs even when an earlier one fails, and the exit status is
# non-zero if any step failed, so one run reports every regression it can. Every
# test step is wrapped in scripts/watchdog.sh: a hung test is stopped and named,
# and the lane still reaches the remaining steps and the result summary. The
# soak and crash-consistency lanes are too slow for every push: they run under
# `--soak` (the scheduled CI lane) and are skipped here otherwise.
#
# Usage:
#   scripts/gate.sh                 # the full gate
#   scripts/gate.sh --quick         # everything except the ignored pack
#   scripts/gate.sh --soak          # full gate plus the soak/crash lanes
#   scripts/gate.sh --soak-only     # just the soak/crash lanes (nightly job)
#   scripts/gate.sh --repeat 3      # run the ignored pack 3 times, flag flakes
#   scripts/gate.sh --native        # do not re-exec into the Linux container
#   scripts/gate.sh --list          # list the steps and what they run
#
# On a non-Linux host the gate re-execs itself inside the Linux container CI
# uses (the modules and std behaviour the gate exercises are Linux-only), so a
# developer and CI run the same commands. `--native` opts out for a quick local
# subset; the result then does not assert the Linux-only components.
#
# Environment:
#   GATE_REPEAT      ignored-pack runs for flake detection (default 1)
#   RUST_IMAGE       container image tag (default: rust:1.99.1)
#   GATE_IN_CONTAINER set by the re-exec; do not set by hand
#   GATE_NATIVE      1 is the same as --native
#   CARGO_TARGET_DIR forwarded into the container run
#   GATE_WATCHDOG_*  per-step watchdog budgets in seconds (tests, doc tests,
#                    stage-2, soak, ignored pack); a hung test is stopped and
#                    reported by name without losing later steps. The ignored
#                    pack's budget defaults to a repeat-count-scaled bound;
#                    export GATE_WATCHDOG_PACK to pin it instead

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$ROOT"

QUICK=0
SOAK=0
SOAK_ONLY=0
LIST=0
NATIVE=0
REPEAT="${GATE_REPEAT:-1}"
[ "${GATE_NATIVE:-0}" = "1" ] && NATIVE=1

# Per-invocation watchdog budgets (seconds). Every test step is bounded so a
# hung test fails its step by name while the remaining steps and the result
# summary still run. The budgets are generous lane-level backstops: they sit
# above the slowest observed pass and below the CI job kill. The ignored pack's
# budget is computed after the repeat count is known (below the argument
# parsing), because it scales with it.
GATE_WATCHDOG_TESTS="${GATE_WATCHDOG_TESTS:-3600}"
GATE_WATCHDOG_DOC_TESTS="${GATE_WATCHDOG_DOC_TESTS:-1800}"
GATE_WATCHDOG_STAGE2="${GATE_WATCHDOG_STAGE2:-2400}"
GATE_WATCHDOG_SOAK="${GATE_WATCHDOG_SOAK:-7200}"

# The original arguments are forwarded verbatim into the container re-exec
# below; the parsing loop consumes its own copies.
ORIGINAL_ARGS=("$@")

while [ $# -gt 0 ]; do
  case "$1" in
    --quick) QUICK=1 ;;
    --soak) SOAK=1 ;;
    --soak-only) SOAK_ONLY=1 ;;
    --repeat)
      shift
      [ $# -gt 0 ] || {
        echo "gate.sh: --repeat needs a run count" >&2
        exit 2
      }
      REPEAT="$1"
      ;;
    --native) NATIVE=1 ;;
    --list) LIST=1 ;;
    -h | --help)
      sed -n '2,62p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "gate.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
  shift
done

# The repeat count is load-bearing here, so it must be validated before the
# arithmetic below runs.
if ! printf '%s' "$REPEAT" | grep -Eq '^[1-9][0-9]*$'; then
  echo "gate.sh: --repeat must be a positive integer, got '$REPEAT'" >&2
  exit 2
fi

# ---------------------------------------------------------------------------
# The ignored-pack outer watchdog budget.
# ---------------------------------------------------------------------------
# Each inner pack run is bounded by flake-check.sh's own FLAKE_PACK_WATCHDOG
# (3600s by default), and the whole flake-check invocation — every run, plus
# the default run's failed-test retries and the flake summary — is bounded by
# this outer budget. A fixed outer budget is exceeded once the pack runs are
# repeated (--repeat / GATE_REPEAT), which would kill flake-check before its
# result summary: the property the watchdog requirement exists to protect. The
# outer budget therefore scales with the repeat count: one inner-run budget
# per run, one extra run's worth to cover the default run's retries, plus a
# summary margin. An explicitly exported GATE_WATCHDOG_PACK still wins.
FLAKE_PACK_RUN_BUDGET="${FLAKE_PACK_WATCHDOG:-3600}"
PACK_SUMMARY_MARGIN="${PACK_SUMMARY_MARGIN:-600}"
if [ -z "${GATE_WATCHDOG_PACK:-}" ]; then
  GATE_WATCHDOG_PACK=$(( FLAKE_PACK_RUN_BUDGET * (REPEAT + 1) + PACK_SUMMARY_MARGIN ))
fi

# ---------------------------------------------------------------------------
# The Linux re-exec. The gate asserts Linux behaviour (futex wait words, std
# lock destruction differences), so a non-Linux host runs the same command in
# the same container `scripts/test.sh`/`scripts/clippy.sh` use.
# ---------------------------------------------------------------------------
if [ "$NATIVE" = "0" ] && [ "$LIST" = "0" ] && [ -z "${GATE_IN_CONTAINER:-}" ] && [ "$(uname -s)" != "Linux" ]; then
  if ! docker info >/dev/null 2>&1; then
    if [ "$(uname -s)" = "Darwin" ]; then
      echo "gate.sh: starting Docker Desktop..."
      open -a Docker
      for _ in $(seq 1 60); do
        docker info >/dev/null 2>&1 && break
        sleep 2
      done
    fi
    if ! docker info >/dev/null 2>&1; then
      echo "gate.sh: Docker is required to run the Linux gate on $(uname -s)." >&2
      echo "gate.sh: start Docker, or run with --native for the host subset." >&2
      exit 1
    fi
  fi

  GRANDPARENT="$(cd "$ROOT/../.." && pwd -P)"
  PARENT_NAME="$(basename "$(cd "$ROOT/.." && pwd -P)")"
  REPO_NAME="$(basename "$ROOT")"
  CONTAINER_WS="/work/$PARENT_NAME/$REPO_NAME"
  # Stable is pinned (`1.99.1`, matching `.github/workflows/ci.yml`); the
  # nightly that builds the atomics guests is deliberately NOT: CI installs
  # `nightly`, and this container tracks the same channel, so every gate run
  # compiles the platform's guests with the newest compiler and a compiler
  # regression surfaces here instead of behind a pin. The channel is refreshed
  # on every run (`rustup update`), since the mounted rustup volume would
  # otherwise keep the first nightly it ever installed. Set
  # SELIUM_NIGHTLY_TOOLCHAIN to a dated toolchain only to reproduce a
  # failure. Installable user-space tools (wasm-tools, openspec) are not
  # pinned either: the gate asserts their capability, so a current release is
  # the supported one.
  RUST_TOOLCHAIN="${SELIUM_RUST_TOOLCHAIN:-1.99.1}"
  NIGHTLY_TOOLCHAIN="${SELIUM_NIGHTLY_TOOLCHAIN:-nightly}"
  # The base image must be >= the pinned stable toolchain for rustup to
  # resolve it; the mounted rustup volume keeps the toolchains installed
  # across runs.
  RUST_IMAGE="${RUST_IMAGE:-rust:${RUST_TOOLCHAIN}}"

  TTY_ARGS=()
  [ -t 1 ] && TTY_ARGS=(-t)

  # Docker's VM disk is shared by every volume. The debug profile's full
  # debuginfo roughly triples the artifact tree and has filled that disk;
  # trimming it keeps behaviour identical (same code, same tests) and is only
  # set for the container run, not for CI.
  echo "gate.sh: re-exec into Linux container ($RUST_IMAGE) at $CONTAINER_WS"
  exec docker run --rm \
    ${TTY_ARGS[@]+"${TTY_ARGS[@]}"} \
    -v "$GRANDPARENT":/work \
    -v selium-clippy-rustup:/usr/local/rustup \
    -v selium-clippy-cargo:/usr/local/cargo \
    -v selium-gate-target:/target \
    -e WS="$CONTAINER_WS" \
    -e GATE_IN_CONTAINER=1 \
    -e SELIUM_NIGHTLY_TOOLCHAIN="$NIGHTLY_TOOLCHAIN" \
    -e RUST_TOOLCHAIN="$RUST_TOOLCHAIN" \
    -e CARGO_INCREMENTAL=0 \
    -e CARGO_TARGET_DIR=/target \
    -e CARGO_PROFILE_DEV_DEBUG=0 \
    -e CARGO_TERM_COLOR=always \
    "$RUST_IMAGE" \
    bash -c '
      set -euo pipefail
      apt-get update -qq
      apt-get install -y -qq clang cmake >/dev/null
      cd "$WS"
      rustup toolchain install "$RUST_TOOLCHAIN" \
        --component clippy,rustfmt --target wasm32-unknown-unknown >/dev/null
      rustup toolchain install "$SELIUM_NIGHTLY_TOOLCHAIN" \
        --component rust-src --target wasm32-unknown-unknown >/dev/null
      rustup update "$SELIUM_NIGHTLY_TOOLCHAIN" >/dev/null
      if ! command -v wasm-tools >/dev/null 2>&1; then
        cargo install wasm-tools --locked --force \
          --no-default-features --features print
      fi
      if ! command -v openspec >/dev/null 2>&1; then
        apt-get install -y -qq nodejs npm >/dev/null
        npm install -g "@fission-ai/openspec" >/dev/null
      fi
      exec scripts/gate.sh "$@"
    ' bash ${ORIGINAL_ARGS[@]+"${ORIGINAL_ARGS[@]}"}
fi

export CARGO_TERM_COLOR="${CARGO_TERM_COLOR:-always}"

# ---------------------------------------------------------------------------
# Steps. Each is a function so `--list` and the failure report stay in sync.
# ---------------------------------------------------------------------------
step_fmt() { cargo fmt --all --check; }
step_check() { cargo check --workspace --all-targets; }
step_clippy() { cargo clippy --workspace --all-targets -- -D warnings; }
step_watchdog() { scripts/watchdog.sh --self-test; }
step_tests() {
  scripts/watchdog.sh "$GATE_WATCHDOG_TESTS" "workspace tests" -- \
    cargo test --workspace --all-targets
}
step_doc_tests() {
  scripts/watchdog.sh "$GATE_WATCHDOG_DOC_TESTS" "doc tests" -- \
    cargo test --workspace --doc
}
step_wasm_prereqs() { scripts/build-all.sh; }
step_shared_memory() {
  # The tool's identity is not asserted: any release that can print a module
  # satisfies this check, and the printed structure (memory 0 declared shared
  # with a maximum) is the contract.
  command -v wasm-tools >/dev/null 2>&1 || {
    echo "wasm-tools is not installed or not on PATH" >&2
    return 1
  }
  # The atomics net-demo the fast-path test loads must declare memory 0 shared
  # with a maximum, or the wasmtiny validator rejects its atomic instructions
  # and the fast path can never activate. This is the assertion the former
  # `shared-page-fastpath-guest` job made; it is kept in the aggregate gate.
  local target_root="${CARGO_TARGET_DIR:-$ROOT/target}"
  local artifact="$target_root/wasm32-unknown-unknown/debug/selium_net_demo_atomics.wasm"
  [ -f "$artifact" ] || {
    echo "missing atomics artifact: $artifact" >&2
    return 1
  }
  wasm-tools print "$artifact" | grep -E '\(memory .*shared'
}
step_wasm_patches() { scripts/check-wasm-patches.sh; }
step_engine_boundary() { scripts/check-engine-boundary.sh; }
step_traceability() {
  # The classifier self-test fails when an attached annotation stops counting
  # or a detached one starts counting; run it before the real report so a
  # weakened checker cannot pass silently.
  scripts/check-traceability.sh --self-test
  scripts/check-traceability.sh
}
step_openspec() {
  # A runnable validator, whatever its release: no version identity is asserted.
  command -v openspec >/dev/null 2>&1 || {
    echo "openspec is not installed or not on PATH" >&2
    return 1
  }
  openspec --version >/dev/null 2>&1 || {
    echo "openspec is not runnable" >&2
    return 1
  }
  # Strict validation for every active change plus the stale-path check, so a
  # malformed delta or a proposal pointing at deleted code cannot land.
  scripts/check-openspec.sh
}
step_stage2() {
  scripts/watchdog.sh "$GATE_WATCHDOG_STAGE2" "stage-2 wait-word conformance" -- \
    bash -c '
      cargo test -p selium-kernel --features stage2-wait-words --test wait_notify &&
        cargo test -p selium-kernel -p selium-runtime --features selium-runtime/stage2-wait-words
    '
}
step_ignored_pack() {
  scripts/watchdog.sh "$GATE_WATCHDOG_PACK" "ignored pack" -- \
    scripts/flake-check.sh --runs "$REPEAT"
}
step_soak() {
  scripts/watchdog.sh "$GATE_WATCHDOG_SOAK" "soak lanes" -- \
    bash -c '
      cargo test -p selium-runtime --test soak -- --ignored &&
        cargo test -p selium-runtime --test crash_consistency -- --ignored
    '
}

step_release_tools() {
  # Publication is dependency-ordered and stop-on-failure; the packaged
  # artifact must start and bootstrap a real guest. Both are cheap here and
  # would otherwise first run on a release tag.
  scripts/publish.sh --self-test
  scripts/smoke-artifact.sh --self-test
  scripts/check-release-workflow.sh
  cargo build -q -p selium-runtime
  scripts/smoke-artifact.sh \
    "${CARGO_TARGET_DIR:-target}/debug/selium-runtime" \
    "${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/debug/selium_spine_demo.wasm"
}

STEP_NAMES=()
STEP_FUNCS=()

add_step() {
  STEP_NAMES+=("$1")
  STEP_FUNCS+=("$2")
}

if [ "$SOAK_ONLY" = "1" ]; then
  add_step "soak and crash-consistency lanes" step_soak
else
  add_step "formatting" step_fmt
  add_step "cargo check" step_check
  add_step "clippy" step_clippy
  add_step "watchdog self-test" step_watchdog
  add_step "workspace tests" step_tests
  add_step "doc tests" step_doc_tests
  add_step "wasm prerequisites" step_wasm_prereqs
  add_step "atomics shared-memory declaration" step_shared_memory
  add_step "wasm patch guard" step_wasm_patches
  add_step "engine boundary" step_engine_boundary
  add_step "spec traceability" step_traceability
  add_step "openspec strict validation" step_openspec
  add_step "release tooling and artifact smoke" step_release_tools
  add_step "stage-2 wait-word conformance" step_stage2
  if [ "$QUICK" = "0" ]; then
    add_step "ignored pack (flake-checked)" step_ignored_pack
  fi
  if [ "$SOAK" = "1" ]; then
    add_step "soak and crash-consistency lanes" step_soak
  fi
fi

if [ "$LIST" = "1" ]; then
  for index in "${!STEP_NAMES[@]}"; do
    printf '%2d. %s\n' "$((index + 1))" "${STEP_NAMES[$index]}"
  done
  exit 0
fi

# ---------------------------------------------------------------------------
# Run every step, collecting failures. `set -e` is deliberately off here.
# ---------------------------------------------------------------------------
# Linux-only steps are skipped (and said to be skipped) on a native non-Linux
# run, because their modules do not exist there. This is the only place the
# gate narrows itself, and only with --native.
FAILED=()
SKIPPED=()
STARTED="$(date +%s)"

for index in "${!STEP_NAMES[@]}"; do
  name="${STEP_NAMES[$index]}"
  func="${STEP_FUNCS[$index]}"

  if [ "$name" = "stage-2 wait-word conformance" ] && [ "$(uname -s)" != "Linux" ]; then
    echo
    echo "==> $name: SKIPPED (Linux-only, native run on $(uname -s))"
    SKIPPED+=("$name")
    continue
  fi

  echo
  echo "==> $name"
  step_started="$(date +%s)"
  if "$func"; then
    echo "<== PASS: $name ($(( $(date +%s) - step_started ))s)"
  else
    echo "<== FAIL: $name ($(( $(date +%s) - step_started ))s)"
    FAILED+=("$name")
  fi
done

# ---------------------------------------------------------------------------
# The known-unknowns register is printed with the result: green means "green,
# with these caveats" (design D7).
# ---------------------------------------------------------------------------
echo
echo "=============================================================================="
if [ "${#FAILED[@]}" -eq 0 ]; then
  echo "gate: PASS ($(( $(date +%s) - STARTED ))s)"
else
  echo "gate: FAIL: ${#FAILED[@]} step(s) failed:"
  for name in "${FAILED[@]}"; do
    echo "  - $name"
  done
fi
if [ "${#SKIPPED[@]}" -gt 0 ]; then
  echo "gate: skipped: ${SKIPPED[*]}"
fi
echo "gate: open known-unknowns (what a green gate does not assert):"
if [ -f docs/known-unknowns.md ]; then
  sed -n 's/^## //p' docs/known-unknowns.md | sed 's/^/  - /'
else
  echo "  (docs/known-unknowns.md is missing; a green gate is unqualified)"
fi
echo "=============================================================================="

[ "${#FAILED[@]}" -eq 0 ]
