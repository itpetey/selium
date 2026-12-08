#!/usr/bin/env bash
# Per-invocation test watchdog.
#
# Without a wrapper a hung test costs the whole lane: the only other bound is
# the CI job kill, which loses every later step and the result summary. This wrapper
# bounds one command invocation (`cargo test ...`) with a generous budget, and
# when the budget expires it stops the command and reports the hang by name so
# the remaining lane steps still run.
#
# The name comes from the command's own libtest output: the last `test <name>
# ...` line that never reached a result, or failing that the last
# `Running tests/<stem>.rs` binary line. Cargo's own "Running" lines are
# preserved, so a failure is triaged from the same output as an ordinary run.
#
# Usage:
#   scripts/watchdog.sh <seconds> <label> -- <command> [args...]
#   scripts/watchdog.sh --self-test
#
# Environment:
#   WATCHDOG_FORCE_FALLBACK=1  skip the GNU `timeout` path and use the
#                              built-in fallback (used by the self-test to
#                              cover hosts without coreutils)
#
# Exit status is the command's status; a watchdog hit exits 124 (TERM) or 137
# (KILL after the grace period), matching GNU `timeout`. The fallback path
# normalises its own TERM/KILL wait statuses to the same 124/137 contract.
#
# Written for bash 3.2 (macOS `/bin/bash`).

set -uo pipefail

if [ "${1:-}" = "--self-test" ]; then
  SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)/$(basename "${BASH_SOURCE[0]}")"
  TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/selium-watchdog-self-XXXXXX")"
  trap 'rm -rf "$TMP_DIR"' EXIT
  STATUS=0

  # A command that finishes in budget passes untouched.
  if ! "$SELF" 30 self-test-ok -- true >"$TMP_DIR/ok.log" 2>&1; then
    echo "watchdog self-test FAIL: a quick command did not pass" >&2
    STATUS=1
  fi

  # A genuinely failing command keeps its failure status and is not a hang.
  "$SELF" 30 self-test-fail -- false >"$TMP_DIR/fail.log" 2>&1
  fail_status=$?
  if [ "$fail_status" -eq 0 ] || [ "$fail_status" -eq 124 ] || [ "$fail_status" -eq 137 ]; then
    echo "watchdog self-test FAIL: a failing command returned $fail_status (expected an ordinary failure)" >&2
    STATUS=1
  fi

  # A hung command is stopped, named, and reported within the budget.
  started="$(date +%s)"
  "$SELF" 2 self-test-hang -- bash -c 'echo "test hangs_forever ..."; sleep 30' \
    >"$TMP_DIR/hang.log" 2>&1
  hang_status=$?
  elapsed=$(( $(date +%s) - started ))
  if [ "$hang_status" -ne 124 ] && [ "$hang_status" -ne 137 ]; then
    echo "watchdog self-test FAIL: a hung command returned $hang_status (expected 124/137)" >&2
    STATUS=1
  fi
  if ! grep -q 'HANG: .*self-test-hang' "$TMP_DIR/hang.log"; then
    echo "watchdog self-test FAIL: the hang was not reported by label" >&2
    STATUS=1
  fi
  if ! grep -q 'hangs_forever' "$TMP_DIR/hang.log"; then
    echo "watchdog self-test FAIL: the hung test was not named" >&2
    STATUS=1
  fi
  if [ "$elapsed" -gt 20 ]; then
    echo "watchdog self-test FAIL: the hang was not stopped promptly (${elapsed}s)" >&2
    STATUS=1
  fi

  # The fallback branch (no GNU `timeout` on the host) must also stop, name,
  # and report a hung command with the documented statuses. Forcing it here
  # covers hosts that do have `timeout` installed.
  started="$(date +%s)"
  WATCHDOG_FORCE_FALLBACK=1 "$SELF" 2 self-test-hang-fallback -- \
    bash -c 'echo "test hangs_forever ..."; sleep 30' \
    >"$TMP_DIR/hang-fallback.log" 2>&1
  fallback_status=$?
  elapsed=$(( $(date +%s) - started ))
  if [ "$fallback_status" -ne 124 ] && [ "$fallback_status" -ne 137 ]; then
    echo "watchdog self-test FAIL: a fallback-path hung command returned $fallback_status (expected 124/137)" >&2
    STATUS=1
  fi
  if ! grep -q 'HANG: .*self-test-hang-fallback' "$TMP_DIR/hang-fallback.log"; then
    echo "watchdog self-test FAIL: the fallback-path hang was not reported by label" >&2
    STATUS=1
  fi
  if ! grep -q 'hangs_forever' "$TMP_DIR/hang-fallback.log"; then
    echo "watchdog self-test FAIL: the fallback-path hung test was not named" >&2
    STATUS=1
  fi
  if [ "$elapsed" -gt 20 ]; then
    echo "watchdog self-test FAIL: the fallback-path hang was not stopped promptly (${elapsed}s)" >&2
    STATUS=1
  fi

  # A lane whose first step hangs still runs its remaining step and prints a
  # summary, which is the property the gate relies on.
  lane_first_failed=0
  lane_second_failed=0
  "$SELF" 1 lane-first -- bash -c 'echo "test hangs_forever ..."; sleep 30' \
    >>"$TMP_DIR/lane.log" 2>&1 || lane_first_failed=1
  "$SELF" 30 lane-second -- true >>"$TMP_DIR/lane.log" 2>&1 || lane_second_failed=1
  echo "lane summary: first failed=$lane_first_failed second failed=$lane_second_failed" \
    >>"$TMP_DIR/lane.log"
  if ! grep -q 'lane summary: first failed=1 second failed=0' "$TMP_DIR/lane.log"; then
    echo "watchdog self-test FAIL: the lane did not complete its remaining step and summary" >&2
    STATUS=1
  fi

  if [ "$STATUS" -eq 0 ]; then
    echo "watchdog self-test PASS"
  fi
  exit "$STATUS"
fi

if [ $# -lt 4 ] || [ "$3" != "--" ]; then
  echo "usage: watchdog.sh <seconds> <label> -- <command> [args...]" >&2
  exit 2
fi

BUDGET="$1"
LABEL="$2"
shift 3

if ! printf '%s' "$BUDGET" | grep -Eq '^[1-9][0-9]*$'; then
  echo "watchdog.sh: budget must be a positive integer of seconds, got '$BUDGET'" >&2
  exit 2
fi

LOG="$(mktemp "${TMPDIR:-/tmp}/selium-watchdog-XXXXXX")"
cleanup() { rm -f "$LOG"; }
trap cleanup EXIT

# Prefer GNU `timeout`: it bounds the immediate child and its -k grace bounds a
# child that ignores TERM. The fallback (no coreutils on a developer host) runs
# the command in the background and kills it, preferring a process group so a
# `cargo test` child does not outlive the budget. WATCHDOG_FORCE_FALLBACK=1
# skips the `timeout` path so the fallback can be exercised (self-test) even on
# a host that has coreutils.
if [ "${WATCHDOG_FORCE_FALLBACK:-0}" != "1" ] && command -v timeout >/dev/null 2>&1; then
  timeout -k 10 "$BUDGET" "$@" 2>&1 | tee "$LOG"
  STATUS="${PIPESTATUS[0]}"
else
  set -m
  "$@" > >(tee "$LOG") 2>&1 &
  PID=$!
  (
    sleep "$BUDGET"
    kill -TERM "-$PID" 2>/dev/null || kill -TERM "$PID" 2>/dev/null
    sleep 10
    kill -KILL "-$PID" 2>/dev/null || kill -KILL "$PID" 2>/dev/null
  ) &
  WATCHER=$!
  wait "$PID"
  STATUS=$?
  kill "$WATCHER" 2>/dev/null
  set +m
  # The fallback stops a hung command with TERM (`wait` then reports 128+15,
  # 143) or, after the grace period, KILL (128+9, 137). The hang contract
  # documents GNU `timeout`'s 124/137, so normalise the TERM kill to 124; the
  # KILL status already matches. Only this branch sends those signals to the
  # command, so the statuses cannot originate anywhere else.
  if [ "$STATUS" -eq 143 ]; then
    STATUS=124
  fi
fi

if [ "$STATUS" -eq 124 ] || [ "$STATUS" -eq 137 ]; then
  # libtest prints `test <name> ... ` and later appends the result. The hung
  # test is the last started line that never received one.
  LAST_TEST_LINE="$(grep '^test ' "$LOG" 2>/dev/null | tail -1)"
  HUNG_TEST=""
  case "$LAST_TEST_LINE" in
    "test "*" ... ok" | "test "*" ... FAILED" | "test "*" ... ignored") ;;
    "test "*" ... "*)
      HUNG_TEST="${LAST_TEST_LINE#test }"
      HUNG_TEST="${HUNG_TEST%% ... *}"
      ;;
  esac
  # Cargo prints its `Running tests/<stem>.rs` lines indented, and under the
  # gate's CARGO_TERM_COLOR=always they are ANSI SGR-wrapped. Strip the SGR
  # sequences and allow leading whitespace, or the documented binary-name
  # fallback can never match. This is the only house pattern for the strip;
  # scripts/flake-check.sh parses from a log cleaned the same way. Both `-e`
  # expressions follow `-n`: BSD sed rejects option flags placed after `-e`.
  HUNG_BINARY="$(sed -n -e $'s/\033\\[[0-9;]*m//g' \
    -e 's/^[[:space:]]*Running tests\/\(.*\.rs\) .*$/\1/p' "$LOG" | tail -1)"
  if [ -n "$HUNG_TEST" ]; then
    echo "watchdog: HANG: '$LABEL' exceeded its ${BUDGET}s budget; last test: $HUNG_TEST${HUNG_BINARY:+ (tests/$HUNG_BINARY)}" >&2
  elif [ -n "$HUNG_BINARY" ]; then
    echo "watchdog: HANG: '$LABEL' exceeded its ${BUDGET}s budget in tests/$HUNG_BINARY (no test name reported)" >&2
  else
    echo "watchdog: HANG: '$LABEL' exceeded its ${BUDGET}s budget (no test name reported)" >&2
  fi
fi

exit "$STATUS"
