#!/usr/bin/env bash
# Engine-boundary guard.
#
# wasm parsing, sibling scanning, module probing, and platform wait-word
# syscalls belong to the wasmtiny engine. This guard fails the gate when
# Selium source reintroduces them outside an explicit allowlist:
#
#   - wasm magic bytes (a raw module header);
#   - a local LEB128 reader;
#   - a wasm section cursor/scanner;
#   - a platform wait-word syscall (`futex`, `WaitOnAddress`, `WakeByAddress`,
#     `_umtx_op`, `__ulock_*`).
#
# Selium consumes module facts through `wasmtiny::probe` and host waits through
# `wasmtiny::runtime::os_wake`; see the `engine-boundary` capability spec.
#
# The allowlist below covers files whose tests carry a raw module as an opaque
# byte payload (never parsed). It permits wasm magic only, never a syscall.
#
# Usage:
#   scripts/check-engine-boundary.sh

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$ROOT"

# Files permitted to contain wasm magic bytes as opaque test payloads.
MAGIC_ALLOWLIST=(
  crates/cli/src/commands.rs
  crates/service/src/lib.rs
)

is_magic_allowed() {
  local file="$1"
  local allowed
  for allowed in "${MAGIC_ALLOWLIST[@]}"; do
    [ "$file" = "$allowed" ] && return 0
  done
  return 1
}

failed=0
findings=0

report() {
  printf 'engine-boundary: %s\n' "$1" >&2
  findings=$((findings + 1))
}

# Tracked and untracked source, so a new file cannot slip past the guard.
while IFS= read -r file; do
  [ -n "$file" ] || continue
  [ -f "$file" ] || continue
  magic_allowed=0
  is_magic_allowed "$file" && magic_allowed=1

  # Strip line and single-line block comments before matching, so prose that
  # names a syscall or a parser is not a finding.
  while IFS=$'\t' read -r line kind text; do
    [ -n "${line:-}" ] || continue
    report "$file:$line: $kind: $text"
  done < <(
    awk -v magic_allowed="$magic_allowed" '
      {
        code = $0
        sub(/\/\/.*/, "", code)
        gsub(/\/\*[^*]*\*\//, "", code)

        if (magic_allowed == 0 &&
            (code ~ /\\0asm/ ||
             code ~ /0x00,[ \t]*0x61,[ \t]*0x73,[ \t]*0x6d/)) {
          print FNR "\twasm magic" "\t" $0
          next
        }
        if (code ~ /read_[us]?leb|LEB128|Leb128/) {
          print FNR "\tlocal LEB128 reader" "\t" $0
          next
        }
        if (code ~ /SectionCursor|next_section|scan_(code|import|memory|export|custom)_section/) {
          print FNR "\twasm section scanner" "\t" $0
          next
        }
        if (code ~ /futex|WaitOnAddress|WakeByAddress|_umtx_op|__ulock/) {
          print FNR "\thost wait-word syscall" "\t" $0
          next
        }
      }
    ' "$file"
  )
done < <(git ls-files --cached --others --exclude-standard '*.rs' |
  grep -E '^(crates|guests|integration)/' || true)

if [ "$findings" -gt 0 ]; then
  failed=1
  echo "engine-boundary: $findings finding(s); consume wasmtiny's public API instead" >&2
fi

exit "$failed"
