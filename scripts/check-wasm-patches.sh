#!/usr/bin/env bash
# Guards the wasm TLS guests against silent ring/getrandom/web-time patch
# regressions.
#
# The workspace pins `ring` to a fixed upstream rev via git, patches
# `getrandom` with a local two-line fork, and replaces `web-time` with the
# vendored in-tree crate `vendor/web-time` (see [patch.crates-io] in
# Cargo.toml). If any of those entries stops applying — an entry is removed,
# or a stale Cargo.lock survives a re-added entry (cargo only warns
# "patch ... was not used") — cargo falls back to registry crates that either
# compile JS-backed code into the wasm guests (ring, web-time) or fail the
# wasm build outright (getrandom):
#
# - registry ring 0.17.x pulls getrandom 0.2 with its browser/Node-detecting
#   JS RNG (`__wbindgen_placeholder__` imports),
# - registry web-time compiles its JS `Date`/`Performance` bindings directly,
# - registry getrandom 0.4.3 hits the WEB_CRYPTO compile error under the
#   `custom` backend (rust-random/getrandom#840, closed upstream as
#   "not planned") — the fork moves the const into `error.rs`.
#
# The ring and web-time cases still build but produce wasm that cannot
# instantiate in wasmtiny (the step 4 import scan catches them); the getrandom
# case fails the wasm build this script drives directly. Step 5 applies the
# same import scan to the pooled release modules that are the shipped shape of
# the system guests, whose atomics recipe overrides the config rustflags.
#
# Run from the workspace root.

set -euo pipefail

fail() {
    echo "check-wasm-patches: FAIL: $1" >&2
    exit 1
}

# 1. ring must resolve to the pinned git rev, not the registry.
if grep -A2 '^name = "ring"$' Cargo.lock | grep -q 'source = "registry'; then
    fail "ring resolved from crates.io (registry ring 0.17.x pulls getrandom 0.2 \
and its JS-backed RNG). The [patch.crates-io] ring entry is not applying. Fix: \
re-add the \`ring\` git pin and run \`cargo update -p ring\`"
fi

# 2. getrandom 0.2 must not appear in the wasm connector graphs.
for guest in selium-connector-http selium-connector-quic; do
    if cargo tree --target wasm32-unknown-unknown -p "$guest" -i getrandom@0.2 >/dev/null 2>&1; then
        fail "getrandom 0.2 (JS-backed RNG) found in the $guest wasm graph. \
Check the ring patch pin in Cargo.toml and Cargo.lock."
    fi
done

# 3. cargo must not report the ring patch as unused (stale lock).
if cargo tree -p selium-connector-http 2>&1 | grep -q 'patch `ring.*was not used'; then
    fail "cargo reports the ring patch as unused. Fix: cargo update -p ring"
fi

# 4. Guest wasm modules must import nothing but the `selium` hostcall module:
#    any JS binding (`__wbindgen_placeholder__`, `__wbg_*`, ...) or other
#    foreign import makes the module unloadable in wasmtiny.
command -v wasm-tools >/dev/null 2>&1 ||
    fail "wasm-tools not found; install with: cargo install wasm-tools"

cargo build --target wasm32-unknown-unknown -p selium-connector-http -p selium-connector-quic >/dev/null

target_root="${CARGO_TARGET_DIR:-target}"
for guest in selium-connector-http selium-connector-quic; do
    artifact="$target_root/wasm32-unknown-unknown/debug/${guest//-/_}.wasm"
    [ -f "$artifact" ] || fail "wasm artifact missing: $artifact"

    foreign=$(wasm-tools print "$artifact" 2>/dev/null |
        grep '(import' |
        grep -vc '"selium"' || true)

    if [ "$foreign" -ne 0 ]; then
        fail "$artifact contains $foreign non-selium import(s) (e.g. JS \
bindings from a regressed web-time/getrandom/ring resolution). Inspect with: \
wasm-tools print $artifact | grep '(import'"
    fi
done

# 5. The SHIPPED shape of the platform's system guests is the pooled release
#    module `scripts/build-all.sh` produces on the nightly atomics path. That
#    recipe sets RUSTFLAGS in the environment, which REPLACES the rustflags
#    `.cargo/config.toml` sets, so the `getrandom_backend="custom"` cfg has to
#    be repeated there by hand (in scripts/build-all.sh and in the wasm test
#    harness). A typo or an edit that drops it links getrandom's browser
#    `wasm_js` backend into every system guest: the module still builds, and
#    only fails to instantiate at test time. Scan the pooled artifacts with the
#    same import rule, so the regression is named here instead. They are
#    scanned as they lie: the gate runs this after the wasm-prerequisites
#    step, and a checkout without them is told to build them.
release_dir="$target_root/wasm32-unknown-unknown/release"
pooled_artifacts=("$release_dir"/selium_*.wasm)
if [ ! -e "${pooled_artifacts[0]}" ]; then
    fail "no pooled release artifacts under $release_dir (expected the system \
guests scripts/build-all.sh builds on the atomics path). Run scripts/build-all.sh"
fi
for artifact in "${pooled_artifacts[@]}"; do
    foreign=$(wasm-tools print "$artifact" 2>/dev/null |
        grep '(import' |
        grep -vc '"selium"' || true)

    if [ "$foreign" -ne 0 ]; then
        fail "$artifact contains $foreign non-selium import(s). This is the \
pooled (atomics, release) shape of a guest: check that the atomics RUSTFLAGS in \
scripts/build-all.sh and crates/runtime/tests/common/mod.rs still carry \
--cfg getrandom_backend=\"custom\". Inspect with: wasm-tools print $artifact | \
grep '(import'"
    fi
done

echo "check-wasm-patches: ok"
