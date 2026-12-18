#!/usr/bin/env bash
# Build mfcore as a universal (arm64 + x86_64) static library for macOS 15 and later
# and refresh the local Swift package that wraps it.
#
#   scripts/build-core-apple.sh [--debug | --profile <name>] [--archs arm64,x86_64] [--skip-xcframework]
#
# Outputs (gitignored):
#   apple/MusicFetchCore/MfCoreFFI.xcframework                         libmfcore.a (arm64, x86_64) + MfCoreFFI.h + module.modulemap
#   apple/MusicFetchCore/Sources/MusicFetchCore/MusicFetchCore.swift   UniFFI Swift bindings
#
# Each architecture is built with cargo, then `lipo` joins them into one static library
# (an xcframework keeps a single library per platform).
#
# The module map carries `link` directives for the native libraries rustc reports
# (--print native-static-libs), so anything importing MfCoreFFI autolinks them. The
# same list is checked against Package.swift's explicit linker settings.
#
# Outputs are only replaced when their content changes, so an unchanged core does not
# invalidate Xcode's build.
set -euo pipefail

# Keep local paths out of the binaries.
# shellcheck source=lib/rust-env.sh
source "$(dirname "$0")/lib/rust-env.sh"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CORE_DIR="$ROOT_DIR/core"
PACKAGE_DIR="$ROOT_DIR/apple/MusicFetchCore"
STAGE_DIR="$ROOT_DIR/apple/build/core"
ARCHS_ARG="arm64,x86_64"
PROFILE="${MF_CORE_PROFILE:-release}"
SKIP_XCFRAMEWORK=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --debug) PROFILE="debug" ;;
    --skip-xcframework) SKIP_XCFRAMEWORK=1 ;;
    --profile)
      [[ $# -ge 2 ]] || { echo "error: --profile needs a value" >&2; exit 2; }
      PROFILE="$2"
      shift
      ;;
    --profile=*) PROFILE="${1#--profile=}" ;;
    --archs)
      [[ $# -ge 2 ]] || { echo "error: --archs needs a value" >&2; exit 2; }
      ARCHS_ARG="$2"
      shift
      ;;
    --archs=*) ARCHS_ARG="${1#--archs=}" ;;
    -h | --help)
      awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
      exit 0
      ;;
    *)
      echo "usage: $0 [--debug | --profile <name>] [--archs arm64,x86_64] [--skip-xcframework]" >&2
      exit 2
      ;;
  esac
  shift
done

IFS=',' read -r -a ARCH_LIST <<< "$ARCHS_ARG"
TARGETS=()
for arch in "${ARCH_LIST[@]}"; do
  case "$arch" in
    arm64) TARGETS+=(aarch64-apple-darwin) ;;
    x86_64) TARGETS+=(x86_64-apple-darwin) ;;
    *) echo "error: unsupported arch '$arch' (arm64, x86_64)" >&2; exit 2 ;;
  esac
done
[[ ${#TARGETS[@]} -gt 0 ]] || { echo "error: no architectures specified" >&2; exit 2; }

FFI_MODULE="MfCoreFFI"
SWIFT_FILE="$PACKAGE_DIR/Sources/MusicFetchCore/MusicFetchCore.swift"
XCFRAMEWORK="$PACKAGE_DIR/$FFI_MODULE.xcframework"

# rustup's proxies must win over a Homebrew rust, which lacks the pinned toolchain.
export PATH="/opt/homebrew/opt/rustup/bin:$HOME/.cargo/bin:$PATH"
# Must match the app's deployment target (apple/project.yml), or ld warns about every
# object file.
export MACOSX_DEPLOYMENT_TARGET="15.0"

log() { printf '==> %s\n' "$*"; }
die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}
fast_cp() {
  cp -c "$1" "$2" 2>/dev/null || cp "$1" "$2"
}

mkdir -p "$STAGE_DIR"

# 1. Static library per architecture, then one universal archive. cargo must run
# inside core/ so rust-toolchain.toml applies.
cargo_profile_args=()
if [[ "$PROFILE" == "release" ]]; then
  cargo_profile_args=(--release)
elif [[ "$PROFILE" != "debug" ]]; then
  cargo_profile_args=(--profile "$PROFILE")
fi
cargo_net_args=(--locked)
if [[ "${CARGO_NET_OFFLINE:-}" == "true" || "${CARGO_NET_OFFLINE:-}" == "1" ]]; then
  cargo_net_args=(--locked --offline)
elif [[ -z "${CARGO_NET_OFFLINE:-}" ]] && (cd "$CORE_DIR" && cargo metadata --format-version 1 --locked --offline >/dev/null 2>&1); then
  cargo_net_args=(--locked --offline)
fi
rustc_extra_args=(--print native-static-libs)
if [[ "$PROFILE" == "release-fast" && "${CARGO_INCREMENTAL:-0}" == "1" ]]; then
  # Fine-grained CGUs apply only to mfcore (dependencies stay untouched in rust-cache)
  # and make incremental opt-level=3 rebuilds ~3x faster on core/ edits.
  rustc_extra_args+=(-C codegen-units=256)
fi
thin_libs=()
for target in "${TARGETS[@]}"; do
  log "Building mfcore ($PROFILE, $target)"
  (
    cd "$CORE_DIR"
    cargo rustc "${cargo_net_args[@]}" -p mfcore --lib --target "$target" --crate-type staticlib \
      ${cargo_profile_args[@]+"${cargo_profile_args[@]}"} -- "${rustc_extra_args[@]}"
  ) 2>&1 | tee "$STAGE_DIR/cargo-$PROFILE-$target.log"
  thin="$CORE_DIR/target/$target/$PROFILE/libmfcore.a"
  [[ -f "$thin" ]] || die "cargo did not produce $thin"
  thin_libs+=("$thin")
done
# The first target's log carries the native libraries (they are the same on both).
CARGO_LOG="$STAGE_DIR/cargo-$PROFILE-${TARGETS[0]}.log"
# Bindgen reads the UniFFI metadata from a single-architecture library.
METADATA_LIB="${thin_libs[0]}"

if ((${#thin_libs[@]} == 1)); then
  LIB="${thin_libs[0]}"
  archs="${ARCH_LIST[0]}"
else
  LIB="$STAGE_DIR/universal-$PROFILE/libmfcore.a"
  mkdir -p "$(dirname "$LIB")"
  lipo -create "${thin_libs[@]}" -output "$LIB.tmp"
  # Keep the old file (and its mtime) when nothing changed, so the xcframework stamp holds.
  if [[ -f "$LIB" ]] && cmp -s "$LIB.tmp" "$LIB"; then rm -f "$LIB.tmp"; else mv "$LIB.tmp" "$LIB"; fi
  archs="$(lipo -archs "$LIB")"
  for arch in "${ARCH_LIST[@]}"; do
    [[ " $archs " == *" $arch "* ]] || die "library lacks $arch (has: $archs)"
  done
fi
log "Library: $archs ($(du -h "$LIB" | cut -f 1))"

# 2. Native libraries the static library needs at link time.
native_libs="$(sed -n 's/^note: native-static-libs: //p' "$CARGO_LOG" | tail -n 1)"
[[ -n "$native_libs" ]] || die "rustc did not report native-static-libs (see $CARGO_LOG)"
for target in "${TARGETS[@]:1}"; do
  other="$(sed -n 's/^note: native-static-libs: //p' "$STAGE_DIR/cargo-$PROFILE-$target.log" | tail -n 1)"
  [[ "$other" == "$native_libs" ]] || die "native-static-libs differ for $target: $other"
done

frameworks=()
libraries=()
read -r -a tokens <<<"$native_libs"
i=0
while ((i < ${#tokens[@]})); do
  token="${tokens[$i]}"
  case "$token" in
    -framework)
      i=$((i + 1))
      ((i < ${#tokens[@]})) || die "dangling -framework in native-static-libs"
      case " ${frameworks[*]-} " in
        *" ${tokens[$i]} "*) ;;
        *) frameworks+=("${tokens[$i]}") ;;
      esac
      ;;
    -lSystem | -lc | -lm) ;; # part of libSystem, always linked
    -l*)
      case " ${libraries[*]-} " in
        *" ${token#-l} "*) ;;
        *) libraries+=("${token#-l}") ;;
      esac
      ;;
    *) die "unexpected native-static-libs entry: $token" ;;
  esac
  i=$((i + 1))
done

log "native-static-libs: $native_libs"
log "Linker settings: frameworks [${frameworks[*]-}] libraries [${libraries[*]-}]"

for framework in ${frameworks[@]+"${frameworks[@]}"}; do
  grep -q "linkedFramework(\"$framework\")" "$PACKAGE_DIR/Package.swift" ||
    echo "warning: Package.swift does not list .linkedFramework(\"$framework\"); relying on module map autolinking" >&2
done
for library in ${libraries[@]+"${libraries[@]}"}; do
  grep -q "linkedLibrary(\"$library\")" "$PACKAGE_DIR/Package.swift" ||
    echo "warning: Package.swift does not list .linkedLibrary(\"$library\"); relying on module map autolinking" >&2
done

# 3. Swift bindings, C header and module map.
log "Generating Swift bindings"
BINDGEN="$CORE_DIR/target/debug/uniffi-bindgen-swift"
BINDGEN_SHA_FILE="$CORE_DIR/target/debug/.uniffi-bindgen-swift.sha"
bindgen_sha="$(
  {
    shasum -a 256 "$CORE_DIR/Cargo.lock" "$CORE_DIR/rust-toolchain.toml" "$CORE_DIR/crates/uniffi-bindgen/Cargo.toml"
    find "$CORE_DIR/crates/uniffi-bindgen/src" -type f | sort | xargs shasum -a 256
  } | shasum -a 256 | cut -d ' ' -f 1
)"
if [[ -x "$BINDGEN" && -f "$BINDGEN_SHA_FILE" && "$(cat "$BINDGEN_SHA_FILE")" == "$bindgen_sha" ]]; then
  log "Using cached uniffi-bindgen-swift"
else
  (
    cd "$CORE_DIR"
    cargo build "${cargo_net_args[@]}" --quiet -p uniffi-bindgen --bin uniffi-bindgen-swift
  )
  mkdir -p "$(dirname "$BINDGEN_SHA_FILE")"
  printf '%s\n' "$bindgen_sha" >"$BINDGEN_SHA_FILE"
fi

GEN_DIR="$STAGE_DIR/generated"
rm -rf "$GEN_DIR"
mkdir -p "$GEN_DIR/headers"
link_framework_args=()
for framework in ${frameworks[@]+"${frameworks[@]}"}; do
  link_framework_args+=(--link-frameworks "$framework")
done
# Library mode reads core/crates/mfcore/uniffi.toml (module and file names) through
# cargo metadata. The module map is a plain one (no --xcframework): the xcframework
# wraps a static library, not a .framework bundle.
(
  cd "$CORE_DIR"
  "$BINDGEN" "$METADATA_LIB" "$GEN_DIR" --swift-sources --headers --modulemap \
    --module-name "$FFI_MODULE" --modulemap-filename module.modulemap \
    ${link_framework_args[@]+"${link_framework_args[@]}"} --metadata-no-deps
)

generated_swift="$GEN_DIR/MusicFetchCore.swift"
modulemap="$GEN_DIR/headers/module.modulemap"
[[ -f "$generated_swift" ]] || die "bindgen did not write MusicFetchCore.swift (check uniffi.toml module_name)"
[[ -f "$GEN_DIR/$FFI_MODULE.h" ]] || die "bindgen did not write $FFI_MODULE.h (check uniffi.toml ffi_module_filename)"
mv "$GEN_DIR/$FFI_MODULE.h" "$GEN_DIR/module.modulemap" "$GEN_DIR/headers/"
grep -q "^module $FFI_MODULE " "$modulemap" || die "unexpected module map: $(head -n 1 "$modulemap")"
grep -q "^import $FFI_MODULE\$" "$generated_swift" || die "bindings do not import $FFI_MODULE (check uniffi.toml ffi_module_name)"

# bindgen only emits `link framework`; add plain libraries (e.g. iconv) the same way.
if ((${#libraries[@]})); then
  link_lines="$(printf '    link "%s"\n' "${libraries[@]}")"
  awk -v lines="$link_lines" '/^}/ && !done { print lines; done = 1 } { print }' "$modulemap" >"$modulemap.tmp"
  mv "$modulemap.tmp" "$modulemap"
fi

# 4. Swift sources -> package (only when changed, to keep Xcode's build incremental).
# The bindings are used as generated. The known UniFFI 0.32.2 / Swift 6.2 problems
# (default MainActor isolation #2818, async foreign traits #2929) are avoided by the
# package's Swift 5 mode without default isolation; "Ambiguous use of 'bytes'" (#2803)
# does not occur with Xcode 26.0. Patch the file here if a newer toolchain needs it.
mkdir -p "$(dirname "$SWIFT_FILE")"
if cmp -s "$generated_swift" "$SWIFT_FILE"; then
  log "Swift bindings unchanged"
else
  cp "$generated_swift" "$SWIFT_FILE"
  log "Wrote ${SWIFT_FILE#"$ROOT_DIR"/}"
fi

# 5. XCFramework (only when needed and the library, header or module map changed).
if ((!SKIP_XCFRAMEWORK)); then
  stamp="$(
    {
      stat -f '%m %z' "$LIB"
      shasum -a 256 "$GEN_DIR/headers/$FFI_MODULE.h" "$modulemap" | cut -d ' ' -f 1
      echo "$PROFILE"
      echo "$ARCHS_ARG"
    } | shasum -a 256 | cut -d ' ' -f 1
  )"
  STAMP_FILE="$STAGE_DIR/xcframework.stamp"
  expected_slice="macos-arm64_x86_64"
  if ((${#TARGETS[@]} == 1)); then
    if [[ "${ARCH_LIST[0]}" == "arm64" ]]; then
      expected_slice="macos-arm64"
    else
      expected_slice="macos-x86_64"
    fi
  fi
  if [[ -d "$XCFRAMEWORK" && -f "$STAMP_FILE" && "$(cat "$STAMP_FILE")" == "$stamp" ]]; then
    log "XCFramework unchanged"
  elif [[ -f "$XCFRAMEWORK/Info.plist" && -f "$XCFRAMEWORK/$expected_slice/libmfcore.a" \
    && -f "$XCFRAMEWORK/$expected_slice/Headers/$FFI_MODULE.h" \
    && -f "$XCFRAMEWORK/$expected_slice/Headers/module.modulemap" ]] \
    && grep -q "<string>$expected_slice</string>" "$XCFRAMEWORK/Info.plist" \
    && cmp -s "$GEN_DIR/headers/$FFI_MODULE.h" "$XCFRAMEWORK/$expected_slice/Headers/$FFI_MODULE.h" \
    && cmp -s "$modulemap" "$XCFRAMEWORK/$expected_slice/Headers/module.modulemap"; then
    # Fast path: headers and slice layout are identical; replace only libmfcore.a in place
    # so Xcode skips recompiling MusicFetchCore.swift and only re-links the app binary.
    rm -f "$XCFRAMEWORK/$expected_slice/libmfcore.a"
    fast_cp "$LIB" "$XCFRAMEWORK/$expected_slice/libmfcore.a"
    printf '%s\n' "$stamp" >"$STAMP_FILE"
    log "Updated ${XCFRAMEWORK#"$ROOT_DIR"/}/$expected_slice/libmfcore.a in place ($(du -sh "$XCFRAMEWORK" | cut -f 1))"
  else
    # Preserve header/modulemap mtimes when content is unchanged so Xcode does not
    # recompile MusicFetchCore.swift unnecessarily when only libmfcore.a is rebuilt.
    old_headers=""
    existing_headers="$(find "$XCFRAMEWORK" -maxdepth 2 -type d -name Headers 2>/dev/null | head -n 1 || true)"
    if [[ -n "$existing_headers" ]]; then
      old_headers="$STAGE_DIR/prev-headers"
      rm -rf "$old_headers"
      cp -Rp "$existing_headers" "$old_headers"
    fi
    staged="$STAGE_DIR/$FFI_MODULE.xcframework"
    rm -rf "$staged"
    xcodebuild -create-xcframework -library "$LIB" -headers "$GEN_DIR/headers" -output "$staged" >/dev/null
    if [[ -n "$old_headers" ]]; then
      new_headers="$(find "$staged" -maxdepth 2 -type d -name Headers 2>/dev/null | head -n 1 || true)"
      if [[ -n "$new_headers" ]]; then
        for f in "$FFI_MODULE.h" module.modulemap; do
          if [[ -f "$old_headers/$f" && -f "$new_headers/$f" ]] && cmp -s "$old_headers/$f" "$new_headers/$f"; then
            touch -r "$old_headers/$f" "$new_headers/$f"
          fi
        done
      fi
      rm -rf "$old_headers"
    fi
    rm -rf "$XCFRAMEWORK"
    mv "$staged" "$XCFRAMEWORK"
    printf '%s\n' "$stamp" >"$STAMP_FILE"
    log "Wrote ${XCFRAMEWORK#"$ROOT_DIR"/} ($(du -sh "$XCFRAMEWORK" | cut -f 1))"
  fi
fi

# 6. Crate licenses for Settings › About › Licenses (cached alongside the core package).
if ((${#TARGETS[@]} == 2)); then
  licenses_tmp="$STAGE_DIR/rust-crates.json.tmp"
  licenses_out="$PACKAGE_DIR/rust-crates.json"
  licenses_sha_file="$PACKAGE_DIR/.rust-crates.sha"
  licenses_sha="$(shasum -a 256 "$CORE_DIR/Cargo.lock" "$CORE_DIR/Cargo.toml" "$CORE_DIR/crates/mfcore/Cargo.toml" | shasum -a 256 | cut -d ' ' -f 1)"
  if [[ -f "$licenses_out" && -f "$licenses_sha_file" && "$(cat "$licenses_sha_file")" == "$licenses_sha" ]]; then
    log "Crate licenses unchanged"
  else
    for target in "${TARGETS[@]}"; do
      (
        cd "$CORE_DIR"
        cargo metadata "${cargo_net_args[@]}" --format-version 1 --filter-platform "$target"
      ) | jq '
        . as $m
        | ($m.resolve.nodes
            | map({key: .id, value: [.deps[] | select(any(.dep_kinds[]; .kind == null)) | .pkg]})
            | from_entries) as $graph
        | ($m.packages[] | select(.name == "mfcore") | .id) as $root
        | {seen: {}, queue: [$root]}
        | until(.queue | length == 0;
            .queue[0] as $id
            | .queue |= .[1:]
            | if .seen[$id] then . else (.seen[$id] = true | .queue += ($graph[$id] // [])) end)
        | (.seen | keys) as $ids
        | [$m.packages[] | select(.id as $id | $ids | index($id)) | select(.name != "mfcore")
            | {name, version, license}]' || die "listing the engine crates failed"
    done | jq -s 'add | unique_by(.name + " " + .version) | sort_by(.name)' >"$licenses_tmp" ||
      die "listing the engine crates failed"
    if cmp -s "$licenses_tmp" "$licenses_out"; then
      rm -f "$licenses_tmp"
    else
      mv "$licenses_tmp" "$licenses_out"
    fi
    printf '%s\n' "$licenses_sha" >"$licenses_sha_file"
  fi
fi

# 7. Precompile MusicFetchCore.swift into apple/MusicFetchCore/Prebuilt/ for fast Xcode builds.
if ((SKIP_XCFRAMEWORK)); then
  "$ROOT_DIR/scripts/build-swift-core.sh" --archs "$ARCHS_ARG" --lib "$LIB" --headers "$GEN_DIR/headers"
else
  "$ROOT_DIR/scripts/build-swift-core.sh" --archs "$ARCHS_ARG"
fi

log "Core $PROFILE build ready"
