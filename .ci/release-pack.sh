#!/usr/bin/env bash
# Pack the caio release archive (`cidr release build`): deterministic source
# archive of cai-o made from HEAD so downstream consumers take published
# releases by version and checksum. Promotion adds SHA256SUMS.
set -euo pipefail
: "${CIDR_RELEASE_DIR:?run by cidr release build}"
: "${CIDR_RELEASE_VERSION:?run by cidr release build}"
: "${CIDR_RELEASE_PROGRAM:?run by cidr release build}"
if [ "$CIDR_RELEASE_PROGRAM" != "caio" ]; then
  echo "CIDR_RELEASE_PROGRAM=$CIDR_RELEASE_PROGRAM names no released program (expected: caio)" >&2
  exit 1
fi
# No compiler wrapper of the job's environment may touch the release.
export RUSTC_WRAPPER='' RUSTC_WORKSPACE_WRAPPER='' CARGO_BUILD_RUSTC_WRAPPER='' CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER=''
root=$(git rev-parse --show-toplevel)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
git -C "$root" archive HEAD | tar -x -C "$work"
export CARGO_TARGET_DIR="$work/target"
crate_version=$(cd "$work" && cargo pkgid -p cai-o | sed 's/.*#//; s/.*@//')
if [ "$crate_version" != "$CIDR_RELEASE_VERSION" ]; then
  echo "cai-o does not say version $CIDR_RELEASE_VERSION (says $crate_version)" >&2
  exit 1
fi
# The toolchain is part of what the checksum means: say which one made this file.
rustc -vV >&2
commit_ts=$(git -C "$root" log -1 --format=%ct HEAD)
out="$CIDR_RELEASE_DIR/cai-o-${CIDR_RELEASE_VERSION}-src.tar.gz"
git -C "$root" archive --format=tar --mtime="@$commit_ts" --prefix="cai-o-${CIDR_RELEASE_VERSION}/" HEAD | gzip -n > "$out"
