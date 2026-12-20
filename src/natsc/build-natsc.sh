#!/bin/sh
# Fetch nats.c at the pinned release and build it as a static library.
#   build-natsc.sh [prefix]
# prefix defaults to <package>/vendor/natsc-<os>-<cpu>, where natsc looks for it.
# Elsewhere, compile with -d:natscPrefix=<prefix>.
# NATSC_SRC names an existing nats.c checkout to use instead of cloning.
# Needs git, cmake, make, a C and a C++ compiler (nats.c's CMake asks for both)
# and the OpenSSL 3 headers. On macOS set OPENSSL_PREFIX if OpenSSL is not
# Homebrew's openssl@3.
set -eu
TAG=v3.15.0
COMMIT=23f51ca6ee7daeec2536cdb38aeb702967baa17a

here=$(cd "$(dirname "$0")" && pwd)
os=$(uname | tr A-Z a-z); [ "$os" != darwin ] || os=macosx
cpu=$(uname -m); case $cpu in aarch64|arm64) cpu=arm64 ;; x86_64) cpu=amd64 ;; esac
out=${1:-$here/../../vendor/natsc-$os-$cpu}
mkdir -p "$out"; out=$(cd "$out" && pwd)
src=${NATSC_SRC:-$out/../nats.c}

[ -d "$src" ] || git -c advice.detachedHead=false clone -q --depth 1 --branch $TAG https://github.com/nats-io/nats.c "$src"
[ "$(git -c safe.directory='*' -C "$src" rev-parse HEAD)" = $COMMIT ] \
  || { echo "$src is not nats.c $TAG ($COMMIT)" >&2; exit 1; }

# Host name verification is this version's default. It is spelled out because
# without it TLS accepts any certificate signed by a trusted CA (conn.c:800).
set -- -DCMAKE_BUILD_TYPE=Release -DNATS_BUILD_WITH_TLS=ON -DNATS_BUILD_TLS_FORCE_HOST_VERIFY=ON \
  -DNATS_BUILD_EXAMPLES=OFF -DBUILD_TESTING=OFF -DNATS_BUILD_LIB_SHARED=OFF -DCMAKE_INSTALL_LIBDIR=lib
if [ $os = macosx ]; then
  # Match the target the compiler uses by default, or the linker warns about every object file.
  brew=/opt/homebrew; [ $cpu = arm64 ] || brew=/usr/local
  set -- "$@" -DOPENSSL_ROOT_DIR="${OPENSSL_PREFIX:-$brew/opt/openssl@3}" \
    -DCMAKE_OSX_DEPLOYMENT_TARGET="$(sw_vers -productVersion | cut -d. -f1).0"
fi
build=$(mktemp -d)
trap 'rm -rf "$build"' EXIT
log=$build/log
{ cmake -S "$src" -B "$build/b" "$@" -DCMAKE_INSTALL_PREFIX="$out" \
  && cmake --build "$build/b" -j4 && cmake --install "$build/b"; } >"$log" 2>&1 || { tail -40 "$log" >&2; exit 1; }
echo "nats.c $TAG: $out/lib/libnats_static.a"
