#!/bin/sh
# Build with GCC and run the tests in a Debian trixie container.
#   run.sh arm64|amd64 [test...]   called by ../test.sh --linux, with the cluster up
#   run.sh prepare arm64|amd64     only make the container with the toolchain
#   run.sh clean                   remove the containers
# One container per CPU is kept between runs; there is no image to build, so no
# build cache either. The source is mounted read-only.
set -eu
cd "$(dirname "$0")/.."
IMAGE=debian:trixie-slim
NIM=2.4.4
prepare() {
  box=natsc-test-linux-$1
  docker inspect "$box" >/dev/null 2>&1 && { docker start "$box" >/dev/null; return; }
  [ -d vendor/nats.c ] || git -c advice.detachedHead=false clone -q --depth 1 --branch v3.15.0 https://github.com/nats-io/nats.c vendor/nats.c
  mkdir -p "results/linux-$1" tests/cluster/ctl; chmod a+rwx "results/linux-$1"
  docker run -d --init --name "$box.new" --platform "linux/$1" -v "$PWD:/src:ro" -v "$PWD/results/linux-$1:/out" \
    -v "$PWD/tests/cluster/ctl:/ctl" $IMAGE sleep infinity >/dev/null
  docker exec "$box.new" sh -euc '
    apt-get update -q >/dev/null
    apt-get install -yq --no-install-recommends gcc g++ libc6-dev libssl-dev cmake make git ca-certificates curl xz-utils >/dev/null
    apt-get clean; rm -rf /var/lib/apt/lists/*
    mkdir /nim; cd /tmp
    if [ "$(uname -m)" = x86_64 ]; then
      f=nim-'$NIM'-linux_x64.tar.xz; sum=8b6b8f7c633d2dd90051dbf22ab3b7cbac24a59d33dcf9a6426dceac2ac4ecd2
    else   # no arm64 binary is published. The generated C for other systems is gigabytes: skip it
      f=nim-'$NIM'.tar.xz; sum=cbca6a1e440c2b76bd79ba0de4930c7095431609f916c99835a96eb9d67418f0
    fi
    curl -fsSLO "https://nim-lang.org/download/$f"; echo "$sum  $f" | sha256sum -c - >/dev/null
    tar xJf "$f" -C /nim --strip-components=1 --exclude="*/c_code/[3-9]_*" --exclude="*/c_code/1[0-9]_*"; rm "$f"
    cd /nim
    [ -x bin/nim ] || make -j6 >/tmp/log 2>&1 || { tail -20 /tmp/log; exit 1; }
    [ -x bin/nimble ] || { bin/nim c -d:release --hints:off -o:bin/nimble dist/nimble/src/nimble.nim >/tmp/log 2>&1 || { tail -20 /tmp/log; exit 1; }; }
    rm -rf c_code dist /tmp/log /root/.cache' || { docker rm -f "$box.new" >/dev/null; exit 1; }
  docker rename "$box.new" "$box"
}
case "${1:-}" in
  clean) docker rm -f natsc-test-linux-arm64 natsc-test-linux-amd64 natsc-test-linux-arm64.new natsc-test-linux-amd64.new >/dev/null 2>&1 || true; exit 0 ;;
  prepare) prepare "$2"; exit 0 ;;
  arm64|amd64) cpu=$1; shift ;;
  *) echo "usage: $0 arm64|amd64 [test...] | prepare arm64|amd64 | clean" >&2; exit 2 ;;
esac
prepare "$cpu"
tests/cluster/cluster.sh serve & serve=$!
docker network connect natsc-test_default "$box"
trap 'kill $serve 2>/dev/null; docker network disconnect natsc-test_default "$box" 2>/dev/null; docker stop -t 1 "$box" >/dev/null' EXIT
until [ -d tests/cluster/ctl ]; do sleep 0.1; done
docker exec -e CHAOS_SECONDS -e SOAK_SECONDS -e ROUNDS -e OUTAGES \
  -e NATSC_SERVERS=nats://n1:4222,nats://n2:4222,nats://n3:4222 -e NATSC_NKEY_SERVER=nats://x1:4222 \
  -e NATSC_PKI=/src/tests/cluster/pki -e NATSC_CTL=/ctl -e NATSC_HEAL="linux/ctl.sh heal" "$box" sh -euc '
  export PATH=/nim/bin:$PATH
  mkdir -p /work; cd /work; rm -rf src tests linux
  cp -R /src/src /src/linux /src/test.sh /src/natsc.nimble .; mkdir tests; cp -R /src/tests/*.nim /src/tests/config.nims /src/tests/consumer tests/
  ls vendor/natsc-*/lib/libnats_static.a >/dev/null 2>&1 || { mkdir -p vendor; NATSC_SRC=/src/vendor/nats.c sh src/natsc/build-natsc.sh; }
  gcc --version | head -1; cat /etc/debian_version
  exec ./test.sh --inside /out "$@"' sh "$@"
