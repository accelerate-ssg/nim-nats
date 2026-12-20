#!/bin/sh
# Build and run every test.
#   ./test.sh [test...]         here, e.g. ./test.sh t_kv t_watch
#   ./test.sh --no-cluster      build everything, run only what needs no server (no Docker)
#   ./test.sh --linux [arm64|amd64] [test...]   in a Debian container, GCC
# Starts the test cluster, and stops it at the end unless KEEP_CLUSTER=1.
# Output goes to results/<platform>/.
set -u
cd "$(dirname "$0")"
root=$PWD
os=$(uname | tr A-Z a-z); lib=$os; [ $os != darwin ] || lib=macosx
cpu=$(uname -m); case $cpu in aarch64) cpu=arm64 ;; x86_64) cpu=amd64 ;; esac
prefix=$root/vendor/natsc-$lib-$cpu     # where build-natsc.sh puts nats.c
all="t_names t_core t_secure t_kv t_purge t_objects t_watch t_outage t_soak t_soak_chaos"

# ---- inside: where the binaries are built and run (this machine, or the container)
if [ "${1:-}" = --inside ]; then
  out=$2; shift 2
  mkdir -p bin "$out"
  # tests run one at a time, but can be compiled together
  flags="--hints:off -d:release --threads:on --mm:orc ${NIMFLAGS:-}"
  rm -f bin/failed
  for f in tests/t_*.nim; do
    n=$(basename "$f" .nim)
    ( nim c $flags --nimcache:"bin/cache/$n" -o:"bin/$n" "$f" > "bin/$n.log" 2>&1 || echo "$n" >> bin/failed ) &
  done
  wait
  # the linker's and compiler's complaints count too
  grep -hiE 'warning|error' bin/t_*.log | sort | uniq -c | head -20
  [ ! -s bin/failed ] || { echo "did not compile: $(tr '\n' ' ' < bin/failed)"; exit 1; }
  rc=0
  {
    nim --version | head -1; uname -sm
    try() { nim c $flags --compileOnly --nimcache:bin/cache/copy "$@" tests/must_not_compile.nim 2>&1; }
    try >/dev/null && echo "PASS  handles can be passed on" || { echo "FAIL  must_not_compile does not compile without tryCopy"; rc=1; }
    for h in Connection Subscription JetStream KeyValue Watch ObjectStore ObjectReader ObjectWriter; do
      if try -d:tryCopy -d:which=$h | grep -q 'has one owner\|requires a copy\|=copy\|=dup'; then echo "PASS  copying a $h does not compile"
      else echo "FAIL  copying a $h compiles"; rc=1; fi
    done
    # As an installed package, in another place.
    t=$(mktemp -d); cp -R tests/consumer "$t/app"; [ ! -f .tool-versions ] || cp .tool-versions "$t/"
    mkdir "$t/pkg"; cp -R natsc.nimble src "$t/pkg/"
    if ( export NIMBLE_DIR="$t/nimble"; cd "$t/pkg" && nimble install -y --offline --nim:"$(command -v nim)" &&
         cd "$t/app" && nimble build -y --offline --nim:"$(command -v nim)" --threads:on --mm:orc -d:natscPrefix="$prefix" &&
         NATSC_PKI=${NATSC_PKI:-$root/tests/cluster/pki} NATSC_SERVER=$(echo "${NATSC_SERVERS-nats://127.0.0.1:15222}" | cut -d, -f1) ./consumer
       ) > "$out/consumer.txt" 2>&1 && grep -q 'consumer: ok' "$out/consumer.txt"; then echo "PASS  a program outside the source tree uses the installed package"
    else echo "FAIL  the installed package:"; tail -15 "$out/consumer.txt"; rc=1; fi
    rm -rf "$t"
  } > "$out/build.txt" 2>&1
  cat "$out/build.txt"; ! grep -q '^FAIL' "$out/build.txt" || rc=1
  for t in "$@"; do
    echo "=== $t"
    case $t in
      t_soak_chaos) CHAOS=1 SOAK_SECONDS="${CHAOS_SECONDS:-90}" bin/t_soak > "$out/$t.txt" 2>&1 || rc=1 ;;
      *) "bin/$t" > "$out/$t.txt" 2>&1 || rc=1 ;;
    esac
    # a test that stops half way may leave a server down
    ${NATSC_HEAL:-tests/cluster/cluster.sh heal}
    grep -E 'FAIL|FINDING|RESULT|rror: unhandled' "$out/$t.txt" || echo "no result"
  done
  exit $rc
fi

# ---- outside
here() {
  [ -f "$prefix/lib/libnats_static.a" ] || src/natsc/build-natsc.sh || exit 1
  ./test.sh --inside "results/$os" "$@"; rc=$?
}
verdict() { [ $rc = 0 ] && echo "ALL PASSED" || echo "SOMETHING FAILED"; exit $rc; }
if [ "${1:-}" = --no-cluster ]; then
  export NATSC_SERVERS= NATSC_HEAL=true
  here t_names; verdict
fi
linux=
if [ "${1:-}" = --linux ]; then
  shift; linux=arm64; [ "$(uname -m)" != x86_64 ] || linux=amd64
  case "${1:-}" in arm64|amd64) linux=$1; shift ;; esac
fi
[ $# -gt 0 ] || set -- $all
[ -n "${KEEP_CLUSTER:-}" ] || trap 'tests/cluster/cluster.sh stop >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
tests/cluster/cluster.sh start || exit 1
if [ -z "$linux" ]; then
  here "$@"
else
  linux/run.sh $linux "$@"; rc=$?
fi
# A full Docker disk makes servers turn JetStream off, which looks like a client bug.
full=$(for n in 1 2 3; do docker logs natsc-test-n$n 2>&1 | grep -E "no space left|out of resources" | head -2; done)
[ -z "$full" ] || { echo "FAIL  the servers ran out of disk: $full"; rc=1; }
verdict
