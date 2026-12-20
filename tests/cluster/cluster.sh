#!/bin/sh
# start | stop | kill N | revive N | heal | wait [count] | wait-lost | leader STREAM | meta | serve | status
set -eu
cd "$(dirname "$0")"
want_healthy() {
  n=0
  for p in 19222 19223 19224; do
    curl -fs -m 1 "http://127.0.0.1:$p/healthz" 2>/dev/null | grep -q '"status":"ok"' && n=$((n+1))
  done
  [ "$n" -ge "$1" ]
}
wait_healthy() {
  i=0
  until want_healthy "$1"; do
    i=$((i+1)); [ $i -lt 240 ] || { echo "cluster not healthy" >&2; exit 1; }
    sleep 0.25
  done
}
case "${1:-}" in
  start)  ./make-pki.sh
          docker compose up -d --quiet-pull; wait_healthy 3
          free=$(docker exec natsc-test-n1 df -m /data | awk 'END{print $4}')
          [ "$free" -ge 1200 ] || echo "WARNING: only $free MB free on the Docker disk; a full disk turns JetStream off" >&2
          echo "cluster up: 127.0.0.1:15222,15223,15224 ($free MB free)" ;;
  stop)   docker compose down -v ;;
  kill)   docker kill "natsc-test-n$2" >/dev/null ;;
  revive) docker start "natsc-test-n$2" >/dev/null ;;
  heal)   for n in 1 2 3; do docker start "natsc-test-n$n" >/dev/null; done; wait_healthy 3 ;;
  wait)   wait_healthy "${2:-3}" ;;
  wait-lost) i=0; while want_healthy 1; do i=$((i+1)); [ $i -lt 240 ] || { echo "still healthy" >&2; exit 1; }; sleep 0.25; done ;;
  # Prints nN. Every server lists its streams with the leader it knows of.
  leader) for p in 19222 19223 19224; do
            curl -fs -m 2 "http://127.0.0.1:$p/jsz?accounts=true&streams=true" 2>/dev/null | tr -d ' \n' \
              | awk '{gsub(/"name":"(KV_|OBJ_)/, "\n&")} 1' | sed -n "s/^\"name\":\"$2\".*\"leader\":\"\(n[123]\)\".*/\1/p" | head -1
          done | sort | uniq -c | sort -rn | awk 'NR==1{print $2}' ;;
  # The leader of JetStream itself, which places every new consumer. Prints nN.
  meta)   for p in 19222 19223 19224; do
            curl -fs -m 2 "http://127.0.0.1:$p/jsz" 2>/dev/null | tr -d ' \n' | sed -n 's/.*"meta_cluster":{[^}]*"leader":"\(n[123]\)".*/\1/p'; echo
          done | grep . | sort | uniq -c | sort -rn | awk 'NR==1{print $2}' ;;
  # Lets tests inside a container kill servers without giving them the Docker
  # socket: they write a command to ctl/req and wait for ctl/ack.
  serve)  mkdir -p ctl; rm -f ctl/*; chmod a+rwx ctl
          while :; do
            if [ -f ctl/req ]; then
              set -- $(cat ctl/req); rm -f ctl/req
              case "$1" in kill|revive|heal|wait|wait-lost|leader|meta) ;; *) set -- refused ;; esac
              if "./$(basename "$0")" "$@" > ctl/out 2>&1; then echo 0 > ctl/ack.tmp; else echo 1 > ctl/ack.tmp; fi
              chmod a+rw ctl/out ctl/ack.tmp; mv ctl/ack.tmp ctl/ack
            fi
            sleep 0.05
          done ;;
  status) docker compose ps ;;
  *) echo "usage: $0 start|stop|kill N|revive N|heal|wait [count]|wait-lost|leader STREAM|meta|serve|status" >&2; exit 2 ;;
esac
