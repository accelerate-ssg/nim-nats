#!/bin/sh
# From inside the container: have the host's `cluster.sh serve` run a command.
rm -f "$NATSC_CTL/ack"; echo "$*" > "$NATSC_CTL/req.tmp"; mv "$NATSC_CTL/req.tmp" "$NATSC_CTL/req"
i=0; until [ -f "$NATSC_CTL/ack" ]; do i=$((i+1)); [ $i -lt 900 ] || { echo "no answer from the host" >&2; exit 1; }; sleep 0.1; done
cat "$NATSC_CTL/out"; [ "$(cat "$NATSC_CTL/ack")" = 0 ]
