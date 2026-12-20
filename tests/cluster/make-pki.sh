#!/bin/sh
# Create throwaway certificates and NATS operator/account/user credentials in pki/.
# Test material only: it never leaves this folder and is git-ignored.
set -eu
cd "$(dirname "$0")"
[ ! -f pki/done ] || [ ! -f pki/janitor.creds ] || exit 0
rm -rf pki; mkdir -p pki; cd pki
ca() { # name
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
    -subj "/CN=natsc test $1" -keyout "$1.key" -out "$1.pem" 2>/dev/null
}
cert() { # name ca extensions
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=$1" -keyout "$1.key" -out "$1.csr" 2>/dev/null
  printf '%s\n' "$3" > "$1.ext"
  openssl x509 -req -in "$1.csr" -CA "$2.pem" -CAkey "$2.key" -CAcreateserial -days 3650 -extfile "$1.ext" -out "$1.pem" 2>/dev/null
  rm "$1.csr" "$1.ext"
}
ca ca; ca other-ca
cert server ca "subjectAltName=DNS:n1,DNS:n2,DNS:n3,DNS:x1,DNS:localhost,IP:127.0.0.1"
cert client ca "extendedKeyUsage=clientAuth"
chmod a+r ./*.key
docker run --rm -v "$PWD:/pki" --entrypoint sh natsio/nats-box:0.20.0 -euc '
  exec >/pki/nsc.log 2>&1
  export HOME=/tmp NSC_HOME=/tmp/nsc NKEYS_PATH=/tmp/keys
  nsc add operator --name test --sys
  nsc add account --name APP
  nsc edit account --name APP --js-disk-storage -1 --js-mem-storage -1 --js-streams -1 --js-consumer -1
  nsc add user --account APP --name app
  # What a sync sidecar needs: read the deploy bucket and one site, write nothing.
  nsc add user --account APP --name sidecar --allow-sub "_INBOX.>,hint.>" --allow-pub "\
\$JS.API.STREAM.INFO.KV_deploy,\$JS.API.STREAM.INFO.OBJ_site-example_com,\
\$JS.API.STREAM.MSG.GET.KV_deploy,\$JS.API.STREAM.MSG.GET.OBJ_site-example_com,\
\$JS.API.DIRECT.GET.KV_deploy,\$JS.API.DIRECT.GET.KV_deploy.>,\
\$JS.API.DIRECT.GET.OBJ_site-example_com,\$JS.API.DIRECT.GET.OBJ_site-example_com.>,\
\$JS.API.CONSUMER.CREATE.KV_deploy,\$JS.API.CONSUMER.CREATE.KV_deploy.>,\$JS.API.CONSUMER.DELETE.KV_deploy.>,\
\$JS.API.CONSUMER.CREATE.OBJ_site-example_com,\$JS.API.CONSUMER.CREATE.OBJ_site-example_com.>,\$JS.API.CONSUMER.DELETE.OBJ_site-example_com.>,\
\$JS.FC.>"
  # What a job that purges old delete markers needs.
  nsc add user --account APP --name janitor --allow-sub "_INBOX.>" --allow-pub "\
\$JS.API.STREAM.INFO.KV_deploy,\$JS.API.STREAM.MSG.GET.KV_deploy,\$JS.API.STREAM.PURGE.KV_deploy,\
\$JS.API.CONSUMER.CREATE.KV_deploy,\$JS.API.CONSUMER.CREATE.KV_deploy.>,\$JS.API.CONSUMER.DELETE.KV_deploy.>,\
\$JS.FC.>"
  nsc generate creds --account APP --name app > /pki/app.creds
  nsc generate creds --account APP --name sidecar > /pki/sidecar.creds
  nsc generate creds --account APP --name janitor > /pki/janitor.creds
  nsc generate config --mem-resolver --config-file /pki/resolver.conf --force
  # A user of an operator this cluster has never heard of.
  nsc add operator --name stranger
  nsc add account --name S
  nsc add user --account S --name s
  nsc generate creds --account S --name s > /pki/stranger.creds
  nk -gen user > /pki/nkey.seed
  nk -inkey /pki/nkey.seed -pubout > /pki/nkey.pub
  chmod a+r /pki/*'
[ -s app.creds ] && [ -s sidecar.creds ] && [ -s janitor.creds ] && [ -s stranger.creds ] && [ -s resolver.conf ] && [ -s nkey.pub ] \
  || { cat nsc.log >&2; exit 1; }
cat > nkey.conf <<C
authorization { users: [ { nkey: $(cat nkey.pub) } ] }
C
touch done
