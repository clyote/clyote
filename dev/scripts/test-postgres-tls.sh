#!/usr/bin/env bash
# TLS against a real server: a postgres:17 that takes only `hostssl` with `scram-sha-256` over the
# network, with a certificate authority and a server certificate made for this run. It starts twice,
# with an RSA certificate signed with SHA-256 and with an ECDSA P-256 one signed with SHA-512, and
# runs the ignored tests of adapters/postgres/tests/unit/connect_tests.rs. Hosted Linux only.
set -euo pipefail
cd "$(dirname "$0")/../.."
source dev/scripts/ci-environment.sh
[[ $# -eq 0 ]] || { echo 'usage: dev/scripts/test-postgres-tls.sh' >&2; exit 64; }
clyote_require_hosted_linux
image=postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325
container_name=
work=$(mktemp -d)
log=$work/tests.log
stop() {
  [[ -z $container_name ]] || docker rm --force --volumes "$container_name" >/dev/null 2>&1 || true
  container_name=
}
trap 'stop; rm -rf "$work"' EXIT

# start NAME DIGEST KEY_OPTION...: an authority and a server certificate for 127.0.0.1 in $work/NAME,
# and a server that offers it.
start() {
  local directory=$work/$1 digest=$2
  shift 2
  mkdir "$directory"
  openssl req -x509 "-$digest" -days 1 -noenc "$@" -subj '/CN=Clyote test authority' \
    -keyout "$directory/ca.key" -out "$directory/ca.crt"
  openssl req -new -noenc "$@" -subj /CN=127.0.0.1 -keyout "$directory/server.key" -out "$directory/server.csr"
  printf '%s\n' basicConstraints=CA:FALSE extendedKeyUsage=serverAuth subjectAltName=IP:127.0.0.1 \
    >"$directory/server.ext"
  openssl x509 -req "-$digest" -days 1 -in "$directory/server.csr" -CA "$directory/ca.crt" \
    -CAkey "$directory/ca.key" -CAcreateserial -extfile "$directory/server.ext" -out "$directory/server.crt"
  openssl x509 -in "$directory/server.crt" -noout -text | grep 'Signature Algorithm'
  # The local socket is for the set-up inside the container.
  printf '%s\n' 'local all all trust' 'hostssl all all all scram-sha-256' >"$directory/pg_hba.conf"
  container_name="clyote-postgres-tls-${RANDOM}-${RANDOM}"
  # The server takes only a key its own user owns and nobody else reads, so the files are copied
  # before the entry point of the image drops to that user.
  docker run --detach --name "$container_name" \
    --env POSTGRES_DB=clyote_test --env POSTGRES_USER=clyote_test --env POSTGRES_PASSWORD=clyote-test \
    --volume "$directory:/tls:ro" --publish 127.0.0.1::5432 "$image" \
    sh -c 'cd /var/lib/postgresql &&
      install -o postgres -g postgres -m 600 /tls/server.key /tls/server.crt /tls/pg_hba.conf . &&
      exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file="$PWD/server.crt" \
        -c ssl_key_file="$PWD/server.key" -c hba_file="$PWD/pg_hba.conf"' >/dev/null
  for _ in $(seq 1 60); do
    # Over TCP: the temporary server of the first start listens on its socket only.
    if docker exec "$container_name" pg_isready --host=127.0.0.1 --username=clyote_test >/dev/null 2>&1; then
      CLYOTE_TEST_PG_TLS_PORT=$(docker port "$container_name" 5432/tcp | sed 's/.*://')
      export CLYOTE_TEST_PG_TLS_PORT
      return
    fi
    sleep 1
  done
  docker logs "$container_name" >&2
  echo 'the PostgreSQL with TLS did not become ready' >&2
  exit 1
}

# check AUTHORITY TEST: run one ignored test alone. AUTHORITY is the file SSL_CERT_FILE names; when it
# is empty the test sees the trust store of the system only.
check() {
  local authority=()
  [[ -z $1 ]] || authority=("SSL_CERT_FILE=$1")
  env -u SSL_CERT_FILE -u SSL_CERT_DIR "${authority[@]}" \
    cargo test --locked -p clyote-postgres --lib "connect::tests::$2" -- --ignored --exact --nocapture |
    tee -a "$log"
}

# Built before SSL_CERT_FILE names an authority that no registry has.
cargo test --locked -p clyote-postgres --lib --no-run

start rsa sha256 -newkey rsa:2048
for test in a_scram_login_over_tls_binds_the_channel a_result_of_several_mebibytes_comes_back_whole_over_tls a_server_certificate_for_another_name_is_refused; do
  check "$work/rsa/ca.crt" "$test"
done
check '' a_server_of_an_unknown_authority_is_refused
stop
start ecdsa sha512 -newkey ec -pkeyopt ec_paramgen_curve:P-256
check "$work/ecdsa/ca.crt" a_scram_login_over_tls_binds_the_channel
dev/scripts/count-executed-tests.sh 'PostgreSQL TLS proof' "$log" 5
