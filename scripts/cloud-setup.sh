#!/usr/bin/env bash
set -euo pipefail

setup_dir=/workspace/.kafka-sandbox-cloud
go_version=go1.27.5
case "$(uname -m)" in
  x86_64) go_arch=amd64; go_sha=174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91 ;;
  aarch64) go_arch=arm64; go_sha=6646f0fca41f88090aef3ebbfc2b93a80b33c329f16f8a140302809eea0ebbdb ;;
  *) echo "Unsupported Go architecture: $(uname -m)" >&2; exit 1 ;;
esac
mkdir -p "$setup_dir"

if [[ ! -x "$setup_dir/$go_version/bin/go" ]]; then
  go_tmp=$(mktemp -d "$setup_dir/.go-install.XXXXXX")
  trap 'rm -rf -- "$go_tmp"' EXIT
  go_archive="$go_version.linux-$go_arch.tar.gz"
  curl -fsSL --retry 3 --max-time 180 -o "$go_tmp/$go_archive" "https://go.dev/dl/$go_archive"
  printf '%s  %s\n' "$go_sha" "$go_tmp/$go_archive" | sha256sum -c -
  tar -xzf "$go_tmp/$go_archive" -C "$go_tmp"
  "$go_tmp/go/bin/go" version
  mv -T "$go_tmp/go" "$setup_dir/$go_version"
fi
"$setup_dir/$go_version/bin/go" version

docker_local() {
  env -u DOCKER_HOST -u DOCKER_CONTEXT -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH \
    docker --host=unix:///var/run/docker.sock "$@"
}
kafka_image=apache/kafka@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837
if ! docker_local image inspect "$kafka_image" >/dev/null 2>&1; then
  docker_local pull "$kafka_image"
fi

cat > "$setup_dir/compose.yaml" <<'YAML'
name: kafka-sandbox-cloud
services:
  kafka:
    image: apache/kafka@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837
    ports:
      - "127.0.0.1:9094:9094"
    environment:
      KAFKA_NODE_ID: "1"
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: INTERNAL://:9092,CONTROLLER://:9093,HOST://:9094
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,HOST://localhost:9094
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1"
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0"
    healthcheck:
      test: ["CMD", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--list"]
      interval: 10s
      timeout: 8s
      retries: 6
YAML
docker_local compose -f "$setup_dir/compose.yaml" config --quiet

cat > "$setup_dir/activate-go.sh" <<'BASH'
# Source this file in the shell where Go will run.
export PATH="/workspace/.kafka-sandbox-cloud/go1.27.5/bin:$PATH"
export GOPATH=/workspace/.kafka-sandbox-cloud/gopath
export GOMODCACHE="$GOPATH/pkg/mod"
export GOCACHE=/workspace/.kafka-sandbox-cloud/go-cache
export GOPROXY="${GOPROXY:-https://proxy.golang.org|direct}"
BASH

cat > "$setup_dir/start-kafka.sh" <<'BASH'
#!/usr/bin/env bash
set -euo pipefail

docker_local() {
  env -u DOCKER_HOST -u DOCKER_CONTEXT -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH \
    docker --host=unix:///var/run/docker.sock "$@"
}
compose_file=/workspace/.kafka-sandbox-cloud/compose.yaml
docker_local compose -f "$compose_file" up -d --wait --wait-timeout 90
docker_local compose -f "$compose_file" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic sandbox-events --partitions 3 --replication-factor 1
topic_details=$(docker_local compose -f "$compose_file" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic sandbox-events)
printf '%s\n' "$topic_details"
grep -Eq 'PartitionCount:[[:space:]]+3[[:space:]]+ReplicationFactor:[[:space:]]+1([[:space:]]|$)' <<<"$topic_details"
BASH
bash -n "$setup_dir/activate-go.sh"
bash -n "$setup_dir/start-kafka.sh"
