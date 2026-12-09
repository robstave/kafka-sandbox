# kafka-sandbox

## Set up Codex Cloud

From the repository root in the Cloud terminal, run:

```bash
bash scripts/cloud-setup.sh
source /workspace/.kafka-sandbox-cloud/activate-go.sh
bash /workspace/.kafka-sandbox-cloud/start-kafka.sh
```

The setup script installs Go 1.27.5 with checksum verification and prepares
Apache Kafka 4.3.1 using the managed Docker socket. It stores the toolchain,
Go caches, and generated Compose files under `/workspace/.kafka-sandbox-cloud`.

The start script waits for a healthy single-node Kafka broker and verifies that
`sandbox-events` has three partitions and replication factor one. Host clients
connect to `localhost:9094`. Containers on the broker's Compose network use
`kafka:9092`.

Source the activation file in each new shell that needs Go. Run the start
script in each new Cloud task that needs Kafka. Rerun setup if the generated
files are missing. The application and its acceptance criteria are described
in [the sandbox specification](spec.md).

## Browser access on Linux

The web app's specified listen address is `0.0.0.0:8333`, with
`8333:8333` published by Docker Compose. Once the app is running, open
`http://<linux-machine-ip>:8333` from your browser. Allow TCP port 8333
from your browser's network if the Linux host firewall filters inbound traffic.
