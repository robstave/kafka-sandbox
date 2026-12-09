# kafka-sandbox

Publish single messages or five-message batches, see where Kafka routes them,
and watch the consumer table refresh through Server-Sent Events.

## Run on Linux

From the repository root, start Kafka and the Echo app with Docker Compose.

```bash
docker compose up --build
```

The web app listens on `0.0.0.0:8333`. Open
`http://<linux-machine-ip>:8333` in your browser. Allow inbound TCP port 8333
from your browser's network if the Linux firewall filters that traffic.

Echo creates the `sandbox-events` topic with three partitions and replication
factor one. Kafka clients on the Linux host can connect to `localhost:9094`.
The app connects to `kafka:9092` on the Compose network.

## Run the Go app directly in Codex Cloud

From the repository root, set up Go and start the standalone development broker.

```bash
bash scripts/cloud-setup.sh
source /workspace/.kafka-sandbox-cloud/activate-go.sh
bash /workspace/.kafka-sandbox-cloud/start-kafka.sh
cd backend
go run .
```

Source the activation file again in each new Go shell. The standalone broker
and the full Compose stack both use host port 9094. Stop one before starting
the other.

See [the sandbox specification](spec.md) for the API and acceptance criteria.
