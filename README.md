# learn-kafka

A small Kafka testing environment: a **producer** service and a **consumer** service that you can start, stop and tune at runtime through a REST API, with the initial settings coming from config files.

The producer creates Ed25519 key pairs and publishes the public keys to one Kafka topic. It also generates random payloads, signs them with a randomly chosen key, and publishes the signed messages to a second topic. The consumer reads both topics, keeps the public keys in memory, and verifies the signature of every signed message.

Because the two topics are independent, a signed message can reach the consumer **before** the public key it needs. That is the situation this environment exists to reproduce, and it is why the consumer has a dead letter queue (DLQ), described below.

## Architecture

```
            POST /keys                          POST /generation
                |                                      |
                v                                      v
        +---------------+   public keys topic   +--------------+
        |   producer    | --------------------> |              |
        | (N workers)   |   signed msgs topic   |    Kafka     |
        |               | --------------------> |              |
        +---------------+                       +------+-------+
                                                       |
                                                       v
                                               +---------------+      unknown key
                                               |   consumer    | -------------------+
                                               | (N workers)   |                    v
                                               +---------------+              +----------+
                                                       ^                      | Postgres |
                                                       |                      |  (DLQ)   |
                                            POST /consumption                 +----------+
```

## Running

Requirements: Docker with Compose, and [Task](https://taskfile.dev) (optional, it only wraps the commands below).

```bash
task up      # build the images and start everything
task test    # run the Go tests with the race detector
task down    # stop everything
```

Without Task:

```bash
docker compose up --build -d
go test -race ./...
docker compose down
```

### Ports

All ports are bound to localhost only.

| Service    | URL                     | Purpose                          |
|------------|-------------------------|----------------------------------|
| producer   | http://127.0.0.1:28080  | producer REST API                |
| consumer   | http://127.0.0.1:28081  | consumer REST API                |
| kafka-ui   | http://127.0.0.1:28082  | read-only view of topics         |
| postgres   | 127.0.0.1:5432          | DLQ storage (`signed_messages`)  |

Compose starts Kafka and Postgres first and waits for their health checks before starting the services.

## Configuration

Both services read a YAML config.

**Producer**

```yaml
log_level: "DEBUG"
api_server:
  address: ":8080"
  timeout: "10s"
message_broker_seeds: ["kafka:9092"]
```

**Consumer**

```yaml
log_level: "DEBUG"
db_address: "postgres://postgres:password@postgres:5432/signed_messages?sslmode=disable"
api_server:
  address: ":8080"
  timeout: "10s"
message_broker_seeds: ["kafka:9092"]
```

Both services start **idle**. The producer generates nothing and the consumer consumes nothing until you start them through the REST API.


Worker counts, intervals and buffer sizes are not in the configs. You pass them in the REST API requests, so you can restart a service with different values without redeploying.

## REST API

### Producer (`:28080`)

Create a new key pair and publish its public key:

```bash
curl -X POST http://127.0.0.1:28080/keys
```

Returns `201` with the new public key:

```json
{"ID": 0, "Key": "..."}
```

List all public keys:

```bash
curl http://127.0.0.1:28080/keys
```

Start generating signed messages. `interval` is a Go duration (`500ms`, `0.5s`, `2s`), and each of the `workersCount` workers publishes one message per tick:

```bash
curl -X POST http://127.0.0.1:28080/generation \
  -d '{"workersCount": 3, "interval": "500ms"}'
```

Returns `204`. Starting while already running returns `400`.

Stop generating:

```bash
curl -X DELETE http://127.0.0.1:28080/generation
```

Signing needs at least one key, so create one with `POST /keys` first. Without keys, the workers tick but publish nothing.

### Consumer (`:28081`)

Start consuming and verifying:

```bash
curl -X POST http://127.0.0.1:28081/consumption \
  -d '{"workersCount": 5, "publicKeyBufferSize": 10, "signedMessageBufferSize": 10}'
```

`publicKeyBufferSize` is the buffer of the public keys channel, `signedMessageBufferSize` is how many signed messages are read and verified per batch (it is also the DLQ retry batch size), and `workersCount` is the number of verification workers (it is also the number of DLQ workers). All three must be greater than zero. Returns `204`. Starting while already running returns `400`.

Stop consuming:

```bash
curl -X DELETE http://127.0.0.1:28081/consumption
```

### Example session

```bash
# 1. start the consumer
curl -X POST http://127.0.0.1:28081/consumption \
  -d '{"workersCount": 2, "publicKeyBufferSize": 10, "signedMessageBufferSize": 10}'

# 2. create a key, then start generating
curl -X POST http://127.0.0.1:28080/keys
curl -X POST http://127.0.0.1:28080/generation \
  -d '{"workersCount": 2, "interval": "200ms"}'

# 3. watch the topics in kafka-ui at http://127.0.0.1:28082

# 4. stop everything
curl -X DELETE http://127.0.0.1:28080/generation
curl -X DELETE http://127.0.0.1:28081/consumption
```

To provoke the DLQ, stop the consumer, create a new key, generate messages for a while, then start the consumer. Depending on how far the consumer has read, messages signed with a key it has not seen yet will be sent to the DLQ.

## How the consumer works

The consumer runs three parts together. If one of them exits, the other two are cancelled and the service shuts down.

1. **Public keys reader.** Receives public keys from Kafka and stores them in memory, keyed by key ID.
2. **Signed messages reader.** Reads a batch of signed messages, verifies the batch with `workers_count` workers, then commits the batch to Kafka.
3. **DLQ processor.** Retries messages that previously failed (see below).

### Dead letter queue (DLQ)

A message that cannot be verified because its **public key is not known yet** is written to the DLQ table in Postgres instead of being lost. Each verification worker collects its own failed messages from the batch and inserts them with one call, and a worker with no failures does not call the database. After that the batch is committed to Kafka, so the offset moves on.

The DLQ processor runs `workers_count` workers. Each worker:

- polls the DLQ every **5 seconds**,
- takes a batch of up to `signed_message_buffer_size` rows,
- checks each message against the keys known by now,
- reports the IDs of the messages that verified successfully back to the storage.

Messages whose key is still unknown stay in the DLQ and are tried again on a later poll.

Only the unknown-key case goes to the DLQ. A message with an **invalid signature**, or one where the verification itself returned an error, is logged and dropped, because a retry would not change the result. The batch is still committed.

## Tests

```bash
task test
```

The producer and consumer services are tested with in-memory fakes for Kafka, the crypto provider and the DLQ storage, so unit tests need no running containers. Run them with `-race`, since both services are concurrent.