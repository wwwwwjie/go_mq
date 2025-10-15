## go_mq - Minimal Kafka-like Message Queue (Single Node)

Features:
- Append-only file-backed log per topic (single partition)
- HTTP API to create topics, produce, and consume
- Simple offset-based consumption

### Run

```bash
go run ./cmd/server --port '8080' --role 'leader'
```

Server listens on `:8080`.

### API

- Create topic

```bash
curl -X POST localhost:8080/topics -H 'content-type: application/json' -d '{"name":"test"}'
```

- Produce

```bash
curl -X POST localhost:8080/produce -H 'content-type: application/json' -d '{"topic":"test","message":"hello"}'
```

Response: `{ "offset": 0 }`

- Consume

```bash
curl "localhost:8080/consume?topic=test&offset=0&max=10"
```

Response:

```json
{ "messages": ["hello"], "next_offset": 1 }
```

### Notes
- This is an educational, minimal implementation. No replication, compaction, ACLs, or batching.
- Log format: big-endian `uint32` length prefix + bytes.


