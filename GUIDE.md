# Running nats-typescript

[Project overview](README.md) · [Quick start](README.md#try-it-locally) · [CLI](README.md#command-line)

[Choosing a server](#choosing-a-server) · [Core messaging](#core-messaging) · [JetStream operations](#jetstream-operations) · [A three-member cluster](#a-three-member-cluster) · [Verification](#verification)

## Choosing a server

Use `createNatsServer(options)` for an embedded instance. `new NatsServer(options)` exposes the same API. The CLI reads a JSON file with matching keys through `--config`. Command-line switches override file values. The token environment variables override both.

| Option | CLI or environment | Default and purpose |
| --- | --- | --- |
| `host` | `-a`, `--host` | `127.0.0.1` for standalone servers |
| `port` | `-p`, `--port` | `4222`. Use `0` for a free port on a standalone server |
| `name` | `--name` | `nats-typescript` or the local member ID |
| `dataDirectory` | `-sd`, `--store-dir` | `./nats-data`. Use `:memory:` for a temporary standalone instance |
| `jetstream` | `-js`, `--jetstream`, `--no-jetstream` | `true`. Core-only mode runs with `false` |
| `token` | `NATS_TOKEN` | Optional shared client token |
| `maxPayload` | `--max-payload` | 1 MiB per message including headers, configurable up to 64 MiB |
| `maxControlLine` | JSON | 4096 bytes for command text |
| `maxPendingBytes` | JSON | 64 MiB of queued output per connection. The server closes slow connections at the limit |
| `maxSubscriptions` | JSON | 65536 per connection |
| `pingIntervalMs` | JSON | 120000 ms. Two outstanding pings trigger a stale connection check |
| `cluster` | JSON and `NATS_CLUSTER_TOKEN` | Fixed membership, configured below |
| `onError` | Embedded callback | Reports server and storage failures to standard error by default |
| Monitoring | `-m`, `--monitor` | Opt in with a loopback HTTP port |

`listen()` resolves with the bound address and port. In cluster mode, call `await server.waitForLeader()` after starting the members. It returns the leader ID and accepts a timeout in milliseconds. Read `server.status` for readiness, role and leader, plus term and log positions in a cluster. Read `server.stats` for traffic and active subscriptions. `close()` is idempotent. To reopen the same directory, construct a fresh server after it completes.

The CLI prints JSON lines with listener addresses. `GET /healthz` returns HTTP 200 when ready and 503 during an election. `GET /varz` adds local traffic counters. Forwarded traffic counts at the leader. SIGINT and SIGTERM close listeners and release storage.

## Core messaging

Subscribe to `orders.*` for one token after `orders` or `orders.>` for one or more tokens. A publication reaches every matching individual subscription and one matching member of each queue group. Queue delivery rotates among eligible subscribers. Request/reply uses the supplied reply subject. Clients negotiating headers and no-responders receive a 503 status for an unhandled request.

The TCP parser handles `INFO`, `CONNECT`, `SUB`, `UNSUB`, `PUB`, `HPUB`, `MSG`, `HMSG`, `PING`, `PONG`, `+OK` and `-ERR`. Clients may request verbose responses or disable echo. The package exports `validSubject(value, pattern)` and `matchesSubject(pattern, literal)` for local checks.

## JetStream operations

Use an official NATS client with the default `$JS.API` prefix. Durations in JSON use nanoseconds. The scheduler and stored timestamps use millisecond resolution.

| Resource | Supported operations |
| --- | --- |
| Account | `INFO` |
| Streams | `STREAM.CREATE`, `UPDATE`, `INFO`, `LIST`, `NAMES`, `DELETE`, `PURGE`, `MSG.GET`, `MSG.DELETE` |
| Direct reads | `DIRECT.GET` by sequence, next matching subject or last matching subject with `allow_direct` |
| Consumers | `CONSUMER.CREATE`, `DURABLE.CREATE`, `INFO`, `LIST`, `NAMES`, `DELETE`, `PAUSE`, `MSG.NEXT` |
| Acknowledgments | `+ACK`, confirmed ack, `-NAK` with optional delay, `+WPI`, `+TERM`, `+NXT` |

### Streams and persistence

A new stream defaults to its name as the subject, file storage, limits retention and discard-old. Stream subject sets are disjoint. Use `max_msgs`, `max_msgs_per_subject`, `max_bytes`, `max_msg_size` and `max_age` to bound storage. Discard-new rejects publications that exceed the stream count or byte limit. Interest retention frees each message when all interested consumers finish. Work-queue retention uses disjoint explicit-ack consumers and frees work on acknowledgment.

The server opens `jetstream.sqlite` exclusively in each data directory. File storage uses SQLite WAL mode with full synchronization. A standalone memory stream uses its own in-memory store and lasts for the server lifetime. Keep the data directory and its SQLite sidecar files together. For a cold backup, close the server and copy the directory as a unit. Restore a cluster member with the same identity and membership.

Use `Nats-Msg-Id` to retry a publication within its duplicate window. The default window is two minutes, capped by stream age. A retry returns the previous sequence. `Nats-Expected-Stream`, `Nats-Expected-Last-Sequence`, `Nats-Expected-Last-Subject-Sequence` and `Nats-Expected-Last-Msg-Id` support conditional writes. With `allow_rollup_hdrs`, `Nats-Rollup` accepts `sub` or `all`. Purge and delete preserve the published sequence high-water mark.

### Durable delivery

Give the consumer a stable `durable_name`. The default explicit acknowledgment policy uses a 30-second wait. The server records a claim before delivery and advances the acknowledgment floor through contiguous completed work. Pending claims survive a restart. A worker can extend its deadline, request a delayed retry or terminate delivery. Configure `backoff`, `max_deliver` and `max_ack_pending` to control retries and concurrency.

Use one or multiple subject filters. Choose a starting position with `all`, `new`, `last`, `last_per_subject`, `by_start_sequence` or `by_start_time`. Replay is instant. Pull consumers support batches, expiration, no-wait requests, byte budgets and idle heartbeats. Push consumers start when a subscriber binds to the delivery subject. They support queue delivery, idle heartbeats and flow control.

Use idempotent handlers for at-least-once processing. Confirm a completed operation with `ackAck()` in JavaScript or `DoubleAck()` in Go. Live subscriptions and outstanding pull requests belong to the connection. Reconnect and issue fresh pulls after a leadership change.

## A three-member cluster

Run `npm run demo:cluster` for a temporary setup. The example uses client ports 14222 through 14224 and peer ports 14232 through 14234. Set `BASE_PORT` to change the range.

For a persistent cluster, build once and save the following as `east.json`.

```json
{
  "dataDirectory": "./nats-data/east",
  "cluster": {
    "name": "orders",
    "id": "east",
    "members": [
      { "id": "east", "client": "127.0.0.1:4222", "peer": "127.0.0.1:6222" },
      { "id": "central", "client": "127.0.0.1:4223", "peer": "127.0.0.1:6223" },
      { "id": "west", "client": "127.0.0.1:4224", "peer": "127.0.0.1:6224" }
    ]
  }
}
```

Create `central.json` and `west.json` from the same configuration, changing only `cluster.id` and `dataDirectory` to the corresponding member. Set the same `NATS_CLUSTER_TOKEN` in each process. Run each command in its own terminal.

```sh
node dist/cli.js -c east.json    -m 8222
node dist/cli.js -c central.json -m 8223
node dist/cli.js -c west.json    -m 8224
```

Set `NATS_TOKEN` consistently to enable client authentication. Client and peer transports use plaintext TCP. Bind to loopback or a private network, and use an encrypted network tunnel across trust boundaries. Every authenticated client shares one account and its subjects. Allow access to peer ports only for cluster members.

### Replication model

The cluster uses one fixed Raft group of three or five members. A three-member group requires two votes and a five-member group requires three. All members replicate the complete file-backed state. Set `num_replicas` to the member count or omit it. The private peer protocol connects servers running this implementation. Use the standard NATS client protocol on client ports.

Every member accepts client connections and advertises all client addresses. Followers forward TCP connections to the elected leader. The leader owns routing and durable delivery. Client traffic resumes after a majority elects a leader and commits an entry in its term. Use the client's reconnect support to restore subscriptions. Core traffic follows the same leader availability as JetStream.

The leader stages a transaction, persists its SQLite patchset in the log, and waits for durable replication to a majority before applying it and acknowledging the request. Each member updates the applied log index and application state atomically. Fresh majority contact gates read replies. A timeout leaves the publication outcome uncertain. Retry with the original message ID.

A member catching up replays log entries. Beyond the retained prefix it installs a checkpoint in chunks, swaps application state in one transaction and resumes log replication. The default `retainEntries` is 4096. Compaction runs at twice that count. Provide room for the stream database, WAL, retained log and temporary checkpoint files. Membership and addresses form the persistent cluster identity.

## Verification

| Command | Check |
| --- | --- |
| `npm test` | Strict TypeScript build, TCP framing, official JavaScript clients, restart and multi-process failover |
| `npm run test:stress -- 10000` | File-backed publish, filtered fetch, payload order, pending count and acknowledgment floor |
| `npm run test:package` | Offline tarball installation in a temporary project, public types, CLI and monitoring |
| `npm run test:go` | Official Go client with a temporary Go module and access to the Go module proxy |
| `NATS_SERVER=/path/to/nats-server npm run test:reference` | Identical publish, retry and acknowledgment sequence against both servers |

The compatibility checks use external software for verification. The server itself runs in Node.js with built-in SQLite.

