# NATS TypeScript - Run a message broker with durable JetStream consumers

Run a NATS-compatible TCP server in Node.js. Publish to subjects, distribute work across queue subscribers, and keep JetStream messages and consumer progress through restarts.

Node.js 22.15+ · ESM · Zero runtime npm dependencies · [Quick start](#try-it-locally) · [Install from source](#install-from-source) · [CLI](#command-line) · [Operations guide](https://github.com/Lakehouse-Typescript/nats-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Try it locally

Run these commands from the repository root.

```sh
npm ci
npm run demo
```

The [orders demo](examples/orders.mjs) creates a file stream and a durable pull consumer, publishes two orders, restarts the server, and confirms both deliveries. The last line reads `Acknowledged through sequence 2`.

```sh
npm run demo:cluster
```

The [cluster demo](examples/cluster.mjs) starts three independent processes, commits an order, stops the leader, and reads the order from the newly elected leader. Both demos clean up their temporary data directories.

## Run a server

```sh
npm run build
node dist/cli.js --port 4222 --store-dir ./nats-data --monitor 8222
```

Connect a NATS client to `nats://127.0.0.1:4222`. Open [health](http://127.0.0.1:8222/healthz) or [statistics](http://127.0.0.1:8222/varz) on the same host. Press Ctrl+C to close the listener and database.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `nats-typescript`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

From the repository root, install the local server and the official JavaScript clients in a temporary app. Run the orders demo from the installed package.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz @nats-io/transport-node @nats-io/jetstream
(cd "$app" && node node_modules/nats-typescript/examples/orders.mjs)
```

After the restart, the consumer receives orders `41` and `42` and prints `Acknowledged through sequence 2`.

## Embed it

```js
import { createNatsServer } from "nats-typescript";
import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";

const server = createNatsServer({ port: 0, dataDirectory: "./nats-data" });
const { port } = await server.listen();
let nc;
try {
  nc = await connect({ servers: "127.0.0.1:" + port });
  const manager = await jetstreamManager(nc);
  await manager.streams.add({ name: "ORDERS", subjects: ["orders.*"] });
  await manager.consumers.add("ORDERS", {
    durable_name: "warehouse",
    ack_policy: "explicit",
  });

  const js = jetstream(nc);
  const id = crypto.randomUUID();
  await js.publish("orders.created", JSON.stringify({ id }), { msgID: id });
  const consumer = await js.consumers.get("ORDERS", "warehouse");
  const order = await consumer.next({ expires: 2000 });
  if (order) {
    console.log(order.subject, order.json());
    await order.ackAck();
  }
} finally {
  await nc?.close();
  await server.close();
}
```

## What runs today

| Area | Behavior |
| --- | --- |
| Core NATS | TCP, binary messages and headers, wildcard subscriptions, queue groups, request/reply, automatic unsubscribe, ping and pong, optional token authentication |
| Streams | SQLite file storage, in-memory storage, retention by limits, interest or work queue, conditional writes, duplicate suppression, rollups, direct reads, purge and delete |
| Consumers | Durable pull and push, filters, ordered delivery, batching, waiting pulls, heartbeats, push flow control, acknowledgment policies, delayed retries and pause |
| Replication | Fixed groups of three or five processes, durable votes, majority commits, leader election, client reconnects, log compaction and snapshot catch-up |

The server implements the [NATS client protocol](https://docs.nats.io/reference/protocols/client) and the [JetStream API](https://docs.nats.io/reference/jetstream/api/) operations listed in the [guide](GUIDE.md). A cluster uses one Raft group shared by its streams and consumers. Use this package on every member and place the client and peer ports on a trusted network.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `nats-typescript`.

For a short-lived Core NATS server, run `node dist/cli.js --port 0 --no-jetstream`. Use the assigned port for your client. For the restart exercise, keep JetStream enabled and reuse the store directory.

## Development

```sh
npm test
npm run test:package
npm run test:stress -- 10000
```

Optional compatibility checks use the official Go client and an upstream server binary. See [verification](GUIDE.md#verification) for setup.
