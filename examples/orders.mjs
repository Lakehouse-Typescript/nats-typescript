// Run `npm run demo` from the repository root.

import { connect } from "@nats-io/transport-node";
import { AckPolicy, jetstream, jetstreamManager } from "@nats-io/jetstream";
import { createNatsServer } from "nats-typescript";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";

const dataDirectory = await mkdtemp(join(tmpdir(), "orders-"));
async function start() {
  const server = createNatsServer({ port: 0, dataDirectory });
  const { port } = await server.listen();
  try {
    const nc = await connect({
      servers: "127.0.0.1:" + port,
      reconnect: false,
    });
    return {
      nc,
      close: async () => {
        await nc.close();
        await server.close();
      },
    };
  } catch (error) {
    await server.close();
    throw error;
  }
}

try {
  const publisher = await start();
  try {
    const manager = await jetstreamManager(publisher.nc);
    await manager.streams.add({ name: "ORDERS", subjects: ["orders.*"] });
    await manager.consumers.add("ORDERS", {
      durable_name: "warehouse",
      ack_policy: AckPolicy.Explicit,
    });
    const js = jetstream(publisher.nc);
    for (const id of [41, 42]) {
      const ack = await js.publish("orders.created", JSON.stringify({ id }), {
        msgID: "order-" + id,
      });
      console.log("Stored", ack.stream, ack.seq);
    }
  } finally {
    await publisher.close();
  }

  const worker = await start();
  try {
    const consumer = await jetstream(worker.nc).consumers.get(
      "ORDERS",
      "warehouse",
    );
    for await (const msg of await consumer.fetch({
      max_messages: 2,
      expires: 2000,
    })) {
      console.log("Received", msg.subject, msg.json());
      await msg.ackAck();
    }
    console.log(
      "Acknowledged through sequence",
      (await consumer.info()).ack_floor.stream_seq,
    );
  } finally {
    await worker.close();
  }
} finally {
  await rm(dataDirectory, { recursive: true, force: true });
}
