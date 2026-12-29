import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { connect } from "@nats-io/transport-node";
import { jetstreamManager, jetstream } from "@nats-io/jetstream";
import { createNatsServer } from "nats-typescript";

const count = Number(process.argv[2] ?? 5000);
const dir = await mkdtemp(join(tmpdir(), "nats-load-"));
const server = createNatsServer({ dataDirectory: dir, port: 0 });
const connections = [];
try {
  const { port } = await server.listen();
  for (let i = 0; i < 2; i++)
    connections.push(
      await connect({ servers: "127.0.0.1:" + port, reconnect: false }),
    );
  const [producer, worker] = connections;
  const mgr = await jetstreamManager(worker);
  await mgr.streams.add({ name: "JOBS", subjects: ["jobs.>"] });
  const start = performance.now();
  for (let i = 1; i <= count; i++)
    producer.publish("jobs." + (i % 16), String(i));
  await producer.flush();
  const ready = performance.now();
  assert.equal((await mgr.streams.info("JOBS")).state.messages, count);
  await mgr.consumers.add("JOBS", {
    durable_name: "worker",
    filter_subject: "jobs.*",
    ack_policy: "explicit",
    ack_wait: 60e9,
  });
  const c = await jetstream(worker).consumers.get("JOBS", "worker");
  let delivered = 0;
  const consume = performance.now();
  for await (const msg of await c.fetch({
    max_messages: count,
    expires: 60000,
  })) {
    assert.equal(msg.seq, ++delivered);
    assert.equal(Number(msg.string()), delivered);
    assert.equal(msg.info.pending, count - delivered);
    msg.ack();
  }
  await worker.flush();
  const done = performance.now();
  assert.equal(delivered, count);
  const info = await c.info();
  assert.equal(info.ack_floor.stream_seq, count);
  assert.equal(info.num_ack_pending, 0);
  console.log({
    count,
    storeMs: Math.round(ready - start),
    deliverAndAckMs: Math.round(done - consume),
    rssMiB: Math.round(process.memoryUsage().rss / 1048576),
  });
} finally {
  for (const nc of connections) await nc.close();
  await server.close();
  await rm(dir, { recursive: true, force: true });
}
