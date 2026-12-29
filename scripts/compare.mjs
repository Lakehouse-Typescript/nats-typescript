import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connect } from "@nats-io/transport-node";
import { jetstreamManager, jetstream } from "@nats-io/jetstream";
import { ports, eventually } from "../test/helpers.mjs";
import { createNatsServer } from "nats-typescript";
import assert from "node:assert/strict";

const upstream = process.env.NATS_SERVER ?? "nats-server";
const data = await mkdtemp(join(tmpdir(), "nats-reference-"));
const [port] = await ports(1);
const child = spawn(
  upstream,
  ["-a", "127.0.0.1", "-p", String(port), "-js", "-sd", data],
  { stdio: ["ignore", "ignore", "pipe"] },
);
let failure;
child.on("error", (err) => {
  failure = err;
});
child.stderr.on("data", () => {});
const server = createNatsServer({ port: 0, dataDirectory: ":memory:" });
try {
  const addr = await server.listen();
  const result = [];
  for (const p of [port, addr.port]) {
    const nc = await eventually(async () => {
      if (failure) throw failure;
      return await connect({ servers: "127.0.0.1:" + p, reconnect: false });
    });
    try {
      const jsm = await jetstreamManager(nc);
      const js = jetstream(nc);
      await jsm.streams.add({ name: "S", subjects: ["events.>"] });
      await jsm.consumers.add("S", {
        durable_name: "orders",
        filter_subject: "events.eu.*",
        ack_wait: 2e9,
        max_ack_pending: 2,
        ack_policy: "explicit",
      });
      const c = await js.consumers.get("S", "orders");
      const outcomes = [];
      for (const x of ["us.order", "eu.first", "eu.second", "eu.third"]) {
        const ack = await js.publish("events." + x, x);
        outcomes.push(ack.seq);
      }
      const read = async () => {
        const m = await c.next({ expires: 1500 });
        outcomes.push([
          m.seq,
          m.info.deliverySequence,
          m.info.deliveryCount,
          m.info.pending,
        ]);
        return m;
      };
      const state = async () => {
        const v = await c.info();
        outcomes.push([
          v.num_pending,
          v.num_ack_pending,
          v.delivered.consumer_seq,
          v.delivered.stream_seq,
          v.ack_floor.consumer_seq,
          v.ack_floor.stream_seq,
        ]);
      };
      const one = await read(),
        two = await read();
      await two.ackAck();
      await state();
      one.nak(150);
      await nc.flush();
      const three = await read(),
        again = await read();
      await three.ackAck();
      await state();
      await again.ackAck();
      await state();
      const info = await jsm.streams.info("S");
      outcomes.push([
        info.state.bytes,
        info.state.first_seq,
        info.state.last_seq,
      ]);
      console.log(nc.info.version, JSON.stringify(outcomes));
      result.push(outcomes);
    } finally {
      await nc.close();
    }
  }
  assert.deepEqual(result[1], result[0]);
} finally {
  if (child.pid && child.exitCode === null) {
    const exit = once(child, "exit");
    child.kill();
    await exit;
  }
  await server.close();
  await rm(data, { force: true, recursive: true });
}
