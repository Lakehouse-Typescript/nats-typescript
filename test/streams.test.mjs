import test from "node:test";
import { readFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { headers } from "@nats-io/transport-node";
import { jetstreamManager, jetstream } from "@nats-io/jetstream";
import { directory, server } from "./helpers.mjs";
import { createNatsServer } from "nats-typescript";

async function setup(t, opts = {}) {
  const s = await server(t, opts);
  const nc = await s.client();
  const mgr = await jetstreamManager(nc);
  return { ...s, nc, mgr, js: jetstream(nc), streams: mgr.streams };
}
test("stream discovery, update, overlap checks, delete and API error isolation", async (t) => {
  const { mgr, nc, streams } = await setup(t);
  const config = { name: "ORDERS", subjects: ["orders.*", "cancellations.>"] };
  const created = await streams.add(config);
  assert.equal(created.config.storage, "file");
  assert.equal((await streams.add(config)).created, created.created);
  await assert.rejects(
    streams.add({ ...config, max_msgs: 12 }),
    /already in use/i,
  );
  await assert.rejects(
    streams.add({ name: "OTHER", subjects: ["orders.>"] }),
    /overlap/,
  );
  await assert.rejects(
    streams.add({ name: "OTHER", subjects: ["oops..here"] }),
    /invalid/,
  );
  await assert.rejects(
    streams.add({ name: "OTHER", num_replicas: 3 }),
    /replicas/,
  );
  const invalid = await nc.request("$JS.API.STREAM.CREATE.BAD", "{");
  assert.equal(invalid.json().error.err_code, 10025);
  assert.equal(await streams.find("orders.made"), "ORDERS");
  assert.deepEqual(await streams.names().next(), ["ORDERS"]);
  assert.equal((await streams.list().next())[0].config.name, "ORDERS");
  const updated = await streams.update("ORDERS", {
    max_msgs: 3,
    metadata: { type: "work" },
  });
  assert.equal(updated.config.max_msgs, 3);
  assert.equal(updated.config.metadata.type, "work");
  assert.equal((await mgr.getAccountInfo()).streams, 1);
  assert.equal(await streams.delete("ORDERS"), true);
  await assert.rejects(streams.info("ORDERS"), /stream not found/);
});
test("optimistic concurrency, duplicate window, binary data and direct reads", async (t) => {
  const { js, streams } = await setup(t);
  await streams.add({ name: "S", subjects: ["tick.*"], allow_direct: true });
  const h = headers();
  h.append("Color", "blue");
  h.append("Color", "green");
  const binary = Uint8Array.of(0, 1, 2, 13, 10, 255);
  const ack = await js.publish("tick.a", binary, {
    headers: h,
    msgID: "a",
    expect: { lastSequence: 0, streamName: "S" },
  });
  assert.equal(ack.seq, 1);
  assert.equal(
    (await js.publish("tick.a", "second", { msgID: "a" })).duplicate,
    true,
  );
  await assert.rejects(
    js.publish("tick.a", "bad", { expect: { lastSequence: 0 } }),
    /wrong last sequence/,
  );
  await assert.rejects(
    js.publish("tick.a", "bad", { expect: { lastMsgID: "unknown" } }),
    /wrong last msg/i,
  );
  const winners = await Promise.allSettled(
    Array.from({ length: 10 }, (_, i) =>
      js.publish("tick.b", String(i), { expect: { lastSubjectSequence: 0 } }),
    ),
  );
  assert.equal(winners.filter((r) => r.status === "fulfilled").length, 1);
  const stored = await streams.getMessage("S", { last_by_subj: "tick.a" });
  assert.deepEqual([...stored.data], [...binary]);
  assert.deepEqual(stored.header.values("Color"), ["blue", "green"]);
  const manager = await js.jetstreamManager();
  const direct = await manager.direct.getMessage("S", { seq: 1 });
  assert.equal(direct.subject, "tick.a");
  assert.equal(direct.seq, 1);
  assert.deepEqual([...direct.data], [...binary]);
  assert.equal(
    (await manager.direct.getMessage("S", { last_by_subj: "tick.b" })).seq,
    2,
  );
  assert.equal(await manager.direct.getMessage("S", { seq: 333 }), null);
  assert.equal(
    (await streams.getMessage("S", { seq: 1, next_by_subj: "tick.b" })).seq,
    2,
  );
  assert.equal((await streams.info("S")).state.messages, 2);
});
test("count, per-subject, age, byte limits, discard-new and protected streams", async (t) => {
  const { js, streams } = await setup(t);
  await streams.add({
    name: "S",
    subjects: ["s.*"],
    max_msgs: 3,
    max_msgs_per_subject: 2,
    first_seq: 10,
  });
  for (const key of ["a", "a", "a", "b", "c"])
    await js.publish("s." + key, key);
  const { state } = await streams.info("S", { subjects_filter: "s.*" });
  assert.deepEqual(
    [state.first_seq, state.last_seq, state.messages],
    [12, 14, 3],
  );
  assert.deepEqual(state.subjects, { "s.a": 1, "s.b": 1, "s.c": 1 });
  await streams.update("S", {
    max_msgs: 1,
    discard: "new",
    deny_delete: true,
    deny_purge: true,
  });
  await assert.rejects(js.publish("s.c", "too many"), /max/i);
  assert.equal((await streams.info("S")).state.last_seq, 14);
  await assert.rejects(streams.purge("S"), /purge/);
  await assert.rejects(streams.deleteMessage("S", 14), /delete/);
  await streams.add({ name: "TTL", max_age: 60e6, duplicate_window: 50e6 });
  await js.publish("TTL", "x", { msgID: "reused" });
  await sleep(90);
  assert.equal((await streams.info("TTL")).state.messages, 0);
  assert.equal((await js.publish("TTL", "x", { msgID: "reused" })).seq, 2);
  await streams.add({ name: "B", max_bytes: 40, max_msg_size: 9 });
  await js.publish("B", "123456789");
  await js.publish("B", "x");
  assert.equal((await streams.info("B")).state.first_seq, 2);
  await assert.rejects(js.publish("B", "1234567890"), /size/);
});
test("delete, rollup, filtered purge and full purge preserve monotonic sequence numbers", async (t) => {
  const { js, streams } = await setup(t);
  await streams.add({
    name: "LOG",
    subjects: ["log.*"],
    allow_rollup_hdrs: true,
  });
  for (const key of ["a", "a", "b", "b", "b"])
    await js.publish("log." + key, key);
  const h = headers();
  h.set("Nats-Rollup", "sub");
  await js.publish("log.a", "latest", { headers: h });
  assert.equal((await streams.info("LOG")).state.messages, 4);
  assert.ok(await streams.deleteMessage("LOG", 4));
  assert.deepEqual(
    (await streams.info("LOG", { deleted_details: true })).state.deleted,
    [4],
  );
  assert.equal(
    (await streams.purge("LOG", { filter: "log.b", keep: 1 })).purged,
    1,
  );
  assert.equal((await streams.purge("LOG", { seq: 6 })).purged, 1);
  assert.equal((await streams.purge("LOG")).purged, 1);
  assert.equal((await streams.info("LOG")).state.first_seq, 7);
  assert.equal((await js.publish("log.a", "again")).seq, 7);
});
test("a restart retains file streams, sequence and duplicate metadata and clears memory streams", async (t) => {
  const dataDirectory = await directory(t);
  const a = await setup(t, { dataDirectory });
  await a.streams.add({ name: "FILE" });
  await a.streams.add({ name: "MEM", storage: "memory" });
  await a.js.publish("FILE", "survives", { msgID: "key" });
  const marker = "volatile-" + crypto.randomUUID();
  await a.js.publish("MEM", marker);
  await a.mgr.consumers.add("MEM", {
    durable_name: "ephemeraldata",
    ack_policy: "explicit",
  });
  const worker = await a.js.consumers.get("MEM", "ephemeraldata");
  const msg = await worker.next({ expires: 2000 });
  assert.equal(msg.string(), marker);
  await msg.ackAck();
  assert.equal((await worker.info()).ack_floor.stream_seq, 1);
  for (const name of await readdir(dataDirectory))
    assert.ok(!(await readFile(join(dataDirectory, name))).includes(marker));
  const other = createNatsServer({ port: 0, dataDirectory });
  await assert.rejects(other.listen(), /locked/);
  await a.close();
  const b = await setup(t, { dataDirectory });
  assert.deepEqual(await b.streams.names().next(), ["FILE"]);
  assert.equal(
    (await b.js.publish("FILE", "twice", { msgID: "key" })).duplicate,
    true,
  );
  assert.equal(
    (await b.streams.getMessage("FILE", { seq: 1 })).string(),
    "survives",
  );
  assert.equal((await b.js.publish("FILE", "next")).seq, 2);
});
test("per-subject discard preserves the first value and keeps other keys writable", async (t) => {
  const { streams, js } = await setup(t);
  await assert.rejects(
    streams.add({ name: "S", discard_new_per_subject: true }),
    /per-subject/,
  );
  await streams.add({
    name: "S",
    subjects: ["item.*"],
    discard: "new",
    discard_new_per_subject: true,
    max_msgs_per_subject: 1,
  });
  await js.publish("item.first", "original");
  await assert.rejects(js.publish("item.first", "replacement"), /per subject/);
  assert.equal((await js.publish("item.other", "different")).seq, 2);
  assert.equal(
    (await streams.getMessage("S", { last_by_subj: "item.first" })).string(),
    "original",
  );
});
