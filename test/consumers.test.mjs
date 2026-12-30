import test from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { createInbox, headers } from "@nats-io/transport-node";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { server, directory, eventually } from "./helpers.mjs";
import { Storage } from "../dist/storage.js";

async function setup(t, config = {}, options = {}) {
  const srv = await server(t, options);
  const nc = await srv.client();
  const mgr = await jetstreamManager(nc),
    js = jetstream(nc);
  await mgr.streams.add({ name: "S", subjects: ["events.>"], ...config });
  async function add(name, cfg = {}) {
    await mgr.consumers.add("S", {
      durable_name: name,
      ack_policy: "explicit",
      ...cfg,
    });
    return js.consumers.get("S", name);
  }
  const publish = async (...keys) => {
    for (const k of keys) await js.publish("events." + k, k);
  };
  const request = (name, opts) =>
    nc.request("$JS.API.CONSUMER.MSG.NEXT.S." + name, JSON.stringify(opts), {
      timeout: 1500,
      noMux: true,
    });
  return { ...srv, nc, mgr, js, add, publish, request };
}
async function batch(c, count) {
  const msgs = [];
  for await (const m of await c.fetch({ max_messages: count, expires: 1000 }))
    msgs.push(m);
  return msgs;
}
test("paged filtered replay counts a stable backlog once and tracks stream changes", async (t) => {
  const { nc, add, mgr, publish } = await setup(t);
  for (let i = 0; i < 600; i++) {
    nc.publish(i % 3 === 0 ? "events.west.a" : "events.east.a", String(i));
  }
  await nc.flush();
  const c = await add("pages", { filter_subject: "events.east.*" });
  const counts = t.mock.method(Storage.prototype, "value");
  async function read(count, pending) {
    const rows = await batch(c, count);
    assert.equal(rows.length, count);
    for (const [i, row] of rows.entries()) {
      assert.equal(row.info.pending, pending - i - 1);
      row.ack();
    }
    await nc.flush();
  }
  await read(200, 400);
  await read(99, 200);
  const scans = counts.mock.calls.filter(({ arguments: [sql] }) =>
    sql.startsWith("SELECT count(*) FROM messages WHERE stream=? AND seq>?"),
  );
  assert.equal(scans.length, 1);
  await publish("west.b", "east.c");
  await read(1, 102);
  assert.ok(await mgr.streams.deleteMessage("S", 600));
  await read(1, 100);
  await mgr.consumers.update("S", "pages", { filter_subject: "events.west.*" });
  const pending = (await c.info()).num_pending;
  assert.equal(pending, 50);
  await read(pending, pending);
  assert.equal((await c.info()).num_pending, 0);
});
test("filtered durable claims survive restart, out-of-order acks and delayed redelivery", async (t) => {
  const dataDirectory = await directory(t);
  const a = await setup(t, {}, { dataDirectory });
  const cfg = {
    filter_subject: "events.eu.*",
    ack_wait: 2e9,
    max_ack_pending: 2,
  };
  const c = await a.add("orders", cfg);
  await a.publish("us.order", "eu.first", "eu.second", "eu.third");
  const [first, second] = await batch(c, 2);
  assert.deepEqual([first.seq, second.seq, first.info.pending], [2, 3, 2]);
  assert.equal(
    (await a.request("orders", { batch: 1, no_wait: true })).headers.code,
    404,
  );
  assert.ok(await second.ackAck());
  const before = await c.info();
  assert.equal(before.ack_floor.consumer_seq, 0);
  assert.equal(before.num_ack_pending, 1);
  first.nak(250);
  await a.nc.flush();
  await a.close();
  const b = await setup(t, {}, { dataDirectory });
  const restored = await b.js.consumers.get("S", "orders");
  assert.equal((await restored.info()).num_ack_pending, 1);
  const [third, again] = await batch(restored, 2);
  assert.equal(third.seq, 4);
  assert.equal(again.seq, 2);
  assert.equal(again.info.deliveryCount, 2);
  await third.ackAck();
  await again.ackAck();
  const info = await restored.info();
  assert.equal(info.num_ack_pending, 0);
  assert.equal(info.ack_floor.consumer_seq, 4);
  assert.equal(info.ack_floor.stream_seq, 4);
});
test("work-in-progress, retry backoff, maximum deliveries and terminal acks", async (t) => {
  const { add, publish, request, nc } = await setup(t);
  const c = await add("workers", {
    ack_wait: 160e6,
    max_deliver: 2,
    backoff: [160e6, 200e6],
  });
  await publish("a");
  const m = await c.next({ expires: 1000 });
  await sleep(95);
  m.working();
  await nc.flush();
  await sleep(90);
  assert.equal(
    (await request("workers", { no_wait: true, batch: 1 })).headers.code,
    404,
  );
  const retry = await c.next({ expires: 1000 });
  assert.equal(retry.info.deliveryCount, 2);
  retry.nak();
  await nc.flush();
  assert.equal(
    (await request("workers", { no_wait: true, batch: 1 })).headers.code,
    404,
  );
  assert.equal((await c.info()).num_ack_pending, 0);
  await publish("b");
  (await c.next({ expires: 1000 })).term("done");
  await nc.flush();
  assert.equal((await c.info()).num_ack_pending, 0);
});
test("waiting pull heartbeats, expiration, limits, deletion and wake on publication", async (t) => {
  const { add, publish, nc, mgr, request } = await setup(t);
  const c = await add("waiting", { max_batch: 2, max_waiting: 1 });
  assert.equal((await request("waiting", { batch: 3 })).headers.code, 409);
  const inbox = createInbox();
  const sub = nc.subscribe(inbox);
  const subject = "$JS.API.CONSUMER.MSG.NEXT.S.waiting";
  nc.publish(
    subject,
    JSON.stringify({ batch: 2, expires: 300e6, idle_heartbeat: 100e6 }),
    { reply: inbox },
  );
  await nc.flush();
  assert.equal((await request("waiting", { batch: 1 })).headers.code, 409);
  const result = [];
  for await (const m of sub) {
    result.push(m.headers?.code);
    if (m.headers?.code === 408) {
      assert.equal(m.headers.get("Nats-Pending-Messages"), "2");
      break;
    }
  }
  assert.ok(result.includes(100));
  const pulled = c.next({ expires: 1500 });
  await eventually(async () => (await c.info()).num_waiting === 1);
  await publish("later");
  const msg = await pulled;
  assert.equal(msg.string(), "later");
  await msg.ackAck();
  const pending = request("waiting", { batch: 1, expires: 2e9 });
  await eventually(async () => (await c.info()).num_waiting === 1);
  assert.ok(await mgr.consumers.delete("S", "waiting"));
  assert.equal((await pending).headers.code, 409);
});
test("last-per-subject, start sequence, multiple filters, headers-only, deliver new and ack all", async (t) => {
  const { add, publish, js, mgr } = await setup(t);
  await publish("a", "b", "a", "c");
  const last = await add("last", {
    deliver_policy: "last_per_subject",
    filter_subjects: ["events.a", "events.b"],
  });
  assert.deepEqual(
    (await batch(last, 2)).map((m) => m.seq),
    [2, 3],
  );
  const start = await add("start", {
    deliver_policy: "by_start_sequence",
    opt_start_seq: 2,
    headers_only: true,
    ack_policy: "all",
  });
  const msgs = await batch(start, 3);
  assert.deepEqual(
    msgs.map((m) => m.seq),
    [2, 3, 4],
  );
  assert.equal(msgs[0].data.length, 0);
  assert.equal(msgs[0].headers.get("Nats-Msg-Size"), "1");
  await msgs[2].ackAck();
  assert.equal((await start.info()).num_ack_pending, 0);
  const fresh = await add("fresh", {
    deliver_policy: "new",
    ack_policy: "none",
  });
  const h = headers();
  h.set("X-Key", "test");
  await js.publish("events.a", "fresh", { headers: h });
  const m = await fresh.next({ expires: 1000 });
  assert.equal(m.seq, 5);
  assert.equal(m.headers.get("X-Key"), "test");
  assert.equal((await fresh.info()).ack_floor.stream_seq, 5);
  assert.deepEqual(
    (await mgr.consumers.list("S").next()).map((x) => x.name),
    ["fresh", "last", "start"],
  );
});
test("interest retention waits for all matching consumers and releases on unsubscribe", async (t) => {
  const { mgr, add, publish } = await setup(t, { retention: "interest" });
  await publish("none");
  const count = async () => (await mgr.streams.info("S")).state.messages;
  assert.equal(await count(), 0);
  const a = await add("a");
  const b = await add("b", { filter_subject: "events.one" });
  await publish("one", "two");
  for (const m of await batch(a, 2)) await m.ackAck();
  assert.equal(await count(), 1);
  await (await b.next({ expires: 1000 })).ackAck();
  assert.equal(await count(), 0);
  await publish("one");
  await (await a.next({ expires: 1000 })).ackAck();
  assert.equal(await count(), 1);
  await mgr.consumers.delete("S", "b");
  assert.equal(await count(), 0);
});
test("workqueue enforces disjoint filters and splits a durable across workers", async (t) => {
  const { mgr, add, publish, client } = await setup(t, {
    retention: "workqueue",
  });
  const a = await add("worker", { filter_subject: "events.eu.*" });
  await assert.rejects(
    add("overlap", { filter_subject: "events.eu.>" }),
    /unique filters/,
  );
  await add("us", { filter_subject: "events.us.*" });
  const b = await jetstream(await client()).consumers.get("S", "worker");
  await publish("eu.1", "eu.2", "eu.3", "eu.4", "us.1");
  const groups = await Promise.all([batch(a, 2), batch(b, 2)]);
  assert.deepEqual(
    groups
      .flat()
      .map((m) => m.seq)
      .sort(),
    [1, 2, 3, 4],
  );
  for (const msg of groups.flat()) await msg.ackAck();
  assert.equal((await mgr.streams.info("S")).state.messages, 1);
});
test("durable push starts on interest, respects max pending and resumes after resubscribe", async (t) => {
  const { js, mgr, publish, nc } = await setup(t);
  await mgr.consumers.add("S", {
    durable_name: "push",
    deliver_subject: "out.push",
    max_ack_pending: 1,
    ack_policy: "explicit",
    idle_heartbeat: 100e6,
  });
  await publish("a", "b", "c");
  const consumer = await js.consumers.getPushConsumer("S", "push");
  assert.equal((await consumer.info()).delivered.consumer_seq, 0);
  const msgs = await consumer.consume();
  let first;
  for await (const m of msgs) {
    first = m;
    break;
  }
  assert.equal(first.seq, 1);
  await msgs.closed();
  await nc.flush();
  await first.ackAck();
  const next = await js.consumers.getPushConsumer("S", "push");
  const more = await next.consume();
  const seen = [];
  for await (const m of more) {
    seen.push(m.string());
    await m.ackAck();
    if (seen.length === 2) {
      more.stop();
      break;
    }
  }
  assert.deepEqual(seen, ["b", "c"]);
  assert.equal((await next.info()).ack_floor.stream_seq, 3);
});
test("ordered push handles flow-control replies and ordered pull starts with the latest per subject", async (t) => {
  const { nc, js } = await setup(t);
  const payload = new Uint8Array(20000);
  for (let i = 0; i < 12; i++) {
    payload[0] = i;
    nc.publish("events." + (i % 3), payload.slice());
  }
  await nc.flush();
  const ordered = await js.consumers.getPushConsumer("S");
  const messages = await ordered.consume();
  const received = [];
  for await (const m of messages) {
    received.push(m.data[0]);
    if (received.length === 12) break;
  }
  assert.deepEqual(
    received,
    Array.from({ length: 12 }, (_, i) => i),
  );
  const pull = await js.consumers.get("S", {
    deliver_policy: "last_per_subject",
  });
  assert.deepEqual(
    (await batch(pull, 3)).map((m) => m.seq),
    [10, 11, 12],
  );
});
test("update, pause, resume, byte budgets and guarded changes", async (t) => {
  const { add, publish, mgr, request } = await setup(t);
  await publish("a", "b", "c");
  const c = await add("single", { deliver_policy: "last" });
  const updated = await mgr.consumers.update("S", "single", {
    max_ack_pending: 1,
  });
  assert.equal(updated.config.max_ack_pending, 1);
  await assert.rejects(
    mgr.consumers.update("S", "single", { ack_policy: "none" }),
    /cannot be updated/,
  );
  const paused = await mgr.consumers.pause(
    "S",
    "single",
    new Date(Date.now() + 60000),
  );
  assert.equal(paused.paused, true);
  assert.equal(
    (await request("single", { batch: 1, no_wait: true })).headers.code,
    404,
  );
  assert.equal((await mgr.consumers.resume("S", "single")).paused, false);
  const small = await request("single", { batch: 1, max_bytes: 1 });
  assert.equal(small.headers.code, 409);
  assert.equal((await c.info()).delivered.consumer_seq, 0);
  const m = await c.next({ expires: 1500 });
  assert.equal(m.string(), "c");
  await m.ackAck();
  const start = await add("then", {
    deliver_policy: "by_start_time",
    opt_start_time: new Date(0).toISOString(),
  });
  assert.equal((await start.next({ expires: 1500 })).seq, 1);
});
test("a deleted consumer releases its waiting requests before a new one reuses its name", async (t) => {
  const { mgr, request, publish, add } = await setup(t);
  const c = await add("reuse");
  const wait = request("reuse", { batch: 1, expires: 2e9 });
  await eventually(async () => (await c.info()).num_waiting === 1);
  await mgr.consumers.delete("S", "reuse");
  const replacement = await add("reuse");
  assert.equal((await wait).headers.code, 409);
  await publish("new");
  const m = await replacement.next({ expires: 1500 });
  assert.equal(m.info.deliveryCount, 1);
  assert.equal(m.string(), "new");
});
