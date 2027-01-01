import test from "node:test";
import assert from "node:assert/strict";
import { connect as tcp } from "node:net";
import { once } from "node:events";
import { headers, createInbox } from "@nats-io/transport-node";
import {
  createNatsServer,
  matchesSubject,
  validSubject,
} from "nats-typescript";
import { SubjectIndex, overlaps, covers } from "../dist/subjects.js";
import { Parser } from "../dist/protocol.js";
import { server, eventually } from "./helpers.mjs";

test("subject validation, wildcard coverage and overlap", () => {
  for (const s of [
    "",
    "one.",
    "a..b",
    "foo>",
    "hi there",
    ".x",
    "x.>.y",
    "a*b",
    "x.\0",
  ])
    assert.equal(validSubject(s, true), false, s);
  assert.ok(validSubject("東京.orders.42"));
  assert.ok(!validSubject("a.*"));
  assert.ok(validSubject("a.*.>", true));
  assert.ok(!matchesSubject("a.>", "a"));
  assert.ok(matchesSubject("a.*.>", "a.b.c"));
  assert.ok(!matchesSubject("a.*", "a.b.c"));
  assert.ok(!overlaps("a.>", "a"));
  assert.ok(overlaps("a.*.x", "a.b.>"));
  assert.ok(!covers("a.*", "a.>"));
  assert.ok(covers("a.>", "a.*.x"));
});
test("the wildcard index agrees with literal matching after insertion and deletion", () => {
  const trie = new SubjectIndex();
  const patterns = [
    "a",
    ">",
    "a.*",
    "*.x",
    "a.b.>",
    "*.*.>",
    "a.>",
    "b.>",
    "a.b.x",
    "*.b.x",
    "*.b.>",
    "*",
  ];
  for (const p of patterns) trie.add(p, p);
  for (const p of [...patterns]) {
    for (const s of [
      "a",
      "a.b",
      "a.b.x",
      "a.b.x.y",
      "b.x",
      "x.b.x",
      "a.x",
      "a.x.x",
      "z",
    ]) {
      assert.deepEqual(
        trie.find(s).sort(),
        patterns.filter((f) => matchesSubject(f, s)).sort(),
      );
    }
    trie.delete(p, p);
    patterns.shift();
  }
  assert.deepEqual(trie.find("a.b.x"), []);
});
test("parser handles every split point including embedded CRLF and an empty header block", () => {
  const input = Buffer.from(
    "ping\r\nSUB a.* q 1\r\nHPUB a.b reply 18 22\r\nNATS/1.0\r\nX: A\r\n\r\n\0\r\nx\r\nHPUB a.b 0 0\r\n\r\nPUB a.b 1\r\ny\r\nUNSUB 1 3\r\n",
  );
  for (let i = 0; i <= input.length; i++) {
    const p = new Parser(100, 100);
    const result = [
      ...p.read(input.subarray(0, i)),
      ...p.read(input.subarray(i)),
    ];
    assert.deepEqual(
      result.map((r) => r.op),
      ["PING", "SUB", "PUB", "PUB", "PUB", "UNSUB"],
    );
    assert.equal(result[2].message.data.toString(), "\0\r\nx");
    assert.equal(result[2].message.reply, "reply");
    assert.equal(result[3].message.headers.length, 0);
    assert.equal(result[4].message.data.toString(), "y");
  }
});
test("server announces capabilities and returns protocol errors before disconnect", async (t) => {
  const { port } = await server(t, { maxPayload: 16, maxControlLine: 64 });
  const cases = [
    ["SEND xyz\r\n", "Unknown Protocol"],
    ["PUB a 17\r\n", "Maximum Payload"],
    ["PUB a 3\r\nhi!\na", "Invalid Payload"],
    ["SUB a..b 1\r\n", "Invalid Subject"],
    ["HPUB a 13 12\r\n", "Bad Header"],
    ["CONNECT {broken}\r\n", "Invalid Client Protocol"],
    ["x".repeat(70), "Maximum Control Line"],
  ];
  for (const [line, error] of cases) {
    const socket = tcp({ host: "127.0.0.1", port });
    const [info] = await once(socket, "data");
    assert.equal(JSON.parse(info.toString().slice(5)).max_payload, 16);
    socket.write(line);
    let out = "";
    for await (const chunk of socket) out += chunk.toString();
    assert.match(out, new RegExp("^-ERR '.*" + error));
  }
});
test("raw TCP supports verbose replies, fragmented frames and automatic unsubscribe", async (t) => {
  const { port } = await server(t);
  const socket = tcp({ host: "127.0.0.1", port });
  t.after(() => socket.destroy());
  await once(socket, "data");
  let output = "";
  socket.on("data", (b) => {
    output += b.toString();
  });
  for (const part of [
    'CONNECT {"verbose":true}\r\nsUb foo.> s\r',
    "\nUNSUB s 1\r\nPUB foo.a 4\r\na",
    "\r",
    "\nb\r\nPUB foo.b 0\r\n\r\npiNG\r\n",
  ])
    socket.write(part);
  await eventually(() => output.includes("PONG"));
  assert.equal(
    output,
    "+OK\r\n+OK\r\n+OK\r\nMSG foo.a s 4\r\na\r\nb\r\n+OK\r\n+OK\r\nPONG\r\n",
  );
});
test("official clients exchange binary headers, fan out, and distribute each queue once", async (t) => {
  const { client, broker } = await server(t);
  const a = await client(),
    b = await client(),
    sender = await client();
  const seen = [[], [], [], []];
  const listen = (nc, filter, i, queue) =>
    nc.subscribe(filter, {
      queue,
      callback: (err, m) => {
        assert.ifError(err);
        assert.equal(m.headers.get("Trace-Id"), "t42");
        seen[i].push(m.data[1]);
      },
    });
  listen(a, "jobs.>", 0);
  listen(a, "jobs.*", 1, "pool");
  listen(b, "jobs.eu", 2, "pool");
  listen(b, "jobs.*", 3, "other");
  await Promise.all([a.flush(), b.flush()]);
  const h = headers();
  h.set("Trace-Id", "t42");
  for (let i = 0; i < 20; i++)
    sender.publish("jobs.eu", Uint8Array.of(0, i, 255), { headers: h });
  await sender.flush();
  await eventually(() => seen[0].length === 20 && seen[3].length === 20);
  assert.equal(seen[1].length, 10);
  assert.equal(seen[2].length, 10);
  assert.deepEqual(
    [...seen[1], ...seen[2]].sort((x, y) => x - y),
    seen[0],
  );
  assert.deepEqual(seen[0], seen[3]);
  assert.equal(broker.stats.outMsgs, 60);
  await Promise.all([a.close(), b.close()]);
  await eventually(() => broker.stats.subscriptions === 0);
});
test("request/reply, no responders, noEcho and token authentication", async (t) => {
  const { client } = await server(t, { token: "demo" });
  await assert.rejects(client({ token: "wrong" }), /authorization/i);
  const a = await client({ token: "demo", noEcho: true }),
    b = await client({ token: "demo" });
  const inbox = createInbox();
  const s = a.subscribe(inbox);
  a.publish(inbox, "self");
  b.subscribe("echo.*", { callback: (_e, m) => m.respond(m.data) });
  await b.flush();
  assert.equal((await a.request("echo.me", "hello")).string(), "hello");
  assert.equal(s.getReceived(), 0);
  await assert.rejects(
    a.request("absent", "", { timeout: 1000 }),
    /responders/i,
  );
});
test("Core-only mode and lifecycle boundaries", async (t) => {
  const { broker, client } = await server(t, { jetstream: false });
  const nc = await client();
  assert.equal(nc.info.jetstream, false);
  await assert.rejects(nc.request("$JS.API.INFO"), /responders/i);
  await assert.rejects(broker.listen(), /already/);
  await Promise.all([broker.close(), broker.close()]);
  assert.equal(broker.status.ready, false);
  assert.throws(() => createNatsServer({ maxPayload: -1 }), /maxPayload/);
});
test("closing while the listener binds releases its port", async () => {
  const srv = createNatsServer({ port: 0, dataDirectory: ":memory:" });
  const binding = srv.listen();
  await srv.close();
  const { port } = await binding;
  const another = createNatsServer({ port, jetstream: false });
  try {
    await another.listen();
  } finally {
    await another.close();
  }
});
test("the server retires a stale TCP client after two unanswered pings", async (t) => {
  const { port, broker } = await server(t, { pingIntervalMs: 100 });
  const s = tcp({ host: "127.0.0.1", port });
  const closed = once(s, "close");
  const chunks = [];
  s.on("data", (chunk) => chunks.push(chunk));
  await closed;
  const wire = Buffer.concat(chunks).toString();
  assert.equal(wire.match(/PING\r\n/g)?.length, 2);
  assert.ok(wire.includes("Stale Connection"));
  assert.equal(broker.stats.connections, 0);
});
test("a slow subscriber is evicted while the publisher stays usable", async (t) => {
  const { broker, client } = await server(t, { maxPendingBytes: 1024 });
  const sub = await client(),
    pub = await client();
  sub.subscribe("large");
  await sub.flush();
  pub.publish("large", new Uint8Array(2048));
  await sub.closed();
  await pub.flush();
  assert.equal(broker.stats.slowConsumers, 1);
  assert.equal(broker.stats.subscriptions, 0);
});

test("fragmented control lines accept reusable input and enforce byte limits", () => {
  const subject = "模型".repeat(80);
  const line = Buffer.from("SUB " + subject + " 1");
  const parser = new Parser(100, line.length);
  const scratch = Buffer.alloc(1);
  const commands = [];
  for (const byte of Buffer.concat([line, Buffer.from("\r\nPING\r\n")])) {
    scratch[0] = byte;
    commands.push(...parser.read(scratch));
  }
  assert.deepEqual(commands, [
    { op: "SUB", subject, queue: "", sid: "1" },
    { op: "PING" },
  ]);
  assert.deepEqual([...parser.read(line)], []);
  assert.throws(() => [...parser.read(Buffer.from("x\r\n"))], /Maximum Control Line/);
});
