import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { createNatsServer } from "nats-typescript";
import { Storage } from "../dist/storage.js";
import { Log } from "../dist/log.js";
import { directory, eventually, ports } from "./helpers.mjs";

test("votes and applied index survive reopening, conflicts only replace the uncommitted suffix", async (t) => {
  const root = await directory(t);
  const db = new Storage(root, "one");
  const log = new Log(db, root, 4);
  log.vote(1, "one");
  const inserted = db.stage(() =>
    db.run(
      "INSERT INTO streams(name,config,created,seq) VALUES(?,?,1,0)",
      "events",
      "{}",
    ),
  );
  assert.equal(db.value("SELECT count(*) FROM streams"), 0);
  log.append(inserted.changes);
  log.commit(1);
  const stale = db.stage(() => db.run("UPDATE streams SET seq=7"));
  log.append(stale.changes);
  db.close();
  assert.throws(() => new Storage(root, "two"), /another server/);
  const reopened = new Storage(root, "one");
  try {
    const recovered = new Log(reopened, root, 4);
    assert.equal(recovered.state.vote, "one");
    assert.equal(recovered.state.term, 1);
    assert.equal(recovered.state.applied, 1);
    assert.equal(recovered.last, 2);
    recovered.vote(2, "two");
    const fresh = reopened.stage(() =>
      reopened.run("UPDATE streams SET seq=8"),
    );
    recovered.receive(
      1,
      [{ term: 2, data: Buffer.from(fresh.changes).toString("base64") }],
      2,
    );
    assert.equal(reopened.value("SELECT seq FROM streams"), 8);
    assert.equal(recovered.term(2), 2);
    recovered.receive(1, [], 1);
    assert.equal(recovered.last, 2);
    assert.throws(
      () => recovered.receive(1, [{ term: 3, data: "" }], 2),
      /committed/,
    );
    assert.equal(reopened.value("SELECT seq FROM streams"), 8);
  } finally {
    reopened.close();
  }
});

test("retention transmits only keys, and recovery accepts a snapshot in order", async (t) => {
  const root = await directory(t);
  const left = new Storage(join(root, "a"), "a");
  const right = new Storage(join(root, "b"), "b");
  const a = new Log(left, join(root, "a"), 2),
    b = new Log(right, join(root, "b"), 2);
  a.vote(1, "a");
  b.vote(1, "a");
  try {
    const publish = left.stage(() =>
      left.run(
        "INSERT INTO messages VALUES('x',1,'subject',0,?,X'',900000)",
        Buffer.alloc(900000, 3),
      ),
    );
    a.append(publish.changes);
    a.commit(1);
    const reader = a.snapshot("b");
    try {
      const first = reader.chunk();
      reader.advance(first);
      assert.equal(first.last, false);
      assert.equal(b.install(reader.chunk()), false);
      assert.ok(b.install(first));
      assert.equal(right.value("SELECT count(*) FROM messages"), 0);
      assert.ok(b.install(reader.chunk()));
      assert.equal(right.value("SELECT length(data) FROM messages"), 900000);
      assert.equal(b.state.vote, "a");
      assert.equal(b.state.base, 1);
    } finally {
      reader.close();
    }
    const deletion = left.stage(() => left.run("DELETE FROM messages"));
    assert.ok(deletion.changes.length < 100);
    a.append(deletion.changes);
    a.commit(2);
    b.receive(1, a.entries(2), 2);
    assert.equal(right.value("SELECT count(*) FROM messages"), 0);
  } finally {
    left.close();
    right.close();
  }
});

test("fixed membership validation and storage ownership", async (t) => {
  const directoryName = await directory(t);
  const members = ["a", "b", "c"].map((id, i) => ({
    id,
    client: "127.0.0.1:" + (4222 + i),
    peer: "127.0.0.1:" + (6222 + i),
  }));
  const cluster = { id: "a", name: "east", members, token: "local" };
  assert.throws(() => createNatsServer({ cluster }), /data directory/);
  assert.throws(
    () =>
      createNatsServer({
        cluster: { ...cluster, id: "z" },
        dataDirectory: directoryName,
      }),
    /missing/,
  );
  assert.throws(
    () =>
      createNatsServer({
        cluster: { ...cluster, members: members.slice(1) },
        dataDirectory: directoryName,
      }),
    /3 or 5/,
  );
  assert.throws(
    () =>
      createNatsServer({
        cluster: { ...cluster, members: [members[0], members[1], members[1]] },
        dataDirectory: directoryName,
      }),
    /Duplicate/,
  );
  const standalone = createNatsServer({
    port: 0,
    dataDirectory: directoryName,
  });
  await standalone.listen();
  await standalone.close();
  await assert.rejects(
    createNatsServer({ cluster, dataDirectory: directoryName }).listen(),
    /another server/,
  );
});

test("five members keep writing with two down and serve clients through followers", async () => {
  const root = await mkdtemp(join(tmpdir(), "nats-five-"));
  const endpoints = (await ports(10)).map((port) => "127.0.0.1:" + port);
  const members = ["a", "b", "c", "d", "e"].map((id, i) => ({
    id,
    client: endpoints[i],
    peer: endpoints[i + 5],
  }));
  const nodes = members.map(({ id }) =>
    createNatsServer({
      dataDirectory: join(root, id),
      cluster: { id, name: "five", members, token: "test" },
    }),
  );
  let nc;
  try {
    await Promise.all(nodes.map((n) => n.listen()));
    const leaders = await Promise.all(nodes.map((n) => n.waitForLeader(8000)));
    assert.equal(new Set(leaders).size, 1);
    const followers = nodes.filter((n) => n.status.role === "follower");
    nc = await connect({
      servers: members[nodes.indexOf(followers[0])].client,
      reconnect: false,
    });
    const mgr = await jetstreamManager(nc);
    const s = await mgr.streams.add({ name: "FIVE", num_replicas: 5 });
    assert.equal(s.cluster.replicas.length, 4);
    await Promise.all(followers.slice(2).map((n) => n.close()));
    const js = jetstream(nc);
    assert.equal((await js.publish("FIVE", "majority")).seq, 1);
    const leader = nodes.find((n) => n.status.role === "leader");
    await eventually(
      () => followers[1].status.commitIndex === leader.status.commitIndex,
    );
    assert.equal((await mgr.streams.info("FIVE")).state.messages, 1);
  } finally {
    await nc?.close();
    await Promise.all(nodes.map((n) => n.close()));
    await rm(root, { recursive: true, force: true });
  }
});
