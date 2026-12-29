import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { ports, eventually } from "./helpers.mjs";

test("independent nodes elect, commit, fail over, install a snapshot and fence a minority", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "nats-cluster-"));
  const addresses = (await ports(9)).map((port) => "127.0.0.1:" + port);
  const members = ["a", "b", "c"].map((id, i) => ({
    id,
    client: addresses[i],
    peer: addresses[i + 3],
  }));
  const children = new Map(),
    clients = [];
  const errors = [];
  async function start(member) {
    const { id } = member;
    const path = join(root, id + ".json");
    await writeFile(
      path,
      JSON.stringify({
        dataDirectory: join(root, id),
        cluster: { name: "test", id, members, retainEntries: 3 },
      }),
    );
    const child = spawn(
      process.execPath,
      [
        "dist/cli.js",
        "-c",
        path,
        "-m",
        addresses[members.indexOf(member) + 6].split(":")[1],
      ],
      {
        env: {
          ...process.env,
          NATS_TOKEN: "",
          NATS_CLUSTER_TOKEN: "test-cluster",
        },
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    child.stderr.on("data", (chunk) => {
      errors.push(String(chunk));
      t.diagnostic(String(chunk));
    });
    children.set(id, child);
    await eventually(() => status(member));
  }
  async function stop(m, signal = "SIGKILL") {
    const child = children.get(m.id);
    children.delete(m.id);
    if (!child || child.exitCode !== null || child.signalCode) return;
    const exited = once(child, "exit");
    child.kill(signal);
    await exited;
  }
  async function status(m) {
    const url = "http://" + addresses[members.indexOf(m) + 6] + "/healthz";
    return (await fetch(url, { signal: AbortSignal.timeout(500) })).json();
  }
  async function stable() {
    return eventually(async () => {
      const active = members.filter((m) => children.has(m.id));
      const states = await Promise.all(active.map(status));
      const leader = states.find((s) => s.role === "leader");
      if (leader && states.every((s) => s.ready && s.leader === leader.id))
        return active.find((m) => m.id === leader.id);
    }, 8000);
  }
  async function client(member, reconnect = false) {
    const nc = await connect({
      servers: member.client,
      reconnect,
      reconnectTimeWait: 100,
      maxReconnectAttempts: 50,
      timeout: 2000,
    });
    clients.push(nc);
    return nc;
  }
  try {
    await Promise.all(members.map(start));
    const leader = await stable();
    const [one, two] = members.filter((m) => m !== leader);
    const nc = await client(one, true),
      responder = await client(two);
    const sub = responder.subscribe("echo.*", {
      callback: (err, msg) => {
        assert.ifError(err);
        msg.respond(msg.data);
      },
    });
    await responder.flush();
    assert.equal(
      (await nc.request("echo.ok", "across nodes")).string(),
      "across nodes",
    );
    sub.unsubscribe();
    const mgr = await jetstreamManager(nc);
    const stream = await mgr.streams.add({
      name: "EVENTS",
      subjects: ["events.>"],
      num_replicas: 3,
    });
    assert.equal(stream.cluster.leader, leader.id);
    assert.equal(stream.cluster.replicas.length, 2);
    await mgr.consumers.add("EVENTS", {
      durable_name: "worker",
      ack_policy: "explicit",
      ack_wait: 300e6,
    });
    const js = jetstream(nc);
    await js.publish("events.x", "durable", { msgID: "first" });
    await js.publish("events.y", "retry");
    const c = await js.consumers.get("EVENTS", "worker");
    const first = await c.next({ expires: 2000 });
    assert.equal(first.string(), "durable");
    assert.equal(await first.ackAck(), true);
    assert.equal((await c.next({ expires: 2000 })).string(), "retry");
    await stop(leader);
    const elected = await stable();
    assert.notEqual(elected, leader);
    await eventually(
      async () =>
        !nc.isClosed() &&
        nc.info?.server_name === elected.id &&
        (await mgr.streams.info("EVENTS")).state.messages === 2,
    );
    const redelivered = await c.next({ expires: 2000 });
    assert.equal(redelivered.seq, 2);
    assert.equal(redelivered.info.deliveryCount, 2);
    assert.equal(await redelivered.ackAck(), true);
    assert.equal(
      (await js.publish("events.x", "duplicate", { msgID: "first" })).duplicate,
      true,
    );
    for (let i = 3; i <= 15; i++)
      assert.equal(
        (
          await js.publish(
            "events.z",
            i === 5 ? new Uint8Array(600000) : String(i),
          )
        ).seq,
        i,
      );
    const checkpoint = await status(elected);
    assert.ok(checkpoint.baseIndex > 5);
    await start(leader);
    await eventually(
      async () => (await status(leader)).commitIndex >= checkpoint.commitIndex,
    );
    assert.ok((await status(leader)).baseIndex >= checkpoint.baseIndex);
    await stop(elected);
    const next = await stable();
    const recovered = await client(leader);
    const manager = await jetstreamManager(recovered);
    assert.equal((await manager.streams.info("EVENTS")).state.last_seq, 15);
    assert.equal(
      (await manager.streams.getMessage("EVENTS", { seq: 5 })).data.length,
      600000,
    );
    const ci = await manager.consumers.info("EVENTS", "worker");
    assert.equal(ci.ack_floor.stream_seq, 2);
    assert.equal(ci.num_ack_pending, 0);
    assert.equal(ci.num_pending, 13);
    const minority = await client(next);
    const other = members.find((m) => m !== next && m !== elected);
    await stop(other);
    await assert.rejects(
      jetstream(minority).publish("events.z", "isolated", { timeout: 1500 }),
    );
    await eventually(async () => !(await status(next)).ready);
    await stop(next, "SIGTERM");
    await Promise.all([elected, other].map(start));
    const rebooted = await stable();
    await start(next);
    await stable();
    const live = await client(rebooted);
    const restored = await jetstreamManager(live);
    assert.equal(
      (await restored.streams.getMessage("EVENTS", { seq: 1 })).string(),
      "durable",
    );
    assert.equal(
      (await restored.consumers.info("EVENTS", "worker")).ack_floor.stream_seq,
      2,
    );
    assert.equal((await restored.streams.info("EVENTS")).state.messages, 15);
    assert.equal(
      (await jetstream(live).publish("events.x", "after reboot")).seq,
      16,
    );
    // This time the isolated node rejoins first. Its longer log wins the
    // election, so retrying with the original ID must yield exactly one copy.
    await stable();
    const backup = members.find((m) => m !== rebooted);
    const third = members.find((m) => m !== backup && m !== rebooted);
    await eventually(
      async () =>
        (await status(backup)).commitIndex ===
        (await status(rebooted)).commitIndex,
    );
    await Promise.all([stop(backup), stop(third)]);
    const uncertain = assert.rejects(
      jetstream(live).publish("events.x", "uncertain", {
        msgID: "retry-id",
        timeout: 1800,
      }),
    );
    await eventually(async () => {
      const s = await status(rebooted);
      return s.lastIndex > s.commitIndex;
    });
    await uncertain;
    await start(backup);
    const winner = await stable();
    assert.equal(winner.id, rebooted.id);
    const retry = await client(backup);
    const result = await jetstream(retry).publish("events.x", "uncertain", {
      msgID: "retry-id",
    });
    assert.equal(result.duplicate, true);
    assert.equal(result.seq, 17);
    if (process.platform !== "win32") {
      await start(third);
      await stable();
      const previous = children.get(winner.id);
      previous.kill("SIGSTOP");
      try {
        await eventually(async () => {
          const states = await Promise.all([status(backup), status(third)]);
          return states.every(
            (s) =>
              s.ready &&
              s.leader !== winner.id &&
              s.leader === states[0].leader,
          );
        });
        // The client on the healthy follower must lose its stale connection
        // even while the suspended process holds the other end open.
        await eventually(() => retry.isClosed(), 3000);
        const active = await client(backup);
        assert.equal(
          (await jetstream(active).publish("events.x", "while paused")).seq,
          18,
        );
      } finally {
        previous.kill("SIGCONT");
      }
      const replacement = await stable();
      assert.notEqual(replacement.id, winner.id);
      await eventually(
        async () =>
          (await status(winner)).commitIndex ===
          (await status(replacement)).commitIndex,
      );
      const throughFormerLeader = await client(winner);
      assert.equal(
        (
          await (
            await jetstreamManager(throughFormerLeader)
          ).streams.getMessage("EVENTS", { seq: 18 })
        ).string(),
        "while paused",
      );
    }
    assert.deepEqual(
      errors.filter((e) => !e.includes("ExperimentalWarning")),
      [],
    );
  } finally {
    await Promise.all(clients.map((nc) => nc.close()));
    await Promise.all(members.map((m) => stop(m, "SIGTERM")));
    await rm(root, { recursive: true, force: true });
  }
});
