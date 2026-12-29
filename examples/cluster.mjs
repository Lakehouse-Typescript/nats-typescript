import { spawn } from "node:child_process";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";

const root = await mkdtemp(join(tmpdir(), "orders-cluster-"));
const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const base = Number(process.env.BASE_PORT ?? 14222);
const members = ["east", "central", "west"].map((id, i) => ({
  id,
  client: "127.0.0.1:" + (base + i),
  peer: "127.0.0.1:" + (base + 10 + i),
}));
const token = randomUUID();
const children = new Map();
let nc;
async function stop(id) {
  const child = children.get(id);
  if (!child || child.exitCode !== null || child.signalCode) return;
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  await exited;
}
try {
  for (const { id } of members) {
    const file = join(root, id + ".json");
    await writeFile(
      file,
      JSON.stringify({
        dataDirectory: join(root, id),
        cluster: { name: "orders", id, members },
      }),
    );
    const child = spawn(process.execPath, [cli, "--config", file], {
      env: { ...process.env, NATS_TOKEN: token, NATS_CLUSTER_TOKEN: token },
      stdio: ["ignore", "ignore", "inherit"],
    });
    children.set(id, child);
  }
  nc = await connect({
    servers: members.map((m) => m.client),
    token,
    waitOnFirstConnect: true,
    maxReconnectAttempts: 25,
    reconnectTimeWait: 150,
    timeout: 4000,
  });
  const manager = await jetstreamManager(nc);
  const stream = await manager.streams.add({
    name: "ORDERS",
    num_replicas: 3,
    subjects: ["orders.*"],
  });
  const leader = stream.cluster.leader;
  const js = jetstream(nc);
  const ack = await js.publish("orders.created", JSON.stringify({ id: 42 }), {
    msgID: "order-42",
  });
  console.log("Committed sequence", ack.seq, "on leader", leader);
  const reconnected = (async () => {
    for await (const event of nc.status())
      if (event.type === "reconnect") return;
  })();
  await stop(leader);
  await reconnected;
  const info = await manager.streams.info("ORDERS");
  const msg = await manager.streams.getMessage("ORDERS", { seq: ack.seq });
  console.log("Recovered on leader", info.cluster.leader, msg.json());
} finally {
  await nc?.close();
  await Promise.all(members.map((m) => stop(m.id)));
  await rm(root, { recursive: true, force: true });
}
