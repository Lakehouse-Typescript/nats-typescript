import { connect } from "@nats-io/transport-node";
import { createNatsServer } from "nats-typescript";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";

export async function directory(t) {
  const path = await mkdtemp(join(tmpdir(), "nats-typescript-"));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}
export async function server(t, opts = {}) {
  const errors = [];
  const broker = createNatsServer({
    port: 0,
    dataDirectory: ":memory:",
    onError: (e) => errors.push(e),
    ...opts,
  });
  const { port } = await broker.listen();
  const clients = [];
  async function client(input = {}) {
    const nc = await connect({
      servers: "127.0.0.1:" + port,
      reconnect: false,
      timeout: 1500,
      ...input,
    });
    clients.push(nc);
    return nc;
  }
  const close = async () => {
    for (const nc of clients) await nc.close();
    await broker.close();
    if (errors.length) throw errors[0];
  };
  t.after(close);
  return { broker, port, client, close };
}
export async function ports(count) {
  const servers = [];
  try {
    for (let i = 0; i < count; i++) {
      const listener = createServer();
      await new Promise((resolve, reject) =>
        listener.once("error", reject).listen(0, "127.0.0.1", resolve),
      );
      servers.push(listener);
    }
    return servers.map((s) => s.address().port);
  } finally {
    await Promise.all(
      servers.map((s) => new Promise((resolve) => s.close(resolve))),
    );
  }
}
export async function eventually(fn, timeout = 5000) {
  const end = Date.now() + timeout;
  let last;
  while (Date.now() < end) {
    try {
      const v = await fn();
      if (v) return v;
    } catch (e) {
      last = e;
    }
    await sleep(30);
  }
  throw last ?? new Error("Timed out waiting for condition");
}
