import { createServer, request, type IncomingMessage } from "node:http";
import type { Socket } from "node:net";
import { createHash } from "node:crypto";
import { authorized } from "./broker.js";
import type { Checkpoint, Entry } from "./log.js";
import { address, type ClusterMember, type ClusterOptions } from "./options.js";

export type Rpc =
  | { kind: "vote" | "pre"; term: number; index: number; lastTerm: number }
  | {
      kind: "append";
      term: number;
      prev: number;
      prevTerm: number;
      commit: number;
      entries: Entry[];
      ready: boolean;
    }
  | { kind: "install"; term: number; chunk: Checkpoint };
export type Reply = { term: number; ok: boolean; next?: number };

export function membership(c: ClusterOptions) {
  const members = c.members
    .map((m) => [m.id, m.client, m.peer])
    .sort(([a], [b]) => a!.localeCompare(b!));
  return createHash("sha256")
    .update(JSON.stringify([c.name, members]))
    .digest("hex");
}

/** HTTP carries peer messages. An upgraded connection is a transparent byte
 * stream to the current leader, which owns all subscriptions in that term. */
export class Peers {
  private server = createServer();
  private connections = new Set<Socket>();
  private forwarded = new Set<Socket>();
  private outgoing = new Set<ReturnType<typeof request>>();
  private headers: Record<string, string>;
  private stopped = false;
  constructor(
    private cfg: ClusterOptions,
    private fail: (e: unknown) => void,
  ) {
    this.headers = {
      "x-member": cfg.id,
      "x-cluster": membership(cfg),
      authorization: "Bearer " + Buffer.from(cfg.token).toString("base64"),
    };
  }
  private source(req: IncomingMessage) {
    const id = req.headers["x-member"];
    if (
      req.headers["x-cluster"] !== this.headers["x-cluster"] ||
      !authorized(this.headers.authorization!, req.headers.authorization)
    )
      return;
    return this.cfg.members.find((m) => m.id === id && m.id !== this.cfg.id);
  }
  async listen(
    rpc: (from: string, r: Rpc) => Reply,
    accept: (socket: Socket) => void,
  ) {
    this.server.on("connection", (s) => {
      this.connections.add(s);
      s.on("close", () => this.connections.delete(s));
      s.on("error", () => s.destroy());
    });
    this.server.on("upgrade", (req, socket, head) => {
      if (
        req.url !== "/client" ||
        req.headers.upgrade !== "nats" ||
        !this.source(req) ||
        this.stopped
      ) {
        socket.destroy();
        return;
      }
      socket.write(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: nats\r\n\r\n",
      );
      if (head.length) socket.unshift(head);
      accept(socket as Socket);
    });
    this.server.on("request", (req, res) => {
      const member = this.source(req);
      if (!member || req.url !== "/raft" || req.method !== "POST") {
        res.writeHead(403);
        res.end();
        return;
      }
      const chunks: Buffer[] = [];
      let bytes = 0;
      req.on("data", (chunk: Buffer) => {
        bytes += chunk.length;
        if (bytes > 256 * 1024 * 1024) req.destroy();
        else chunks.push(chunk);
      });
      req.on("error", () => res.destroy());
      req.on("end", () => {
        if (this.stopped) {
          res.destroy();
          return;
        }
        let body: Rpc;
        try {
          body = JSON.parse(Buffer.concat(chunks).toString());
        } catch {
          res.writeHead(400);
          res.end();
          return;
        }
        try {
          res.end(JSON.stringify(rpc(member.id, body)));
        } catch (e) {
          res.destroy();
          this.fail(e);
        }
      });
    });
    const local = address(
      this.cfg.members.find((m) => m.id === this.cfg.id)!.peer,
    );
    await new Promise<void>((resolve, reject) => {
      this.server.once("error", reject);
      this.server.listen(local.port, local.host, () => {
        this.server.off("error", reject);
        this.server.on("error", this.fail);
        resolve();
      });
    });
  }
  send(to: ClusterMember, rpc: Rpc): Promise<Reply | undefined> {
    if (this.stopped) return Promise.resolve(undefined);
    return new Promise((resolve) => {
      const req = request(
        {
          ...address(to.peer),
          method: "POST",
          path: "/raft",
          headers: this.headers,
        },
        (res) => {
          let body = "";
          res.setEncoding("utf8");
          res.on("data", (s: string) => {
            body += s;
          });
          res.on("error", () => resolve(undefined));
          res.on("end", () => {
            try {
              resolve(
                res.statusCode === 200
                  ? (JSON.parse(body) as Reply)
                  : undefined,
              );
            } catch {
              resolve(undefined);
            }
          });
        },
      );
      this.outgoing.add(req);
      req.on("close", () => this.outgoing.delete(req));
      req.on("error", () => resolve(undefined));
      req.setTimeout(1000, () => req.destroy());
      req.end(JSON.stringify(rpc));
    });
  }
  // A suspended leader can leave its TCP sockets open. Disconnect the old
  // tunnels when the term changes so clients can reconnect to a live route.
  resetRoutes() {
    for (const client of this.forwarded) client.destroy();
    this.forwarded.clear();
  }
  forward(client: Socket, to: ClusterMember) {
    this.forwarded.add(client);
    client.once("close", () => this.forwarded.delete(client));
    const req = request({
      ...address(to.peer),
      path: "/client",
      headers: { ...this.headers, Connection: "Upgrade", Upgrade: "nats" },
    });
    this.outgoing.add(req);
    req.on("close", () => this.outgoing.delete(req));
    req.on("upgrade", (_res, tunnel, head) => {
      if (client.destroyed || this.stopped) {
        tunnel.destroy();
        return;
      }
      tunnel.setTimeout(0);
      this.connections.add(tunnel);
      tunnel.on("error", () => client.destroy());
      tunnel.on("close", () => {
        this.connections.delete(tunnel);
        client.destroy();
      });
      client.on("close", () => tunnel.destroy());
      if (head.length) client.write(head);
      client.pipe(tunnel).pipe(client);
    });
    req.on("response", (res) => {
      res.resume();
      client.destroy();
    });
    req.on("error", () => client.destroy());
    req.setTimeout(2000, () => req.destroy());
    req.end();
  }
  async close() {
    this.stopped = true;
    this.resetRoutes();
    for (const s of this.connections) s.destroy();
    for (const req of this.outgoing) req.destroy();
    if (this.server.listening)
      await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }
}
