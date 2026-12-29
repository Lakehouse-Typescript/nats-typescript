import { randomBytes, timingSafeEqual } from "node:crypto";
import type { Socket } from "node:net";
import { JetStream, type StateMachine } from "./jetstream.js";
import type { Options } from "./options.js";
import {
  empty,
  frame,
  headers,
  Parser,
  ProtocolError,
  type Command,
  type Message,
} from "./protocol.js";
import type { Storage } from "./storage.js";
import { SubjectIndex } from "./subjects.js";

interface Subscription {
  client: Client;
  subject: string;
  sid: string;
  queue: string;
  count: number;
  max: number;
}
export function authorized(token: string, supplied: unknown) {
  if (typeof supplied !== "string") return false;
  const actual = Buffer.from(supplied),
    expected = Buffer.from(token);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}
export class Broker {
  readonly clients = new Set<Client>();
  readonly stats = {
    inMsgs: 0,
    outMsgs: 0,
    inBytes: 0,
    outBytes: 0,
    slowConsumers: 0,
    subscriptions: 0,
  };
  private index = new SubjectIndex<Subscription>();
  private groups = new Map<string, { cursor: number; size: number }>();
  private js: JetStream | undefined;
  private timer: NodeJS.Timeout;
  private serverId = "N" + randomBytes(32).toString("hex").toUpperCase();
  private nextId = 0;
  constructor(
    readonly cfg: Options,
    readonly port: number,
    private fail: (error: unknown) => void,
  ) {
    this.timer = setInterval(() => {
      for (const c of this.clients) c.ping();
    }, cfg.pingIntervalMs);
    this.timer.unref();
  }
  enable(db: Storage, machine: StateMachine, memory?: Storage) {
    this.js = new JetStream(
      db,
      this.cfg.cluster?.members.length ?? 1,
      machine,
      this,
      memory,
    );
  }
  failed(error: unknown) {
    this.fail(error);
  }
  accept(socket: Socket) {
    const c = new Client(this, socket);
    this.clients.add(c);
    const cfg = this.cfg;
    const info = {
      server_id: this.serverId,
      server_name: cfg.name,
      version: "2.10.26-nats-typescript",
      proto: 1,
      go: process.version,
      host: cfg.host,
      port: this.port,
      headers: true,
      max_payload: cfg.maxPayload,
      client_id: ++this.nextId,
      client_ip: socket.remoteAddress,
      auth_required: !!cfg.token,
      jetstream: !!this.js,
      cluster: cfg.cluster?.name,
      connect_urls: cfg.cluster?.members.map((m) => m.client),
    };
    c.write("INFO " + JSON.stringify(info) + "\r\n");
    void c.run();
  }
  add(s: Subscription) {
    this.index.add(s.subject, s);
    this.stats.subscriptions++;
    if (s.queue) {
      const group = this.groups.get(s.queue) ?? { cursor: 0, size: 0 };
      group.size++;
      this.groups.set(s.queue, group);
    }
    this.js?.wake();
  }
  remove(s: Subscription) {
    this.index.delete(s.subject, s);
    this.stats.subscriptions--;
    if (s.queue && !--this.groups.get(s.queue)!.size)
      this.groups.delete(s.queue);
  }
  has(route: string, group?: string) {
    return this.index
      .find(route)
      .some((s) => !s.client.closed && (!group || group === s.queue));
  }
  deliver(route: string, msg: Message, group?: string, sender?: Client) {
    const queues = new Map<string, Subscription[]>();
    let delivered = 0;
    for (const s of this.index.find(route)) {
      if (
        s.client.closed ||
        (s.client === sender && !sender.echo) ||
        (group && group !== s.queue)
      )
        continue;
      if (!s.queue) {
        s.client.send(s, msg);
        delivered++;
        continue;
      }
      let candidates = queues.get(s.queue);
      if (!candidates) queues.set(s.queue, (candidates = []));
      candidates.push(s);
    }
    for (const [queue, candidates] of queues) {
      const g = this.groups.get(queue);
      if (!g) continue;
      const sub = candidates[g.cursor++ % candidates.length]!;
      sub.client.send(sub, msg);
      delivered++;
    }
    return delivered;
  }
  publish(sender: Client, msg: Message) {
    this.stats.inMsgs++;
    this.stats.inBytes += msg.data.length + msg.headers.length;
    const routed = this.deliver(msg.subject, msg, undefined, sender);
    const work = this.js?.handle(msg);
    if (!routed && !work && msg.reply && sender.noResponders)
      this.deliver(msg.reply, {
        subject: msg.reply,
        reply: "",
        headers: headers({}, "503"),
        data: empty,
      });
    return work;
  }
  deactivate() {
    for (const c of this.clients) c.destroy();
    const done = this.js?.close();
    this.js = undefined;
    return done;
  }
  close() {
    clearInterval(this.timer);
    return this.deactivate();
  }
}

class Client {
  private connected = false;
  private verbose = true;
  private useHeaders = false;
  private pendingPings = 0;
  private subs = new Map<string, Subscription>();
  private authTimer?: NodeJS.Timeout;
  echo = true;
  noResponders = false;
  closed = false;
  constructor(
    private broker: Broker,
    private socket: Socket,
  ) {
    socket.setNoDelay(true);
    socket.on("error", () => this.destroy());
    socket.on("close", () => this.cleanup());
    if (broker.cfg.token)
      this.authTimer = setTimeout(
        () => this.error("Authorization Timeout"),
        2000,
      );
  }
  write(data: string | Buffer) {
    if (this.closed) return;
    if (
      this.socket.writableLength + Buffer.byteLength(data) >
      this.broker.cfg.maxPendingBytes
    ) {
      this.broker.stats.slowConsumers++;
      this.destroy();
    } else this.socket.write(data);
  }
  private error(message: string) {
    if (this.closed) return;
    this.socket.end("-ERR '" + message + "'\r\n");
    this.socket.setTimeout(500, () => this.socket.destroy());
    this.cleanup();
  }
  private cleanup() {
    if (this.closed) return;
    this.closed = true;
    clearTimeout(this.authTimer);
    for (const s of this.subs.values()) this.broker.remove(s);
    this.subs.clear();
    this.broker.clients.delete(this);
  }
  destroy() {
    this.cleanup();
    this.socket.destroy();
  }
  ping() {
    if (this.pendingPings >= 2) this.error("Stale Connection");
    else {
      this.pendingPings++;
      this.write("PING\r\n");
    }
  }
  private unsub(s: Subscription) {
    this.subs.delete(s.sid);
    this.broker.remove(s);
  }
  send(s: Subscription, msg: Message) {
    this.write(frame(s.sid, msg, this.useHeaders));
    if (this.closed) return;
    this.broker.stats.outMsgs++;
    this.broker.stats.outBytes +=
      msg.data.length + (this.useHeaders ? msg.headers.length : 0);
    if (++s.count === s.max) this.unsub(s);
  }
  private execute(cmd: Command) {
    const cfg = this.broker.cfg;
    if (!this.connected && cfg.token && cmd.op !== "CONNECT")
      throw new ProtocolError("Authorization Violation");
    switch (cmd.op) {
      case "CONNECT": {
        if (this.connected) throw new ProtocolError("Invalid Client Protocol");
        const o = cmd.options;
        if (cfg.token && !authorized(cfg.token, o.auth_token))
          throw new ProtocolError("Authorization Violation");
        if (o.protocol !== undefined && o.protocol !== 0 && o.protocol !== 1)
          throw new ProtocolError("Unsupported Protocol Version");
        if (o.no_responders && !o.headers)
          throw new ProtocolError("No Responders Requires Headers");
        this.verbose = o.verbose !== false;
        this.echo = o.echo !== false;
        this.useHeaders = o.headers === true;
        this.noResponders = o.no_responders === true;
        this.connected = true;
        clearTimeout(this.authTimer);
        break;
      }
      case "PING":
        this.write("PONG\r\n");
        return;
      case "PONG":
        this.pendingPings = 0;
        return;
      case "SUB": {
        if (this.subs.size >= cfg.maxSubscriptions)
          throw new ProtocolError("Maximum Subscriptions Exceeded");
        if (this.subs.has(cmd.sid))
          throw new ProtocolError("Duplicate Subscription");
        const s = { ...cmd, client: this, count: 0, max: 0 };
        this.subs.set(cmd.sid, s);
        this.broker.add(s);
        break;
      }
      case "UNSUB": {
        const s = this.subs.get(cmd.sid);
        if (!s) break;
        if (cmd.max <= s.count) this.unsub(s);
        else s.max = cmd.max;
        break;
      }
      case "PUB": {
        const task = this.broker.publish(this, cmd.message);
        if (task)
          return task.then(() => {
            if (this.verbose) this.write("+OK\r\n");
          });
        break;
      }
    }
    if (this.verbose) this.write("+OK\r\n");
    return;
  }
  async run() {
    const parser = new Parser(
      this.broker.cfg.maxPayload,
      this.broker.cfg.maxControlLine,
    );
    try {
      for await (const chunk of this.socket.iterator({
        destroyOnReturn: false,
      })) {
        for (const command of parser.read(chunk)) {
          if (this.closed) return;
          const work = this.execute(command);
          if (work) await work;
        }
      }
      this.cleanup();
    } catch (error) {
      if (error instanceof ProtocolError) this.error(error.message);
      else {
        if (!this.closed && !this.socket.destroyed)
          this.broker.cfg.onError(error);
        this.destroy();
      }
    }
  }
}
