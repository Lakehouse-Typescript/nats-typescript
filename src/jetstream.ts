import { randomUUID } from "node:crypto";
import {
  ApiError,
  integer,
  iso,
  nanos,
  object,
  parseJson,
  requireApi,
  type Params,
} from "./config.js";
import { Consumers, type Claim } from "./consumers.js";
import { addHeaders, empty, headers, type Message } from "./protocol.js";
import type { Storage } from "./storage.js";
import { Streams, type Consumer, type Stream } from "./streams.js";
import { overlaps, SubjectIndex, validSubject } from "./subjects.js";

export interface StateMachine {
  commit<T>(fn: () => T): Promise<T>;
  clusterInfo(): unknown;
}
export interface Router {
  has(subject: string, group?: string): boolean;
  deliver(route: string, msg: Message, group?: string): void;
  failed(error: unknown): void;
}
interface Pull {
  reply: string;
  left: number;
  bytes: number;
  deadline: number;
  noWait: boolean;
  heartbeat: number;
  beatAt: number;
}
type Output = { route: string; message: Message; group?: string | undefined };
const idOf = (c: Consumer) => c.stream + "." + c.name;
const response = (kind: string, body: Params) => ({
  type: "io.nats.jetstream.api.v1." + kind + "_response",
  ...body,
});
function page<T>(
  items: T[],
  p: Params,
  key: string,
  limit: number,
  map: (value: T) => unknown,
) {
  const offset = integer(p.offset, 0);
  return {
    total: items.length,
    offset,
    limit,
    [key]: items.slice(offset, offset + limit).map(map),
  };
}
function json(reply: string, body: unknown): Output {
  return {
    route: reply,
    message: {
      subject: reply,
      reply: "",
      headers: empty,
      data: Buffer.from(JSON.stringify(body)),
    },
  };
}
function status(
  route: string,
  description: string,
  fields: Record<string, number | string> = {},
): Output {
  return {
    route,
    message: {
      subject: route,
      reply: "",
      headers: headers(fields, description),
      data: empty,
    },
  };
}
function endPull(p: Pull, description: string) {
  return status(p.reply, description, {
    "Nats-Pending-Messages": p.left,
    "Nats-Pending-Bytes": p.bytes,
  });
}
function heartbeat(route: string, c: Consumer, stalled?: string) {
  return status(route, "100 Idle Heartbeat", {
    "Nats-Last-Consumer": c.delivered,
    "Nats-Last-Stream": c.lastStream,
    ...(stalled ? { "Nats-Consumer-Stalled": stalled } : {}),
  });
}

export class JetStream {
  private readonly streams: Streams;
  private readonly consumers: Consumers;
  private index = new SubjectIndex<string>();
  private readonly pulls = new Map<string, Pull[]>();
  private readonly flow = new Map<string, { bytes: number; reply: string }>();
  private readonly beatAt = new Map<string, number>();
  private readonly idleSince = new Map<string, number>();
  private readonly counts = new Map<
    string,
    { seq: number; count: number; claim: Claim }
  >();
  private timer: NodeJS.Timeout;
  private chain = Promise.resolve();
  private scheduled = false;
  private resumeAt = 0;
  private backlog = false;
  private closed = false;
  private maintenance = 0;
  private requests = 0;
  private errors = 0;
  private hasPush = false;
  constructor(
    db: Storage,
    replicas: number,
    private machine: StateMachine,
    private router: Router,
    memory?: Storage,
  ) {
    this.streams = new Streams(db, replicas, memory);
    this.consumers = new Consumers(this.streams);
    this.refresh();
    this.timer = setInterval(() => this.wake(), 50);
    this.timer.unref();
  }
  private refresh() {
    this.counts.clear();
    this.index = new SubjectIndex();
    for (const s of this.streams.list())
      for (const f of s.config.subjects) this.index.add(f, s.name);
    this.hasPush = this.streams.stores.some((db) =>
      db.value(
        "SELECT 1 FROM consumers WHERE json_extract(config,'$.deliver_subject') IS NOT NULL LIMIT 1",
      ),
    );
  }
  close() {
    clearInterval(this.timer);
    this.closed = true;
    this.pulls.clear();
    return this.chain;
  }
  private serial(fn: () => Promise<void>) {
    const task = this.chain.then(() => (this.closed ? undefined : fn()));
    this.chain = task.catch((error) => {
      if (!this.closed) this.router.failed(error);
    });
    return task;
  }
  private send(outputs: Output[]) {
    if (!this.closed)
      for (const o of outputs)
        if (o.route) this.router.deliver(o.route, o.message, o.group);
  }
  wake() {
    if (
      this.closed ||
      this.scheduled ||
      (!this.pulls.size && !this.hasPush && Date.now() < this.maintenance)
    )
      return;
    this.scheduled = true;
    setImmediate(() => {
      if (this.closed) return;
      void this.serial(async () => {
        try {
          const result = await this.machine.commit(() => this.pump(Date.now()));
          this.send(result);
        } finally {
          this.scheduled = false;
          if (this.backlog) this.wake();
        }
      });
    });
  }
  handle(m: Message): Promise<void> | undefined {
    if (m.subject.startsWith("$JS.FC.")) {
      const key = m.subject.split(".").slice(2, 4).join(".");
      if (this.flow.get(key)?.reply === m.subject) {
        this.flow.delete(key);
        this.wake();
      }
      return Promise.resolve();
    }
    const api = m.subject.startsWith("$JS.API."),
      ack = m.subject.startsWith("$JS.ACK.");
    const name = api || ack ? undefined : this.index.find(m.subject)[0];
    if (!api && !ack && !name) return;
    return this.serial(async () => {
      const now = Date.now();
      if (api) this.requests++;
      try {
        const output = await this.machine.commit(() => {
          if (api) return this.api(m, now);
          if (ack) {
            const next = this.consumers.ack(m, now);
            if (next) return this.pull(next.c, m.reply, next.payload, now);
            return [
              {
                route: m.reply,
                message: {
                  subject: m.reply,
                  reply: "",
                  headers: empty,
                  data: empty,
                },
              },
            ];
          }
          const stream = this.get(name!, now);
          const result = this.streams.publish(stream, m, now);
          return stream.config.no_ack ? [] : [json(m.reply, result)];
        });
        if (
          api &&
          /^(?:\$JS\.API\.)(?:STREAM|CONSUMER)\.(?:DURABLE\.)?(?:CREATE|DELETE|UPDATE)\./.test(
            m.subject,
          )
        )
          this.refresh();
        this.send(output);
        this.wake();
      } catch (error) {
        if (!(error instanceof ApiError)) throw error;
        if (api) this.errors++;
        if (ack) return;
        if (m.subject.startsWith("$JS.API.DIRECT.GET."))
          this.send([status(m.reply, "404 Message Not Found")]);
        else if (m.subject.startsWith("$JS.API.CONSUMER.MSG.NEXT."))
          this.send([status(m.reply, error.code + " " + error.message)]);
        else
          this.send([
            json(
              m.reply,
              api
                ? response("error", { error: error.json() })
                : { error: error.json() },
            ),
          ]);
      }
    });
  }
  private get(name: string, now: number) {
    const s = this.streams.get(name);
    if (s.config.max_age) {
      this.streams.expire(s, now);
      return this.streams.get(name);
    }
    return s;
  }
  private streamInfo(s: Stream, p: Params = {}) {
    return { ...this.streams.info(s, p), cluster: this.machine.clusterInfo() };
  }
  private consumerInfo(c: Consumer) {
    const dest = c.config.deliver_subject;
    return {
      ...this.consumers.info(
        c,
        this.pulls.get(idOf(c))?.length ?? 0,
        !!dest && this.router.has(dest, c.config.deliver_group),
      ),
      cluster: this.machine.clusterInfo(),
    };
  }
  private api(m: Message, now: number): Output[] {
    const tokens = m.subject.slice(8).split(".");
    const [resource, action] = tokens;
    if (
      action === "DELETE" ||
      action === "PURGE" ||
      (action === "MSG" && tokens[2] === "DELETE")
    )
      requireApi(
        tokens.length === (resource === "CONSUMER" || action === "MSG" ? 4 : 3),
        "invalid API subject",
      );
    const reply = (kind: string, body: Params) => [
      json(m.reply, response(kind, body)),
    ];
    if (resource === "CONSUMER" && action === "MSG" && tokens[2] === "NEXT")
      return this.pull(
        this.streams.consumer(tokens[3] ?? "", tokens[4] ?? ""),
        m.reply,
        m.data,
        now,
      );
    const p = object(parseJson(m.data));
    if (resource === "INFO") {
      const list = this.streams.list();
      const bytes = (type: string) =>
        list.reduce((n, s) => n + (s.config.storage === type ? s.bytes : 0), 0);
      return reply("account_info", {
        streams: list.length,
        consumers: this.streams.stores.reduce(
          (n, db) => n + db.value("SELECT count(*) FROM consumers"),
          0,
        ),
        storage: bytes("file"),
        memory: bytes("memory"),
        api: { total: this.requests, errors: this.errors, level: 0 },
        limits: {
          max_memory: -1,
          max_storage: -1,
          max_streams: -1,
          max_consumers: -1,
          max_ack_pending: -1,
          memory_max_stream_bytes: -1,
          storage_max_stream_bytes: -1,
          max_bytes_required: false,
        },
      });
    }
    const name = tokens[2] ?? "";
    if (resource === "DIRECT" && action === "GET") {
      const s = this.get(name, now);
      requireApi(s.config.allow_direct, "direct access disabled");
      const row = this.streams.read(
        name,
        tokens.length > 3 ? { last_by_subj: tokens.slice(3).join(".") } : p,
      );
      const hdr = addHeaders(row.hdr, {
        "Nats-Stream": name,
        "Nats-Sequence": row.seq,
        "Nats-Time-Stamp": iso(row.ts),
        "Nats-Subject": row.subject,
      });
      return [
        {
          route: m.reply,
          message: {
            subject: m.reply,
            reply: "",
            headers: hdr,
            data: Buffer.from(row.data),
          },
        },
      ];
    }
    if (resource === "STREAM") {
      if (action === "LIST" || action === "NAMES") {
        const filter = p.subject;
        requireApi(!filter || validSubject(filter, true), "invalid subject");
        const list = this.streams
          .list()
          .filter(
            (s) =>
              !filter ||
              s.config.subjects.some((x) => overlaps(x, String(filter))),
          );
        return action === "LIST"
          ? reply(
              "stream_list",
              page(list, p, "streams", 256, (s) =>
                this.streamInfo(this.get(s.name, now)),
              ),
            )
          : reply(
              "stream_names",
              page(list, p, "streams", 1024, (s) => s.name),
            );
      }
      if (action === "CREATE" || action === "UPDATE")
        return reply(
          "stream_" + action.toLowerCase(),
          this.streamInfo(
            this.streams.configure(name, p, action === "UPDATE", now),
          ),
        );
      if (action === "MSG") {
        const s = this.get(tokens[3] ?? "", now);
        if (name === "GET") {
          const row = this.streams.read(s.name, p);
          return reply("stream_msg_get", {
            message: {
              subject: row.subject,
              seq: row.seq,
              time: iso(row.ts),
              data: Buffer.from(row.data).toString("base64"),
              ...(row.hdr.length
                ? { hdrs: Buffer.from(row.hdr).toString("base64") }
                : {}),
            },
          });
        }
        if (name === "DELETE") {
          requireApi(
            !s.config.deny_delete,
            "message delete denied",
            10055,
            403,
          );
          requireApi(
            this.streams.remove(s.name, "seq=?", integer(p.seq, 0)),
            "no message found",
            10037,
            404,
          );
          return reply("stream_msg_delete", { success: true });
        }
      }
      if (action === "INFO")
        return reply("stream_info", this.streamInfo(this.get(name, now), p));
      if (action === "PURGE")
        return reply("stream_purge", {
          success: true,
          purged: this.streams.purge(this.get(name, now), p),
        });
      if (action === "DELETE") {
        const consumers = this.streams.consumers(name);
        this.streams.get(name).db.drop(name);
        return [
          ...reply("stream_delete", { success: true }),
          ...consumers.flatMap((c) => this.unbind(c, "409 Stream Deleted")),
        ];
      }
    }
    if (resource === "CONSUMER") {
      const legacy = action === "DURABLE" && name === "CREATE";
      const s = this.get(legacy ? (tokens[3] ?? "") : name, now);
      const consumer = tokens[legacy ? 4 : 3] ?? "";
      if (action === "CREATE" || legacy) {
        const c = this.consumers.configure(
          s,
          consumer,
          legacy ? "" : tokens.slice(4).join("."),
          p,
          now,
        );
        return reply("consumer_create", this.consumerInfo(c));
      }
      if (action === "LIST" || action === "NAMES") {
        const list = this.streams.consumers(name);
        return action === "LIST"
          ? reply(
              "consumer_list",
              page(list, p, "consumers", 256, (c) => this.consumerInfo(c)),
            )
          : reply(
              "consumer_names",
              page(list, p, "consumers", 1024, (c) => c.name),
            );
      }
      if (action === "INFO")
        return reply(
          "consumer_info",
          this.consumerInfo(this.streams.consumer(name, consumer)),
        );
      if (action === "PAUSE")
        return reply(
          "consumer_pause",
          this.consumers.pause(
            this.streams.consumer(name, consumer),
            p.pause_until,
            now,
          ),
        );
      if (action === "DELETE") {
        const c = this.streams.consumer(s.name, consumer);
        this.consumers.delete(s, consumer);
        return [
          ...reply("consumer_delete", { success: true }),
          ...this.unbind(c, "409 Consumer Deleted"),
        ];
      }
    }
    throw new ApiError("unknown JetStream API subject", 10003, 404);
  }
  private unbind(c: Consumer, reason: string) {
    const key = idOf(c);
    const notifications = (this.pulls.get(key) ?? []).map((p) =>
      endPull(p, reason),
    );
    this.pulls.delete(key);
    this.flow.delete(key);
    this.beatAt.delete(key);
    this.idleSince.delete(key);
    if (c.config.deliver_subject)
      notifications.push(status(c.config.deliver_subject, reason));
    return notifications;
  }
  private pull(
    c: Consumer,
    reply: string,
    data: Buffer,
    now: number,
  ): Output[] {
    if (!reply) return [];
    const value = parseJson(data),
      p = typeof value === "number" ? { batch: value } : object(value);
    const cfg = c.config,
      key = idOf(c),
      queue = this.pulls.get(key) ?? [];
    if (cfg.deliver_subject)
      return [status(reply, "409 Consumer is push based")];
    if (queue.length >= cfg.max_waiting)
      return [status(reply, "409 Exceeded MaxWaiting")];
    const left = integer(p.batch, 1, 1),
      bytes = integer(p.max_bytes, 0),
      expires = nanos(p.expires),
      hb = nanos(p.idle_heartbeat);
    if (cfg.max_batch && left > cfg.max_batch)
      return [status(reply, "409 Exceeded MaxRequestBatch")];
    if (cfg.max_bytes && (!bytes || bytes > cfg.max_bytes))
      return [status(reply, "409 Exceeded MaxRequestMaxBytes")];
    if (cfg.max_expires && (!expires || expires > cfg.max_expires))
      return [status(reply, "409 Exceeded MaxRequestExpires")];
    requireApi(!hb || hb * 2 <= expires, "Invalid Heartbeat");
    const heartbeat = Math.ceil(hb / 1e6);
    queue.push({
      reply,
      left,
      bytes,
      deadline: expires ? now + Math.ceil(expires / 1e6) : Infinity,
      noWait: !!p.no_wait,
      heartbeat,
      beatAt: now + heartbeat,
    });
    this.pulls.set(key, queue);
    return [];
  }
  private pump(now: number) {
    const output: Output[] = [];
    const maintain = now >= this.maintenance;
    if (maintain) this.maintenance = now + 1000;
    const active = new Set<string>();
    let budget = 128,
      bytesLeft = 4 * 1024 * 1024;
    const spend = (size: number) => {
      budget--;
      bytesLeft -= size;
      if (bytesLeft <= 0) budget = 0;
    };
    // Rotate the first consumer after a full batch to give other durables
    // a turn even while one stream is continuously backlogged.
    const jobs = this.streams.list().flatMap((s) => {
      if (maintain || s.config.max_age) this.streams.expire(s, now);
      return this.streams.consumers(s.name).map((c) => ({ s, c }));
    });
    const first = this.resumeAt;
    for (let j = 0; j < jobs.length; j++) {
      const index = (first + j) % jobs.length;
      const { s, c }: { s: Stream; c: Claim } = jobs[index]!;
      if (budget > 0) this.resumeAt = index + 1;
      const key = idOf(c),
        cfg = c.config,
        dest = cfg.deliver_subject,
        group = cfg.deliver_group;
      const queue = this.pulls.get(key);
      active.add(key);
      const bound = dest && this.router.has(dest, group);
      if (cfg.inactive_threshold && !bound && !queue?.length) {
        const since = this.idleSince.get(key) ?? now;
        if (now - since >= cfg.inactive_threshold / 1e6) {
          this.consumers.delete(s, c.name);
          this.idleSince.delete(key);
          this.counts.delete(key);
          continue;
        }
        this.idleSince.set(key, since);
      } else this.idleSince.delete(key);
      // For a limits stream, a publish advances seq and a removal reduces count.
      // Reuse the preceding pump's filtered total only at the same durable
      // cursor. Expiration and ack-based retention can remove rows mid-pump.
      if (
        (bound || queue?.length) &&
        s.config.retention === "limits" &&
        !s.config.max_age
      ) {
        const previous = this.counts.get(key);
        if (
          previous?.seq === s.seq &&
          previous.count === s.count &&
          previous.claim.cursor === c.cursor &&
          previous.claim.delivered === c.delivered &&
          previous.claim.remaining !== undefined
        ) {
          c.remaining = previous.claim.remaining;
        }
        this.counts.set(key, { seq: s.seq, count: s.count, claim: c });
      }
      if (!bound || !cfg.flow_control) this.flow.delete(key);
      if (dest && bound) {
        const hb = cfg.idle_heartbeat / 1e6;
        const flow = cfg.flow_control
          ? (this.flow.get(key) ?? { bytes: 0, reply: "" })
          : undefined;
        if (flow) this.flow.set(key, flow);
        while (budget > 0 && !flow?.reply) {
          const delivery = this.consumers.next(s, c, now, 0);
          if (!delivery || delivery === "tooLarge") break;
          output.push({ route: dest, message: delivery.message, group });
          spend(delivery.size);
          if (flow && (flow.bytes += delivery.size) >= 64 * 1024) {
            flow.reply = "$JS.FC." + key + "." + randomUUID();
            const request = status(dest, "100 FlowControl Request");
            request.message.reply = flow.reply;
            output.push(request);
          }
          if (hb) this.beatAt.set(key, now + hb);
        }
        if (hb && (this.beatAt.get(key) ?? 0) <= now) {
          output.push(heartbeat(dest, c, flow?.reply));
          this.beatAt.set(key, now + hb);
        }
      }
      if (!queue) continue;
      for (let i = 0; i < queue.length;) {
        const pull = queue[i]!;
        if (!this.router.has(pull.reply)) {
          queue.splice(i, 1);
          continue;
        }
        let reason = pull.deadline <= now ? "408 Request Timeout" : "";
        while (!reason && budget > 0 && pull.left) {
          const delivery = this.consumers.next(s, c, now, pull.bytes);
          if (!delivery) {
            if (pull.noWait) reason = "404 No Messages";
            break;
          }
          if (delivery === "tooLarge") {
            reason = "409 Message Size Exceeds MaxBytes";
            break;
          }
          output.push({ route: pull.reply, message: delivery.message });
          pull.left--;
          spend(delivery.size);
          pull.beatAt = now + pull.heartbeat;
          if (pull.bytes && !(pull.bytes -= delivery.size)) {
            if (pull.left) reason = "409 Batch Completed";
            break;
          }
        }
        if (reason || !pull.left) {
          if (reason) output.push(endPull(pull, reason));
          queue.splice(i, 1);
        } else {
          if (pull.heartbeat && now >= pull.beatAt) {
            output.push(heartbeat(pull.reply, c));
            pull.beatAt = now + pull.heartbeat;
          }
          i++;
        }
      }
      if (!queue.length) this.pulls.delete(key);
    }
    for (const [id, queue] of this.pulls)
      if (!active.has(id)) {
        for (const pull of queue)
          output.push(endPull(pull, "409 Consumer Deleted"));
        this.pulls.delete(id);
      }
    for (const cache of [this.beatAt, this.idleSince, this.flow])
      for (const key of cache.keys()) if (!active.has(key)) cache.delete(key);
    this.backlog = !budget;
    return output;
  }
}
