import { randomBytes } from "node:crypto";
import {
  consumerConfig,
  dateValue,
  iso,
  nanos,
  object,
  parseJson,
  patterns,
  requireApi,
  same,
  type ConsumerConfig,
  type Params,
} from "./config.js";
import { addHeaders, empty, type Message } from "./protocol.js";
import {
  filterClause,
  Streams,
  type Consumer,
  type Stored,
  type Stream,
} from "./streams.js";
import { overlaps } from "./subjects.js";

type Pending = {
  seq: number;
  delivery: number;
  firstDelivery: number;
  attempts: number;
  deadline: number;
};
type Claim = Consumer & { remaining?: number; outstanding?: number };
export type Delivery = { message: Message; size: number };
function interval(cfg: ConsumerConfig, attempts: number) {
  return Math.ceil(
    (cfg.backoff?.[Math.min(attempts, cfg.backoff.length) - 1] ??
      cfg.ack_wait) / 1e6,
  );
}
export class Consumers {
  constructor(readonly streams: Streams) {}
  configure(
    s: Stream,
    requested: string,
    suffix: string,
    p: Params,
    now: number,
  ) {
    const args = object(p.config);
    requireApi(
      p.action === undefined ||
        p.action === "" ||
        p.action === "create" ||
        p.action === "update",
      "invalid consumer action",
    );
    const name =
      requested ||
      args.name ||
      args.durable_name ||
      randomBytes(9).toString("hex");
    requireApi(typeof name === "string", "invalid consumer name");
    const cfg = consumerConfig(s.config, name, args);
    requireApi(
      !suffix || ("filter_subject" in cfg && cfg.filter_subject === suffix),
      "consumer filter mismatch",
      10131,
    );
    requireApi(
      !p.stream_name || p.stream_name === s.name,
      "stream mismatch",
      10056,
    );
    const all = this.streams.consumers(s.name);
    const existing = all.find((c) => c.name === name);
    if (existing) {
      if (same(cfg, existing.config)) return existing;
      requireApi(p.action !== "create", "consumer already exists", 10148);
      for (const key of [
        "ack_policy",
        "deliver_policy",
        "opt_start_seq",
        "opt_start_time",
        "durable_name",
      ] as const)
        requireApi(
          cfg[key] === existing.config[key],
          key + " cannot be updated",
          10012,
        );
      requireApi(
        !!cfg.deliver_subject === !!existing.config.deliver_subject,
        "delivery mode cannot be changed",
        10012,
      );
    } else {
      requireApi(p.action !== "update", "consumer does not exist", 10149);
      requireApi(
        s.config.max_consumers < 0 || all.length < s.config.max_consumers,
        "maximum consumers exceeded",
        10026,
      );
    }
    const filters = patterns(cfg);
    if (s.config.retention === "workqueue")
      requireApi(
        !all.some(
          (c) =>
            c.name !== name &&
            patterns(c.config).some((f) => filters.some((g) => overlaps(f, g))),
        ),
        "workqueue consumers must have unique filters",
        10100,
      );
    if (existing) {
      s.db.run(
        "UPDATE consumers SET config=? WHERE stream=? AND name=?",
        JSON.stringify(cfg),
        s.name,
        name,
      );
      return this.streams.consumer(s.name, name);
    }
    const { sql, args: bind } = filterClause(filters);
    let cursor = 0;
    switch (cfg.deliver_policy) {
      case "new":
        cursor = s.seq;
        break;
      case "last":
        cursor =
          (s.db.value(
            "SELECT max(seq) FROM messages WHERE stream=? AND " + sql,
            s.name,
            ...bind,
          ) || s.seq + 1) - 1;
        break;
      case "by_start_sequence":
        cursor = cfg.opt_start_seq! - 1;
        break;
      case "by_start_time":
        cursor =
          (s.db.value(
            "SELECT min(seq) FROM messages WHERE stream=? AND ts>=?",
            s.name,
            dateValue(cfg.opt_start_time),
          ) || s.seq + 1) - 1;
        break;
      case "last_per_subject":
        cursor = s.seq;
        s.db.run(
          "INSERT INTO initial SELECT ?,?,max(seq) FROM messages WHERE stream=? AND " +
            sql +
            " GROUP BY subject",
          s.name,
          name,
          s.name,
          ...bind,
        );
        break;
    }
    s.db.run(
      "INSERT INTO consumers(stream,name,config,created,cursor) VALUES(?,?,?,?,?)",
      s.name,
      name,
      JSON.stringify(cfg),
      now,
      cursor,
    );
    return this.streams.consumer(s.name, name);
  }
  delete(s: Stream, name: string) {
    requireApi(
      s.db.run("DELETE FROM consumers WHERE stream=? AND name=?", s.name, name),
      "consumer not found",
      10014,
      404,
    );
    for (const table of ["pending", "initial"])
      s.db.run(
        "DELETE FROM " + table + " WHERE stream=? AND consumer=?",
        s.name,
        name,
      );
    if (s.config.retention === "interest")
      for (const { seq } of s.db.all<{ seq: number }>(
        "SELECT seq FROM messages WHERE stream=?",
        s.name,
      ))
        this.streams.release(s, seq);
  }
  pause(c: Consumer, until: unknown, now: number) {
    const ms = until ? dateValue(until) : 0;
    if (ms > now) c.config.pause_until = iso(ms);
    else delete c.config.pause_until;
    c.db.run(
      "UPDATE consumers SET config=? WHERE stream=? AND name=?",
      JSON.stringify(c.config),
      c.stream,
      c.name,
    );
    return {
      paused: ms > now,
      pause_until: iso(ms),
      pause_remaining: Math.max(ms - now, 0) * 1e6,
    };
  }
  private remaining(c: Consumer) {
    const { sql, args } = filterClause(patterns(c.config));
    return (
      c.db.value(
        "SELECT count(*) FROM messages WHERE stream=? AND seq>? AND " + sql,
        c.stream,
        c.cursor,
        ...args,
      ) +
      c.db.value(
        "SELECT count(*) FROM initial WHERE stream=? AND consumer=?",
        c.stream,
        c.name,
      )
    );
  }
  info(c: Consumer, waiting: number, bound: boolean) {
    const { stream, name, config } = c;
    const paused =
      !!config.pause_until && Date.parse(config.pause_until) > Date.now();
    return {
      stream_name: stream,
      name,
      config,
      created: iso(c.created),
      ts: iso(Date.now()),
      delivered: {
        consumer_seq: c.delivered,
        stream_seq: c.lastStream,
        ...(c.lastActive ? { last_active: iso(c.lastActive) } : {}),
      },
      ack_floor: {
        consumer_seq: c.ackD,
        stream_seq: c.ackS,
        ...(c.lastAck ? { last_active: iso(c.lastAck) } : {}),
      },
      num_pending: this.remaining(c),
      num_waiting: waiting,
      push_bound: bound,
      paused,
      num_ack_pending: c.db.value(
        "SELECT count(*) FROM pending WHERE stream=? AND consumer=?",
        stream,
        name,
      ),
      num_redelivered: c.db.value(
        "SELECT count(*) FROM pending WHERE stream=? AND consumer=? AND attempts>1",
        stream,
        name,
      ),
    };
  }
  // Claim the delivery and persist its deadline before exposing the frame.
  next(
    s: Stream,
    c: Claim,
    now: number,
    maxBytes: number,
  ): Delivery | "tooLarge" | undefined {
    const { stream, name, config: cfg } = c;
    if (cfg.pause_until && Date.parse(cfg.pause_until) > now) return;
    let retry: Pending | undefined;
    while (
      (retry = c.db.one<Pending>(
        "SELECT * FROM pending WHERE stream=? AND consumer=? AND deadline<=? ORDER BY deadline,seq LIMIT 1",
        stream,
        name,
        now,
      ))
    ) {
      if (cfg.max_deliver < 0 || retry.attempts < cfg.max_deliver) break;
      c.db.run(
        "DELETE FROM pending WHERE stream=? AND consumer=? AND seq=?",
        stream,
        name,
        retry.seq,
      );
      if (c.outstanding) c.outstanding--;
      this.streams.advanceFloor(c);
    }
    let row: Stored | undefined;
    let initial = 0;
    if (retry) row = this.streams.read(stream, { seq: retry.seq });
    else {
      if (cfg.max_ack_pending > 0) {
        c.outstanding ??= c.db.value(
          "SELECT count(*) FROM pending WHERE stream=? AND consumer=?",
          stream,
          name,
        );
        if (c.outstanding >= cfg.max_ack_pending) return;
      }
      if (cfg.deliver_policy === "last_per_subject")
        initial = c.db.value(
          "SELECT min(seq) FROM initial WHERE stream=? AND consumer=?",
          stream,
          name,
        );
      if (initial) row = this.streams.read(stream, { seq: initial });
      else {
        const { sql, args } = filterClause(patterns(cfg));
        row = c.db.one<Stored>(
          "SELECT * FROM messages WHERE stream=? AND seq>? AND " +
            sql +
            " ORDER BY seq LIMIT 1",
          stream,
          c.cursor,
          ...args,
        );
      }
    }
    if (!row) {
      if (c.cursor < s.seq) {
        c.cursor = s.seq;
        c.db.run(
          "UPDATE consumers SET cursor=? WHERE stream=? AND name=?",
          s.seq,
          stream,
          name,
        );
      }
      return;
    }
    const { seq, subject, ts } = row;
    const attempts = (retry?.attempts ?? 0) + 1;
    // Each pump loads a fresh consumer inside one transaction. Count filtered
    // messages once per batch, then decrement only on successful first delivery.
    c.remaining ??= this.remaining(c);
    const pending = c.remaining - (retry ? 0 : 1);
    const delivery = c.delivered + 1;
    const reply = [
      "$JS",
      "ACK",
      stream,
      name,
      attempts,
      seq,
      delivery,
      String(ts) + "000000",
      pending,
    ].join(".");
    const data = cfg.headers_only ? empty : Buffer.from(row.data);
    const headers = cfg.headers_only
      ? addHeaders(row.hdr, { "Nats-Msg-Size": row.data.length })
      : Buffer.from(row.hdr);
    const size =
      data.length +
      headers.length +
      Buffer.byteLength(subject) +
      Buffer.byteLength(reply);
    if (maxBytes && size > maxBytes) return "tooLarge";
    c.remaining = pending;
    if (!retry && c.outstanding !== undefined) c.outstanding++;
    if (initial)
      c.db.run(
        "DELETE FROM initial WHERE stream=? AND consumer=? AND seq=?",
        stream,
        name,
        seq,
      );
    if (!retry && !initial) c.cursor = seq;
    c.delivered = delivery;
    c.lastStream = Math.max(seq, c.lastStream);
    c.lastActive = now;
    c.db.run(
      "UPDATE consumers SET cursor=?,delivered=?,lastStream=?,lastActive=? WHERE stream=? AND name=?",
      c.cursor,
      delivery,
      c.lastStream,
      now,
      stream,
      name,
    );
    if (cfg.ack_policy !== "none") {
      c.db.run(
        "INSERT OR REPLACE INTO pending VALUES(?,?,?,?,?,?,?)",
        stream,
        name,
        seq,
        delivery,
        retry?.firstDelivery ?? delivery,
        attempts,
        now + interval(cfg, attempts),
      );
    } else {
      this.streams.advanceFloor(c);
      this.streams.release(s, seq);
    }
    return { message: { subject, reply, data, headers }, size };
  }
  ack(m: Message, now: number) {
    const t = m.subject.split(".");
    requireApi(t.length === 9, "invalid ack subject");
    const stream = t[2]!,
      name = t[3]!,
      seq = Number(t[5]),
      delivery = Number(t[6]);
    requireApi(
      Number.isSafeInteger(seq) && Number.isSafeInteger(delivery),
      "invalid ack sequence",
    );
    const c = this.streams.consumer(stream, name);
    const row = c.db.one<Pending>(
      "SELECT * FROM pending WHERE stream=? AND consumer=? AND seq=?",
      stream,
      name,
      seq,
    );
    if (!row || delivery > row.delivery) return;
    const op = m.data.toString().trim();
    if (op === "+WPI" || op.startsWith("-NAK")) {
      if (delivery !== row.delivery) return;
      let delay = op === "+WPI" ? interval(c.config, row.attempts) : 0;
      if (op.startsWith("-NAK ")) {
        const p = parseJson(Buffer.from(op.slice(5)));
        delay = Math.ceil(
          nanos(typeof p === "number" ? p : object(p).delay) / 1e6,
        );
      }
      c.db.run(
        "UPDATE pending SET deadline=? WHERE stream=? AND consumer=? AND seq=?",
        now + delay,
        stream,
        name,
        seq,
      );
      return;
    }
    requireApi(
      !op || op === "+ACK" || op.startsWith("+NXT") || op.startsWith("+TERM"),
      "invalid acknowledgment",
    );
    const all = c.config.ack_policy === "all" && !op.startsWith("+TERM");
    const done = c.db.all<{ seq: number }>(
      "DELETE FROM pending WHERE stream=? AND consumer=? AND seq" +
        (all ? "<=" : "=") +
        "? RETURNING seq",
      stream,
      name,
      seq,
    );
    c.db.run(
      "UPDATE consumers SET lastAck=? WHERE stream=? AND name=?",
      now,
      stream,
      name,
    );
    this.streams.advanceFloor(c);
    const s = this.streams.get(stream);
    for (const item of done) this.streams.release(s, item.seq);
    return op.startsWith("+NXT")
      ? { c, payload: Buffer.from(op.slice(4).trim()) }
      : undefined;
  }
}
