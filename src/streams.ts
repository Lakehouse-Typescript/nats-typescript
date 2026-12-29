import type { SQLInputValue } from "node:sqlite";
import {
  ApiError,
  integer,
  iso,
  patterns,
  requireApi,
  same,
  streamConfig,
  type ConsumerConfig,
  type Params,
  type StreamConfig,
} from "./config.js";
import { fields, type Message } from "./protocol.js";
import { Storage } from "./storage.js";
import { matches, overlaps, validSubject } from "./subjects.js";

export type Stream = {
  db: Storage;
  name: string;
  config: StreamConfig;
  created: number;
  seq: number;
  lastTime: number;
  lastId: string;
  bytes: number;
  count: number;
};
export type Stored = {
  stream: string;
  seq: number;
  subject: string;
  ts: number;
  data: Uint8Array;
  hdr: Uint8Array;
  size: number;
};
export type Consumer = {
  db: Storage;
  stream: string;
  name: string;
  config: ConsumerConfig;
  created: number;
  cursor: number;
  delivered: number;
  lastStream: number;
  ackD: number;
  ackS: number;
  lastActive: number;
  lastAck: number;
};
type Encoded<T> = Omit<T, "config" | "db"> & { config: string };
function decode<T extends Stream | Consumer>(row: Encoded<T>, db: Storage): T {
  return { ...row, db, config: JSON.parse(row.config) } as T;
}
export function filterClause(f: string[]) {
  if (f.includes(">")) return { sql: "1", args: [] };
  return {
    sql:
      "(" +
      f
        .map((x) =>
          /[* >]/.test(x) ? "subject_match(?,subject)" : "subject=?",
        )
        .join(" OR ") +
      ")",
    args: f,
  };
}

export class Streams {
  constructor(
    private file: Storage,
    readonly replicas: number,
    private memory?: Storage,
  ) {}
  get stores() {
    return this.memory ? [this.file, this.memory] : [this.file];
  }
  private storage(name: string) {
    return this.memory?.value("SELECT 1 FROM streams WHERE name=?", name)
      ? this.memory
      : this.file;
  }
  list() {
    return this.stores
      .flatMap((db) =>
        db
          .all<Encoded<Stream>>("SELECT * FROM streams")
          .map((row) => decode<Stream>(row, db)),
      )
      .sort((a, b) => a.name.localeCompare(b.name));
  }
  get(name: string) {
    const db = this.storage(name);
    const row = db.one<Encoded<Stream>>(
      "SELECT * FROM streams WHERE name=?",
      name,
    );
    requireApi(row, "stream not found", 10059, 404);
    return decode<Stream>(row, db);
  }
  consumers(name: string) {
    const db = this.storage(name);
    return db
      .all<Encoded<Consumer>>(
        "SELECT * FROM consumers WHERE stream=? ORDER BY name",
        name,
      )
      .map((row) => decode<Consumer>(row, db));
  }
  consumer(stream: string, name: string) {
    const db = this.storage(stream);
    const row = db.one<Encoded<Consumer>>(
      "SELECT * FROM consumers WHERE stream=? AND name=?",
      stream,
      name,
    );
    if (!row) {
      this.get(stream);
      throw new ApiError("consumer not found", 10014, 404);
    }
    return decode<Consumer>(row, db);
  }
  configure(name: string, p: Params, update: boolean, now: number) {
    const all = this.list();
    const old = all.find((x) => x.name === name);
    const cfg = streamConfig(
      name,
      update && old ? { ...old.config, ...p } : p,
      this.replicas,
    );
    const db =
      cfg.storage === "memory" && this.memory ? this.memory : this.file;
    if (old && !update) {
      requireApi(
        same(cfg, old.config),
        "stream name already in use with a different configuration",
        10058,
      );
      return old;
    }
    requireApi(
      !all.some(
        (s) =>
          s.name !== name &&
          s.config.subjects.some((x) =>
            cfg.subjects.some((y) => overlaps(x, y)),
          ),
      ),
      "subjects overlap with an existing stream",
      10065,
    );
    if (update) {
      requireApi(old, "stream not found", 10059, 404);
      requireApi(
        cfg.storage === old.config.storage &&
          cfg.retention === old.config.retention &&
          cfg.first_seq === old.config.first_seq,
        "storage, retention and first sequence are immutable",
        10052,
      );
      requireApi(
        (!old.config.deny_delete || cfg.deny_delete) &&
          (!old.config.deny_purge || cfg.deny_purge),
        "stream protections are permanent",
        10052,
      );
      db.run(
        "UPDATE streams SET config=? WHERE name=?",
        JSON.stringify(cfg),
        name,
      );
      this.trim(this.get(name));
    } else {
      db.run(
        "INSERT INTO streams(name,config,created,seq) VALUES(?,?,?,?)",
        name,
        JSON.stringify(cfg),
        now,
        cfg.first_seq - 1,
      );
    }
    return this.get(name);
  }
  info(s: Stream, p: Params) {
    const db = s.db;
    const first = db.one<{ seq: number; ts: number }>(
      "SELECT seq,ts FROM messages WHERE stream=? ORDER BY seq LIMIT 1",
      s.name,
    );
    const subjects = p.subjects_filter;
    const first_seq = first?.seq ?? s.seq + 1;
    const state: Params = {
      messages: s.count,
      bytes: s.bytes,
      first_seq,
      first_ts: iso(first?.ts ?? 0),
      last_seq: s.seq,
      last_ts: iso(s.lastTime),
      num_subjects: db.value(
        "SELECT count(DISTINCT subject) FROM messages WHERE stream=?",
        s.name,
      ),
      consumer_count: db.value(
        "SELECT count(*) FROM consumers WHERE stream=?",
        s.name,
      ),
      num_deleted: s.seq - first_seq + 1 - s.count,
    };
    if (subjects) {
      requireApi(validSubject(subjects, true), "invalid subject filter");
      const rows = db.all<{ subject: string; n: number }>(
        "SELECT subject,count(*) n FROM messages WHERE stream=? AND subject_match(?,subject) GROUP BY subject",
        s.name,
        subjects,
      );
      state.subjects = Object.fromEntries(
        rows.map((row) => [row.subject, row.n]),
      );
    }
    if (p.deleted_details && Number(state.num_deleted) > 0) {
      const deleted: number[] = [];
      let expected = first_seq;
      for (const { seq } of db.all<{ seq: number }>(
        "SELECT seq FROM messages WHERE stream=? ORDER BY seq",
        s.name,
      )) {
        while (expected < seq && deleted.length < 100000)
          deleted.push(expected++);
        expected = seq + 1;
      }
      while (expected <= s.seq && deleted.length < 100000)
        deleted.push(expected++);
      state.deleted = deleted;
    }
    return {
      config: s.config,
      created: iso(s.created),
      state,
      ts: iso(Date.now()),
    };
  }
  read(name: string, p: Params) {
    const db = this.storage(name);
    const seq = integer(p.seq, 0);
    const last = p.last_by_subj;
    const next = p.next_by_subj;
    requireApi(
      !(last && (seq || next)) && !!(last || next || seq),
      "invalid message get request",
    );
    let row: Stored | undefined;
    if (last || next) {
      const filter = last || next;
      requireApi(validSubject(filter, true), "invalid subject");
      const { sql, args } = filterClause([filter]);
      row = db.one<Stored>(
        "SELECT * FROM messages WHERE stream=? AND seq>=? AND " +
          sql +
          " ORDER BY seq " +
          (last ? "DESC" : "ASC") +
          " LIMIT 1",
        name,
        seq,
        ...args,
      );
    } else
      row = db.one<Stored>(
        "SELECT * FROM messages WHERE stream=? AND seq=?",
        name,
        seq,
      );
    requireApi(row, "no message found", 10037, 404);
    return row;
  }
  remove(name: string, where: string, ...args: SQLInputValue[]) {
    const db = this.storage(name);
    const rows = db.all<{ seq: number; size: number }>(
      "DELETE FROM messages WHERE stream=? AND " +
        where +
        " RETURNING seq,size",
      name,
      ...args,
    );
    if (!rows.length) return 0;
    db.run(
      "UPDATE streams SET bytes=bytes-?,count=count-? WHERE name=?",
      rows.reduce((total, r) => total + r.size, 0),
      rows.length,
      name,
    );
    for (const table of ["pending", "initial"]) {
      const changed =
        rows.length < 10
          ? rows.reduce(
              (n, r) =>
                n +
                db.run(
                  "DELETE FROM " + table + " WHERE stream=? AND seq=?",
                  name,
                  r.seq,
                ),
              0,
            )
          : db.run(
              "DELETE FROM " +
                table +
                " WHERE stream=? AND seq NOT IN (SELECT seq FROM messages WHERE stream=?)",
              name,
              name,
            );
      if (table === "pending" && changed)
        for (const c of this.consumers(name)) this.advanceFloor(c);
    }
    return rows.length;
  }
  advanceFloor(c: Consumer) {
    const db = c.db;
    const oldest = db.one<{ seq: number; delivery: number }>(
      "SELECT seq,firstDelivery delivery FROM pending WHERE stream=? AND consumer=? ORDER BY seq LIMIT 1",
      c.stream,
      c.name,
    );
    const d = oldest?.delivery ? oldest.delivery - 1 : c.delivered;
    if (oldest?.seq && d <= c.ackD) return;
    const s = oldest?.seq ? oldest.seq - 1 : c.lastStream;
    db.run(
      "UPDATE consumers SET ackD=max(ackD,?),ackS=max(ackS,?) WHERE stream=? AND name=?",
      d,
      s,
      c.stream,
      c.name,
    );
  }
  purge(s: Stream, p: Params) {
    requireApi(!s.config.deny_purge, "purge denied", 10110, 403);
    const keep = integer(p.keep, 0),
      seq = integer(p.seq, 0);
    requireApi(!keep || !seq, "keep and seq are mutually exclusive");
    const filter = p.filter || ">";
    requireApi(validSubject(filter, true), "invalid purge filter");
    const { sql, args } = filterClause([filter]);
    return this.remove(
      s.name,
      "seq IN (SELECT seq FROM messages WHERE stream=? AND seq<? AND " +
        sql +
        " ORDER BY seq DESC LIMIT -1 OFFSET ?)",
      s.name,
      seq || Number.MAX_SAFE_INTEGER,
      ...args,
      keep,
    );
  }
  expire(s: Stream, now: number) {
    const db = s.db;
    const { max_age, duplicate_window } = s.config;
    if (max_age) this.remove(s.name, "ts<=?", now - Math.ceil(max_age / 1e6));
    db.run(
      "DELETE FROM dedup WHERE stream=? AND ts<=?",
      s.name,
      now - Math.ceil(duplicate_window / 1e6),
    );
  }
  private trim(s: Stream, subject?: string) {
    const db = s.db;
    const { max_msgs, max_bytes, max_msgs_per_subject: per } = s.config;
    if (per > 0) {
      if (subject)
        this.remove(
          s.name,
          "seq <= (SELECT seq FROM messages WHERE stream=? AND subject=? ORDER BY seq DESC LIMIT 1 OFFSET ?) AND subject=?",
          s.name,
          subject,
          per,
          subject,
        );
      else
        this.remove(
          s.name,
          "seq IN (SELECT seq FROM (SELECT seq,row_number() OVER(PARTITION BY subject ORDER BY seq DESC) n FROM messages WHERE stream=?) WHERE n>?)",
          s.name,
          per,
        );
    }
    if (max_msgs > 0 && s.count > max_msgs)
      this.remove(
        s.name,
        "seq <= (SELECT seq FROM messages WHERE stream=? ORDER BY seq DESC LIMIT 1 OFFSET ?)",
        s.name,
        max_msgs,
      );
    if (max_bytes > 0 && s.bytes > max_bytes) {
      let excess = this.get(s.name).bytes - max_bytes;
      while (excess > 0) {
        const rows = db.all<{ seq: number; size: number }>(
          "SELECT seq,size FROM messages WHERE stream=? ORDER BY seq LIMIT 1024",
          s.name,
        );
        let last = 0;
        for (const row of rows) {
          last = row.seq;
          excess -= row.size;
          if (excess <= 0) break;
        }
        if (!last) throw new Error("Stream byte accounting mismatch");
        this.remove(s.name, "seq<=?", last);
      }
    }
  }
  publish(s: Stream, m: Message, now: number) {
    const db = s.db;
    const { name, config: cfg } = s,
      { subject, data, headers } = m;
    const h = fields(headers),
      id = h.get("nats-msg-id") ?? "";
    if (id) {
      const row = db.one<{ seq: number }>(
        "SELECT seq FROM dedup WHERE stream=? AND id=? AND ts>?",
        name,
        id,
        now - Math.ceil(cfg.duplicate_window / 1e6),
      );
      if (row) return { stream: name, seq: row.seq, duplicate: true };
    }
    if (h.has("nats-expected-stream"))
      requireApi(
        h.get("nats-expected-stream") === name,
        "expected stream does not match",
        10060,
      );
    if (h.has("nats-expected-last-msg-id"))
      requireApi(
        h.get("nats-expected-last-msg-id") === s.lastId,
        "wrong last msg ID",
        10070,
      );
    const expected = (key: string, seq: number) => {
      if (h.has(key))
        requireApi(
          h.get(key) === String(seq),
          "wrong last sequence: " + seq,
          10071,
        );
    };
    expected("nats-expected-last-sequence", s.seq);
    if (h.has("nats-expected-last-subject-sequence")) {
      const pattern =
        h.get("nats-expected-last-subject-sequence-subject") ?? subject;
      requireApi(validSubject(pattern, true), "invalid expected subject");
      const { sql, args } = filterClause([pattern]);
      expected(
        "nats-expected-last-subject-sequence",
        db.value(
          "SELECT max(seq) FROM messages WHERE stream=? AND " + sql,
          name,
          ...args,
        ),
      );
    }
    const len = data.length + headers.length;
    const size =
      len +
      Buffer.byteLength(subject) +
      (cfg.storage === "file" ? (headers.length ? 34 : 30) : 16);
    requireApi(
      cfg.max_msg_size < 0 || len <= cfg.max_msg_size,
      "message size exceeds maximum allowed",
      10054,
    );
    requireApi(
      cfg.max_bytes < 0 || size <= cfg.max_bytes,
      "message size exceeds maximum bytes",
      10054,
    );
    const rollup = h.get("nats-rollup");
    if (rollup) {
      requireApi(
        cfg.allow_rollup_hdrs &&
          !cfg.deny_purge &&
          (rollup === "sub" || rollup === "all"),
        "rollup not permitted",
        10111,
      );
      if (rollup === "all") this.remove(name, "1");
      else this.remove(name, "subject=?", subject);
      s = this.get(name);
    }
    if (cfg.discard === "new") {
      if (cfg.discard_new_per_subject) {
        requireApi(
          db.value(
            "SELECT count(*) FROM messages WHERE stream=? AND subject=?",
            name,
            subject,
          ) < cfg.max_msgs_per_subject,
          "maximum messages per subject exceeded",
          10077,
          503,
        );
      }
      requireApi(
        cfg.max_msgs < 0 || s.count < cfg.max_msgs,
        "maximum messages exceeded",
        10077,
        503,
      );
      requireApi(
        cfg.max_bytes < 0 || s.bytes + size <= cfg.max_bytes,
        "maximum bytes exceeded",
        10077,
        503,
      );
    }
    const seq = s.seq + 1;
    requireApi(
      Number.isSafeInteger(seq),
      "stream sequence exhausted",
      10077,
      503,
    );
    db.run(
      "UPDATE streams SET seq=?,lastTime=?,lastId=? WHERE name=?",
      seq,
      now,
      id,
      name,
    );
    if (id)
      db.run(
        "INSERT OR REPLACE INTO dedup VALUES(?,?,?,?)",
        name,
        id,
        seq,
        now,
      );
    if (
      cfg.retention !== "interest" ||
      this.consumers(name).some((c) =>
        patterns(c.config).some((x) => matches(x, subject)),
      )
    ) {
      db.run(
        "INSERT INTO messages VALUES(?,?,?,?,?,?,?)",
        name,
        seq,
        subject,
        now,
        data,
        headers,
        size,
      );
      db.run(
        "UPDATE streams SET bytes=bytes+?,count=count+1 WHERE name=?",
        size,
        name,
      );
      this.trim({ ...s, bytes: s.bytes + size, count: s.count + 1 }, subject);
    }
    return { stream: name, seq };
  }
  release(s: Stream, seq: number) {
    const db = s.db;
    if (s.config.retention === "limits") return;
    if (s.config.retention === "interest") {
      const m = db.one<{ subject: string }>(
        "SELECT subject FROM messages WHERE stream=? AND seq=?",
        s.name,
        seq,
      );
      if (
        !m ||
        this.consumers(s.name).some(
          (c) =>
            patterns(c.config).some((x) => matches(x, m.subject)) &&
            (c.cursor < seq ||
              db.value(
                "SELECT 1 FROM pending WHERE stream=? AND consumer=? AND seq=? UNION ALL SELECT 1 FROM initial WHERE stream=? AND consumer=? AND seq=?",
                s.name,
                c.name,
                seq,
                s.name,
                c.name,
                seq,
              )),
        )
      )
        return;
    }
    this.remove(s.name, "seq=?", seq);
  }
}
