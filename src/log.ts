import {
  closeSync,
  fstatSync,
  openSync,
  readSync,
  rmSync,
  writeSync,
} from "node:fs";
import { join } from "node:path";
import { Storage, tables } from "./storage.js";

export interface Entry {
  term: number;
  data: string;
}
export interface Checkpoint {
  index: number;
  term: number;
  offset: number;
  data: string;
  last: boolean;
}
interface HardState {
  term: number;
  vote: string;
  applied: number;
  base: number;
  baseTerm: number;
}

export class SnapshotReader {
  private fd: number;
  private offset = 0;
  private size: number;
  constructor(
    private path: string,
    db: Storage,
    readonly index: number,
    readonly term: number,
  ) {
    rmSync(path, { force: true });
    // Transfer only committed application state. Election metadata and the
    // retained log are local to each member and can dwarf a compacted stream.
    db.run("ATTACH DATABASE ? AS outgoing", path);
    try {
      db.transaction(() => {
        for (const table of tables)
          db.db.exec(
            "CREATE TABLE outgoing." +
              table +
              " AS SELECT * FROM main." +
              table,
          );
      });
    } finally {
      db.run("DETACH DATABASE outgoing");
    }
    this.fd = openSync(path, "r");
    this.size = fstatSync(this.fd).size;
  }
  chunk(): Checkpoint {
    const buffer = Buffer.allocUnsafe(
      Math.min(512 * 1024, this.size - this.offset),
    );
    const n = readSync(this.fd, buffer, 0, buffer.length, this.offset);
    if (!n) throw new Error("Unexpected end of snapshot");
    return {
      index: this.index,
      term: this.term,
      offset: this.offset,
      data: buffer.subarray(0, n).toString("base64"),
      last: this.offset + n === this.size,
    };
  }
  advance(chunk: Checkpoint) {
    this.offset += Buffer.byteLength(chunk.data, "base64");
  }
  close() {
    closeSync(this.fd);
    rmSync(this.path, { force: true });
  }
}

/** Persistent Raft state. Applying a committed prefix and advancing its index
 * share one transaction, including after an interrupted process restart. */
export class Log {
  state: HardState;
  last: number;
  private receiving:
    { index: number; term: number; offset: number; fd: number } | undefined;
  private incoming: string;
  constructor(
    private db: Storage,
    private dir: string,
    private retain: number,
  ) {
    db.db.exec(`CREATE TABLE IF NOT EXISTS hard_state(
      id INTEGER PRIMARY KEY, term INTEGER, vote TEXT, applied INTEGER, base INTEGER, baseTerm INTEGER);
      INSERT OR IGNORE INTO hard_state VALUES(1,0,'',0,0,0);
      CREATE TABLE IF NOT EXISTS raft_log(idx INTEGER PRIMARY KEY,term INTEGER,data BLOB);`);
    this.state = db.one<HardState>("SELECT * FROM hard_state")!;
    this.last = db.value("SELECT max(idx) FROM raft_log") || this.state.base;
    this.incoming = join(dir, "incoming.sqlite");
    rmSync(this.incoming, { force: true });
  }
  vote(term: number, id: string) {
    this.db.run("UPDATE hard_state SET term=?,vote=?", term, id);
    this.state.term = term;
    this.state.vote = id;
  }
  term(index: number) {
    if (index === this.state.base) return this.state.baseTerm;
    return this.db.value("SELECT term FROM raft_log WHERE idx=?", index);
  }
  append(data: Uint8Array) {
    this.db.run(
      "INSERT INTO raft_log VALUES(?,?,?)",
      this.last + 1,
      this.state.term,
      data,
    );
    return ++this.last;
  }
  entries(next: number): Entry[] {
    const entries: Entry[] = [];
    let bytes = 0;
    for (
      let i = next;
      i <= this.last && entries.length < 64 && bytes < 1024 * 1024;
      i++
    ) {
      const row = this.db.one<{ term: number; data: Uint8Array }>(
        "SELECT term,data FROM raft_log WHERE idx=?",
        i,
      )!;
      entries.push({
        term: row.term,
        data: Buffer.from(row.data).toString("base64"),
      });
      bytes += row.data.length;
    }
    return entries;
  }
  // Only truncate on an actual term conflict. A delayed heartbeat may cover
  // a shorter prefix than one the follower already persisted.
  receive(prev: number, entries: Entry[], commit: number) {
    this.db.transaction(() => {
      let index = prev;
      for (const entry of entries) {
        index++;
        if (index <= this.last) {
          if (this.term(index) === entry.term) continue;
          if (index <= this.state.applied)
            throw new Error("Conflicting committed entry");
          this.db.run("DELETE FROM raft_log WHERE idx>=?", index);
          this.last = index - 1;
        }
        this.db.run(
          "INSERT INTO raft_log VALUES(?,?,?)",
          index,
          entry.term,
          Buffer.from(entry.data, "base64"),
        );
        this.last = index;
      }
      this.apply(Math.min(commit, index));
    });
  }
  commit(index: number) {
    this.db.transaction(() => this.apply(index));
  }
  private apply(index: number) {
    const state = this.state;
    if (index <= state.applied) return;
    for (let i = state.applied + 1; i <= index; i++) {
      const row = this.db.one<{ data: Uint8Array }>(
        "SELECT data FROM raft_log WHERE idx=?",
        i,
      );
      if (!row || (row.data.length && !this.db.db.applyChangeset(row.data)))
        throw new Error("Failed to apply entry " + i);
    }
    if (index - state.base >= this.retain * 2) {
      state.base = index - this.retain;
      state.baseTerm = this.db.value(
        "SELECT term FROM raft_log WHERE idx=?",
        state.base,
      );
      this.db.run("DELETE FROM raft_log WHERE idx<=?", state.base);
    }
    state.applied = index;
    this.db.run(
      "UPDATE hard_state SET applied=?,base=?,baseTerm=?",
      index,
      state.base,
      state.baseTerm,
    );
  }
  snapshot(peer: string) {
    const index = this.state.applied;
    return new SnapshotReader(
      join(this.dir, "outgoing-" + peer + ".sqlite"),
      this.db,
      index,
      this.term(index),
    );
  }
  install(chunk: Checkpoint) {
    if (chunk.index <= this.state.applied) return true;
    if (chunk.offset === 0) {
      this.discard();
      this.receiving = {
        index: chunk.index,
        term: chunk.term,
        offset: 0,
        fd: openSync(this.incoming, "w", 0o600),
      };
    }
    const r = this.receiving;
    if (
      !r ||
      r.index !== chunk.index ||
      r.term !== chunk.term ||
      r.offset !== chunk.offset
    )
      return false;
    const bytes = Buffer.from(chunk.data, "base64");
    for (let i = 0; i < bytes.length;)
      i += writeSync(r.fd, bytes, i, bytes.length - i);
    r.offset += bytes.length;
    if (!chunk.last) return true;
    closeSync(r.fd);
    this.receiving = undefined;
    this.db.run("ATTACH DATABASE ? AS checkpoint", this.incoming);
    try {
      this.db.transaction(() => {
        for (const table of tables) {
          this.db.run("DELETE FROM main." + table);
          this.db.run(
            "INSERT INTO main." + table + " SELECT * FROM checkpoint." + table,
          );
        }
        this.db.run("DELETE FROM raft_log");
        this.db.run(
          "UPDATE hard_state SET base=?,baseTerm=?,applied=?",
          r.index,
          r.term,
          r.index,
        );
      });
      this.state.applied = this.state.base = this.last = r.index;
      this.state.baseTerm = r.term;
    } finally {
      this.db.run("DETACH DATABASE checkpoint");
      rmSync(this.incoming, { force: true });
    }
    return true;
  }
  discard() {
    if (!this.receiving) return;
    closeSync(this.receiving.fd);
    this.receiving = undefined;
    rmSync(this.incoming, { force: true });
  }
}
