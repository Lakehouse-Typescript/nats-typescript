import type { Socket } from "node:net";
import { performance } from "node:perf_hooks";
import type { Broker } from "./broker.js";
import { Log, type SnapshotReader } from "./log.js";
import { Peers, type Reply, type Rpc } from "./peers.js";
import type { ClusterMember, ClusterOptions } from "./options.js";
import type { Storage } from "./storage.js";
import { empty } from "./protocol.js";

type Role = "leader" | "candidate" | "follower";
interface Progress {
  member: ClusterMember;
  next: number;
  match: number;
  contact: number;
  round: number;
  busy: boolean;
  snapshot?: SnapshotReader | undefined;
}
interface Pending {
  index: number;
  round: number;
  resolve: () => void;
  reject: (e: Error) => void;
}
const now = () => performance.now();
const heartbeat = 80,
  quorumTimeout = 650;

export class Cluster {
  private readonly peers: Peers;
  private readonly log: Log;
  private readonly others: ClusterMember[];
  private readonly quorum: number;
  private role: Role = "follower";
  private leader = "";
  private ready = false;
  private timer: NodeJS.Timeout | undefined;
  private stopped = false;
  private election = 0;
  private lastHeartbeat = 0;
  private lastLeader = -Infinity;
  private since = 0;
  private campaign = 0;
  private round = 0;
  private barrier = 0;
  private followers: Progress[] = [];
  private pending: Pending | undefined;
  private waiting = new Map<Socket, number>();
  constructor(
    private cfg: ClusterOptions,
    private db: Storage,
    dir: string,
    private broker: Broker,
    private fail: (e: unknown) => void,
  ) {
    this.log = new Log(db, dir, cfg.retainEntries ?? 4096);
    this.peers = new Peers(cfg, fail);
    this.others = cfg.members.filter((m) => m.id !== cfg.id);
    this.quorum = Math.floor(cfg.members.length / 2) + 1;
  }
  async start() {
    await this.peers.listen(
      (id, rpc) => this.receive(id, rpc),
      (s) => {
        if (this.role === "leader" && this.ready) this.broker.accept(s);
        else s.destroy();
      },
    );
    this.reset();
    this.timer = setInterval(() => {
      try {
        this.tick();
      } catch (e) {
        this.fail(e);
      }
    }, 20);
    this.timer.unref();
  }
  get status() {
    return {
      id: this.cfg.id,
      role: this.role,
      leader: this.leader || null,
      ready: this.ready,
      term: this.term,
      commitIndex: this.log.state.applied,
      lastIndex: this.log.last,
      baseIndex: this.log.state.base,
    };
  }
  clusterInfo() {
    return {
      name: this.cfg.name,
      leader: this.cfg.id,
      replicas: this.followers.map((f) => ({
        name: f.member.id,
        current:
          f.match >= this.log.state.applied &&
          now() - f.contact < quorumTimeout,
        offline: now() - f.contact >= quorumTimeout,
        active: Math.round((now() - (f.contact || this.since)) * 1e6),
        lag: Math.max(0, this.log.state.applied - f.match),
      })),
    };
  }
  private get term() {
    return this.log.state.term;
  }
  private reset() {
    this.election = now() + 700 + Math.random() * 550;
  }
  accept(s: Socket) {
    if (this.stopped) {
      s.destroy();
      return;
    }
    if (this.ready && this.leader) {
      if (this.role === "leader") this.broker.accept(s);
      else
        this.peers.forward(
          s,
          this.others.find((m) => m.id === this.leader)!,
        );
    } else {
      this.waiting.set(s, now() + 3000);
      s.on("close", () => this.waiting.delete(s));
    }
  }
  private tick() {
    const t = now();
    if (this.role === "leader") {
      if (
        t - this.since > quorumTimeout &&
        this.followers.filter(
          (f) => f.contact > 0 && t - f.contact < quorumTimeout,
        ).length +
          1 <
          this.quorum
      ) {
        this.follow(this.term);
      } else if (t - this.lastHeartbeat >= heartbeat) this.broadcast();
    } else if (t >= this.election) this.elect(true);
    for (const [socket, end] of this.waiting)
      if (this.ready || t >= end) {
        this.waiting.delete(socket);
        if (this.ready) this.accept(socket);
        else socket.destroy();
      }
  }
  private follow(term: number) {
    this.peers.resetRoutes();
    if (term > this.term) this.log.vote(term, "");
    this.campaign++;
    this.reset();
    if (this.role === "leader") {
      void this.broker.deactivate();
      this.pending?.reject(new Error("Leadership changed"));
      this.pending = undefined;
      for (const f of this.followers) f.snapshot?.close();
      this.followers = [];
    }
    this.role = "follower";
    this.leader = "";
    this.ready = false;
  }
  private receive(from: string, r: Rpc): Reply {
    if (r.kind !== "pre" && r.term > this.term) this.follow(r.term);
    const term = this.term;
    if (r.term < term) return { term, ok: false };
    if (r.kind === "vote" || r.kind === "pre") {
      const local = this.log.term(this.log.last);
      const fresh =
        r.lastTerm > local ||
        (r.lastTerm === local && r.index >= this.log.last);
      if (r.kind === "pre")
        return {
          term,
          ok:
            fresh &&
            r.term > term &&
            this.role !== "leader" &&
            now() - this.lastLeader >= quorumTimeout,
        };
      const ok =
        fresh && (!this.log.state.vote || this.log.state.vote === from);
      if (ok) {
        this.log.vote(term, from);
        this.reset();
        this.campaign++;
      }
      return { term, ok };
    }
    if (this.role !== "follower" || this.leader !== from) this.follow(term);
    this.campaign++;
    this.reset();
    this.lastLeader = now();
    this.leader = from;
    if (r.kind === "install") return { term, ok: this.log.install(r.chunk) };
    if (r.kind !== "append") return { term, ok: false };
    this.ready = r.ready;
    if (r.prev < this.log.state.base)
      return { term, ok: false, next: this.log.state.base + 1 };
    if (r.prev > this.log.last)
      return { term, ok: false, next: this.log.last + 1 };
    if (r.prevTerm !== this.log.term(r.prev)) {
      let next = r.prev;
      const conflict = this.log.term(next);
      while (
        next > this.log.state.base + 1 &&
        this.log.term(next - 1) === conflict
      )
        next--;
      return { term, ok: false, next };
    }
    if (r.entries.length || r.commit > this.log.state.applied)
      this.log.receive(r.prev, r.entries, r.commit);
    return { term, ok: true };
  }
  private elect(pre: boolean) {
    this.peers.resetRoutes();
    this.reset();
    this.ready = false;
    this.leader = "";
    this.role = "candidate";
    const term = this.term + 1,
      campaign = ++this.campaign;
    if (!pre) this.log.vote(term, this.cfg.id);
    const rpc: Rpc = {
      kind: pre ? "pre" : "vote",
      term,
      index: this.log.last,
      lastTerm: this.log.term(this.log.last),
    };
    let votes = 1;
    for (const m of this.others)
      void this.peers
        .send(m, rpc)
        .then((reply) => {
          if (!reply || this.stopped) return;
          if (reply.term > this.term) {
            this.follow(reply.term);
            return;
          }
          if (!reply.ok || this.campaign !== campaign || ++votes < this.quorum)
            return;
          if (pre) this.elect(false);
          else {
            this.campaign++;
            this.role = "leader";
            this.leader = this.cfg.id;
            this.since = now();
            this.followers = this.others.map((member) => ({
              member,
              next: this.log.last + 1,
              match: 0,
              contact: 0,
              round: 0,
              busy: false,
            }));
            // Committing an entry from this term establishes the authoritative prefix.
            this.barrier = this.log.append(empty);
            this.broadcast();
          }
        })
        .catch(this.fail);
  }
  private broadcast() {
    this.lastHeartbeat = now();
    for (const f of this.followers) this.replicate(f);
  }
  private replicate(f: Progress) {
    if (f.busy || this.stopped) return;
    const term = this.term,
      round = this.round;
    let rpc: Rpc;
    if (f.next <= this.log.state.base) {
      f.snapshot ??= this.log.snapshot(f.member.id);
      rpc = { kind: "install", term, chunk: f.snapshot.chunk() };
    } else {
      const prev = f.next - 1;
      rpc = {
        kind: "append",
        term,
        prev,
        prevTerm: this.log.term(prev),
        commit: this.log.state.applied,
        entries: this.log.entries(f.next),
        ready: this.ready,
      };
    }
    f.busy = true;
    void this.peers
      .send(f.member, rpc)
      .then((reply) => {
        f.busy = false;
        if (this.stopped || !reply) return;
        if (reply.term > this.term) {
          this.follow(reply.term);
          return;
        }
        if (this.role !== "leader" || this.term !== term) return;
        f.contact = now();
        if (rpc.kind === "install") {
          if (reply.ok && !rpc.chunk.last) f.snapshot!.advance(rpc.chunk);
          else {
            if (reply.ok) {
              f.match = rpc.chunk.index;
              f.next = f.match + 1;
            }
            f.snapshot!.close();
            f.snapshot = undefined;
          }
        } else if (!reply.ok) {
          f.next = Math.max(
            1,
            Math.min(reply.next ?? f.next - 1, this.log.last + 1),
          );
        } else {
          f.match = rpc.prev + rpc.entries.length;
          f.next = f.match + 1;
          f.round = round;
          this.advance();
        }
        if (
          f.next <= this.log.last ||
          f.round < this.round ||
          (rpc.kind === "append" && rpc.commit < this.log.state.applied)
        )
          this.replicate(f);
      })
      .catch(this.fail);
  }
  private advance() {
    const matched = [this.log.last, ...this.followers.map((f) => f.match)].sort(
      (a, b) => b - a,
    )[this.quorum - 1]!;
    if (
      matched > this.log.state.applied &&
      this.log.term(matched) === this.term
    ) {
      this.log.commit(matched);
      if (!this.ready && matched >= this.barrier) {
        this.broker.enable(this.db, this);
        this.ready = true;
      }
    }
    const p = this.pending;
    if (
      p &&
      this.log.state.applied >= p.index &&
      1 + this.followers.filter((f) => f.round >= p.round).length >= this.quorum
    ) {
      this.pending = undefined;
      p.resolve();
    }
  }
  async commit<T>(fn: () => T) {
    if (this.stopped || !this.ready || this.role !== "leader" || this.pending)
      throw new Error("Leader unavailable");
    const { value, changes } = this.db.stage(fn);
    if (!changes.length && Array.isArray(value) && !value.length) return value;
    // For read-only requests require a fresh round of majority contact.
    const index = changes.length
      ? this.log.append(changes)
      : this.log.state.applied;
    await new Promise<void>((resolve, reject) => {
      this.pending = { index, round: ++this.round, resolve, reject };
      this.broadcast();
    });
    return value;
  }
  async close() {
    this.stopped = true;
    clearInterval(this.timer);
    this.follow(this.term);
    this.log.discard();
    for (const socket of this.waiting.keys()) socket.destroy();
    await this.peers.close();
  }
}
