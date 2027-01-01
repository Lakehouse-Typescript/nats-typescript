import {
  createServer,
  type AddressInfo,
  type Server,
  type Socket,
} from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { Cluster } from "./cluster.js";
import { membership } from "./peers.js";
import { Broker } from "./broker.js";
import { options, type Options, type ServerOptions } from "./options.js";
import { Storage } from "./storage.js";

export class NatsServer {
  private cfg: Options;
  private listener?: Server;
  private broker?: Broker;
  private cluster?: Cluster;
  private store?: Storage;
  private memory?: Storage;
  private sockets = new Set<Socket>();
  private shutdown: Promise<void> | undefined;
  private binding?: Promise<AddressInfo>;
  constructor(input: ServerOptions = {}) {
    this.cfg = options(input);
  }
  async listen(): Promise<AddressInfo> {
    if (this.binding || this.shutdown)
      throw new Error("Server already started or closed");
    try {
      this.binding = this.open();
      return await this.binding;
    } catch (error) {
      await this.close();
      throw error;
    }
  }
  private async open() {
    const cfg = this.cfg;
    const db = cfg.jetstream
      ? (this.store = new Storage(
          cfg.dataDirectory,
          cfg.cluster
            ? membership(cfg.cluster) + ":" + cfg.cluster.id
            : "standalone",
        ))
      : undefined;
    const listener = (this.listener = createServer(
      { pauseOnConnect: true },
      (socket) => {
        this.sockets.add(socket);
        socket.on("close", () => this.sockets.delete(socket));
        socket.on("error", () => socket.destroy());
        if (this.shutdown || !this.broker) {
          socket.destroy();
          return;
        }
        if (this.cluster) this.cluster.accept(socket);
        else this.broker.accept(socket);
      },
    ));
    const bound = await new Promise<AddressInfo>((resolve, reject) => {
      listener.once("error", reject);
      listener.listen(cfg.port, cfg.host, () => {
        listener.off("error", reject);
        listener.on("error", cfg.onError);
        resolve(listener.address() as AddressInfo);
      });
    });
    const broker = (this.broker = new Broker(cfg, bound.port, (error) => {
      cfg.onError(error);
      void this.close();
    }));
    if (db && cfg.cluster) {
      const cluster = (this.cluster = new Cluster(
        cfg.cluster,
        db,
        cfg.dataDirectory,
        broker,
        (error) => {
          cfg.onError(error);
          void this.close();
        },
      ));
      await cluster.start();
    } else if (db) {
      const memory =
        cfg.dataDirectory === ":memory:"
          ? undefined
          : (this.memory = new Storage(":memory:", "standalone"));
      broker.enable(
        db,
        {
          commit: async (fn) =>
            db.transaction(() => (memory ? memory.transaction(fn) : fn())),
          clusterInfo: () => undefined,
        },
        memory,
      );
    }
    return bound;
  }
  get status() {
    if (this.shutdown)
      return { ready: false, role: "stopped" as const, leader: null };
    return (
      this.cluster?.status ?? {
        ready: !!this.broker,
        role: "standalone",
        leader: this.broker ? this.cfg.name : null,
      }
    );
  }
  async waitForLeader(timeoutMs = 5000) {
    const end = Date.now() + timeoutMs;
    while (!this.shutdown && Date.now() < end) {
      const state = this.status;
      if (state.ready && state.leader) return state.leader;
      await sleep(20);
    }
    throw new Error("Server closed or leader election timed out");
  }
  get stats() {
    const broker = this.broker;
    return {
      connections: broker?.clients.size ?? 0,
      ...(broker?.stats ?? {
        inMsgs: 0,
        outMsgs: 0,
        inBytes: 0,
        outBytes: 0,
        slowConsumers: 0,
        subscriptions: 0,
      }),
    };
  }
  close(): Promise<void> {
    return (this.shutdown ??= this.stop());
  }
  private async stop() {
    await this.binding?.catch(() => {});
    const stopped = this.listener?.listening
      ? new Promise<void>((resolve) => this.listener!.close(() => resolve()))
      : undefined;
    for (const socket of this.sockets) socket.destroy();
    await this.cluster?.close();
    await this.broker?.close();
    this.memory?.close();
    this.store?.close();
    await stopped;
  }
}
export function createNatsServer(input: ServerOptions = {}) {
  return new NatsServer(input);
}

export type ServerStatus = NatsServer["status"];
export type ServerStats = NatsServer["stats"];
