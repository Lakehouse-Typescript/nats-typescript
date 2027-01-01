export interface ClusterMember {
  /** A stable name, unique across the cluster. */
  id: string;
  /** Address clients can use for reconnects, e.g. 127.0.0.1:4222. */
  client: string;
  /** Private replication address, e.g. 127.0.0.1:6222. */
  peer: string;
}

export interface ClusterOptions {
  name: string;
  id: string;
  members: readonly ClusterMember[];
  /** Shared credential for the private peer network. */
  token: string;
  /** Number of committed log entries retained for incremental catch-up. */
  retainEntries?: number;
}
export interface ServerOptions {
  host?: string;
  /** Pass 0 to let the OS allocate a port. */
  port?: number;
  name?: string;
  /** Defaults to ./nats-data. Use :memory: for a temporary server. */
  dataDirectory?: string;
  /** Enable JetStream. Defaults to true. */
  jetstream?: boolean;
  token?: string;
  maxPayload?: number;
  maxControlLine?: number;
  maxPendingBytes?: number;
  maxSubscriptions?: number;
  pingIntervalMs?: number;
  cluster?: ClusterOptions;
  onError?: (error: unknown) => void;
}
export function address(value: string) {
  const parts = /^(\[[^\]]+\]|[^:\s/]+):(\d+)$/.exec(value);
  if (!parts || !Number(parts[2]) || Number(parts[2]) > 65535)
    throw new Error("Expected host:port, received " + value);
  return { host: parts[1]!.replace(/^\[|\]$/g, ""), port: Number(parts[2]) };
}
function limit(value: number, label: string, min = 1, max = 2147483647) {
  if (!Number.isInteger(value) || value < min || value > max)
    throw new RangeError("Invalid " + label);
  return value;
}
export function options(input: ServerOptions) {
  const cluster = input.cluster && structuredClone(input.cluster);
  let local;
  if (cluster) {
    const { members, id, name, token } = cluster;
    if (!id || !name || !token || ![3, 5].includes(members.length))
      throw new Error(
        "Cluster requires a name, member ID, token and 3 or 5 members",
      );
    for (const key of ["id", "peer", "client"] as const) {
      if (new Set(members.map((m) => m[key])).size !== members.length)
        throw new Error("Duplicate cluster " + key);
    }
    if (
      new Set(members.flatMap((m) => [m.client, m.peer])).size !==
      2 * members.length
    )
      throw new Error("Peer and client addresses must be distinct");
    for (const member of members) {
      if (!/^[a-zA-Z0-9_-]+$/.test(member.id))
        throw new Error("Invalid cluster member ID");
      address(member.client);
      address(member.peer);
    }
    const member = members.find((m) => m.id === id);
    if (!member) throw new Error("Local member missing from cluster");
    local = address(member.client);
    if (input.port !== undefined && input.port !== local.port)
      throw new Error("Client port must match cluster member");
    if (
      input.jetstream === false ||
      input.dataDirectory === ":memory:" ||
      !input.dataDirectory
    )
      throw new Error(
        "Cluster members each require a JetStream data directory",
      );
    limit(cluster.retainEntries ?? 4096, "retainEntries");
  }
  if (input.token !== undefined && !input.token)
    throw new Error("Expected a non-empty token");
  return {
    host: input.host ?? local?.host ?? "127.0.0.1",
    port: limit(input.port ?? local?.port ?? 4222, "port", 0, 65535),
    name: input.name ?? cluster?.id ?? "nats-typescript",
    dataDirectory: input.dataDirectory ?? "./nats-data",
    jetstream: input.jetstream ?? true,
    token: input.token,
    cluster,
    maxPayload: limit(
      input.maxPayload ?? 1048576,
      "maxPayload",
      1,
      64 * 1024 * 1024,
    ),
    maxControlLine: limit(input.maxControlLine ?? 4096, "maxControlLine"),
    maxPendingBytes: limit(
      input.maxPendingBytes ?? 64 * 1024 * 1024,
      "maxPendingBytes",
    ),
    maxSubscriptions: limit(
      input.maxSubscriptions ?? 65536,
      "maxSubscriptions",
    ),
    pingIntervalMs: limit(input.pingIntervalMs ?? 120000, "pingIntervalMs"),
    onError: input.onError ?? ((error: unknown) => console.error(error)),
  };
}
export type Options = ReturnType<typeof options>;
