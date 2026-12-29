import { isDeepStrictEqual } from "node:util";
import { covers, overlaps, validSubject } from "./subjects.js";

export type Params = Record<string, unknown>;
export class ApiError extends Error {
  constructor(
    message: string,
    readonly err_code = 10003,
    readonly code = 400,
  ) {
    super(message);
  }
  json() {
    return {
      code: this.code,
      err_code: this.err_code,
      description: this.message,
    };
  }
}
export function requireApi(
  condition: unknown,
  message: string,
  errCode?: number,
  code?: number,
): asserts condition {
  if (!condition) throw new ApiError(message, errCode, code);
}
export function object(value: unknown): Params {
  requireApi(
    value && typeof value === "object" && !Array.isArray(value),
    "invalid JSON",
    10025,
  );
  return value as Params;
}
export function parseJson(data: Buffer) {
  if (!data.length) return {};
  try {
    return JSON.parse(data.toString()) as unknown;
  } catch {
    throw new ApiError("invalid JSON", 10025);
  }
}
export function integer(
  v: unknown,
  fallback: number,
  min = 0,
  max = Number.MAX_SAFE_INTEGER,
) {
  if (v === undefined) return fallback;
  requireApi(
    typeof v === "number" && Number.isSafeInteger(v) && v >= min && v <= max,
    "invalid integer",
  );
  return v;
}
export function nanos(v: unknown, fallback = 0) {
  if (v === undefined) return fallback;
  requireApi(
    typeof v === "number" && Number.isInteger(v) && v >= 0 && v <= 9.22e18,
    "invalid duration",
  );
  return v;
}
export function dateValue(v: unknown) {
  requireApi(
    typeof v === "string" && Number.isFinite(Date.parse(v)),
    "invalid timestamp",
  );
  return Date.parse(v);
}
function flag(v: unknown) {
  requireApi(v === undefined || typeof v === "boolean", "expected boolean");
  return v ?? false;
}
function choice<T extends string>(v: unknown, values: readonly T[]): T {
  if (v === undefined || v === "") return values[0]!;
  requireApi(
    values.includes(v as T),
    "invalid policy, expected " + values.join(", "),
  );
  return v as T;
}
function name(v: unknown) {
  requireApi(
    typeof v === "string" &&
      !!v &&
      !/[.*>\s/\\\x00-\x1f\x7f]/u.test(v) &&
      Buffer.byteLength(v) <= 255,
    "invalid name",
  );
  return v;
}
function filters(v: unknown): string[] {
  requireApi(
    Array.isArray(v) &&
      v.length <= 256 &&
      v.every((x) => validSubject(x, true)),
    "invalid subjects",
  );
  requireApi(
    !v.some((x: string, i: number) =>
      v.slice(i + 1).some((y: string) => overlaps(x, y)),
    ),
    "overlapping subjects",
  );
  return v;
}
function metadata(p: Params) {
  const result: { description?: string; metadata?: Record<string, string> } =
    {};
  if (p.description !== undefined) {
    requireApi(typeof p.description === "string", "invalid description");
    result.description = p.description;
  }
  if (p.metadata != null) {
    const meta = object(p.metadata);
    requireApi(
      Object.values(meta).every((v) => typeof v === "string"),
      "invalid metadata",
    );
    result.metadata = meta as Record<string, string>;
  }
  return result;
}
function unsupported(p: Params, keys: string[]) {
  for (const key of keys) {
    const value = p[key];
    if (value && value !== "none" && !(Array.isArray(value) && !value.length))
      throw new ApiError("unsupported configuration: " + key);
  }
}

export function streamConfig(stream: string, p: Params, replicas: number) {
  requireApi(
    name(p.name) === stream,
    "stream name in subject does not match request",
    10056,
  );
  unsupported(p, [
    "sources",
    "mirror",
    "subject_transform",
    "republish",
    "placement",
    "compression",
    "allow_msg_ttl",
    "allow_atomic",
    "allow_msg_schedules",
    "sealed",
    "mirror_direct",
    "allow_batched",
    "allow_msg_counter",
  ]);
  const subjects = filters(p.subjects ?? [stream]);
  if (!subjects.length) subjects.push(stream);
  requireApi(
    !subjects.some(
      (s) =>
        overlaps(s, "$JS.API.>") ||
        overlaps(s, "$JS.ACK.>") ||
        overlaps(s, "$JS.FC.>"),
    ),
    "subjects overlap JetStream service",
    10052,
  );
  const storage = choice(p.storage, ["file", "memory"]);
  requireApi(
    replicas === 1 || storage === "file",
    "cluster streams use file storage",
    10052,
  );
  const requested = integer(p.num_replicas, 0);
  requireApi(
    !requested || requested === replicas,
    "replicas must equal cluster size",
    10074,
  );
  const max_age = nanos(p.max_age);
  const duplicate_window =
    nanos(p.duplicate_window) || Math.min(120e9, max_age || Infinity);
  requireApi(
    !max_age || duplicate_window <= max_age,
    "duplicates window exceeds maximum age",
    10052,
  );
  const limit = (v: unknown) => integer(v, -1, -1) || -1;
  const discard = choice(p.discard, ["old", "new"]);
  const discard_new_per_subject = flag(p.discard_new_per_subject);
  const max_msgs_per_subject = limit(p.max_msgs_per_subject);
  requireApi(
    !discard_new_per_subject || (discard === "new" && max_msgs_per_subject > 0),
    "per-subject discard requires discard new and a per-subject limit",
    10052,
  );
  return {
    name: stream,
    subjects,
    storage,
    num_replicas: replicas,
    retention: choice(p.retention, ["limits", "workqueue", "interest"]),
    discard,
    discard_new_per_subject,
    max_age,
    duplicate_window,
    max_bytes: limit(p.max_bytes),
    max_msgs: limit(p.max_msgs),
    max_msgs_per_subject,
    max_msg_size: limit(p.max_msg_size),
    max_consumers: limit(p.max_consumers),
    allow_rollup_hdrs: flag(p.allow_rollup_hdrs),
    allow_direct: flag(p.allow_direct),
    deny_delete: flag(p.deny_delete),
    deny_purge: flag(p.deny_purge),
    no_ack: flag(p.no_ack),
    first_seq: integer(p.first_seq, 1) || 1,
    ...metadata(p),
  };
}
export type StreamConfig = ReturnType<typeof streamConfig>;

export function consumerConfig(s: StreamConfig, consumer: string, p: Params) {
  unsupported(p, [
    "rate_limit_bps",
    "sample_freq",
    "priority_groups",
    "priority_policy",
  ]);
  const durable = p.durable_name ? name(p.durable_name) : "";
  requireApi(
    (!durable || durable === consumer) &&
      (!p.name || name(p.name) === consumer),
    "consumer name mismatch",
    10132,
  );
  const deliver_subject = p.deliver_subject || "";
  requireApi(
    typeof deliver_subject === "string" &&
      (!deliver_subject || validSubject(deliver_subject)),
    "invalid deliver subject",
  );
  requireApi(
    !deliver_subject || !s.subjects.some((f) => overlaps(f, deliver_subject)),
    "consumer delivery subject forms a cycle",
    10081,
  );
  if (p.deliver_group)
    requireApi(
      deliver_subject &&
        typeof p.deliver_group === "string" &&
        !/\s/.test(p.deliver_group),
      "invalid deliver group",
    );
  requireApi(
    !p.filter_subject || !p.filter_subjects,
    "multiple filter definitions",
    10136,
  );
  const f = filters(
    p.filter_subjects ?? (p.filter_subject ? [p.filter_subject] : []),
  );
  requireApi(
    f.every((x) => x === ">" || s.subjects.some((y) => covers(y, x))),
    "consumer filter subject is not a valid subset of stream",
    10093,
  );
  const ack_policy = choice(p.ack_policy, ["explicit", "all", "none"]);
  const deliver_policy = choice(p.deliver_policy, [
    "all",
    "last",
    "new",
    "last_per_subject",
    "by_start_sequence",
    "by_start_time",
  ]);
  requireApi(
    deliver_policy !== "last_per_subject" || f.length,
    "last per subject requires a filter",
    10094,
  );
  requireApi(
    !deliver_subject || !p.max_waiting,
    "max waiting applies to pull consumers",
    10080,
  );
  requireApi(
    !deliver_subject || ack_policy !== "none" || !p.max_ack_pending,
    "max pending requires an acknowledgment policy",
    10082,
  );
  if (s.retention === "workqueue") {
    requireApi(
      ack_policy === "explicit",
      "workqueue requires explicit ack",
      10098,
    );
    requireApi(
      deliver_policy === "all",
      "workqueue requires deliver all",
      10101,
    );
  }
  const opt_start_seq = integer(p.opt_start_seq, 0);
  requireApi(
    (deliver_policy === "by_start_sequence") === !!opt_start_seq,
    "invalid start sequence",
    10094,
  );
  if (p.opt_start_time) dateValue(p.opt_start_time);
  requireApi(
    (deliver_policy === "by_start_time") === !!p.opt_start_time,
    "invalid start time",
    10095,
  );
  const idle_heartbeat = nanos(p.idle_heartbeat);
  requireApi(
    !idle_heartbeat ||
      (deliver_subject && idle_heartbeat >= 100e6 && !p.deliver_group),
    "invalid consumer heartbeat",
    10083,
  );
  const flow_control = flag(p.flow_control);
  requireApi(
    !flow_control || (idle_heartbeat && deliver_subject),
    "flow control requires push heartbeat",
    10108,
  );
  const max_deliver = integer(p.max_deliver, -1, -1) || -1;
  const backoff = p.backoff ?? [];
  requireApi(
    Array.isArray(backoff) &&
      backoff.every((x) => nanos(x) > 0) &&
      (max_deliver < 0 || backoff.length <= max_deliver),
    "invalid backoff",
  );
  const num_replicas = integer(p.num_replicas, 0);
  requireApi(
    !num_replicas || num_replicas === s.num_replicas,
    "consumer replicas must match stream",
    10138,
  );
  if (p.pause_until) dateValue(p.pause_until);
  return {
    name: name(consumer),
    ...(durable ? { durable_name: durable } : {}),
    ...(deliver_subject ? { deliver_subject } : {}),
    ...(p.deliver_group ? { deliver_group: p.deliver_group as string } : {}),
    ...(p.filter_subjects
      ? { filter_subjects: f }
      : f.length
        ? { filter_subject: f[0]! }
        : {}),
    ...(opt_start_seq ? { opt_start_seq } : {}),
    ...(p.opt_start_time ? { opt_start_time: p.opt_start_time as string } : {}),
    ...(p.pause_until ? { pause_until: p.pause_until as string } : {}),
    ...(backoff.length ? { backoff: backoff as number[] } : {}),
    ack_policy,
    deliver_policy,
    replay_policy: choice(p.replay_policy, ["instant"]),
    ack_wait: (backoff[0] as number | undefined) ?? (nanos(p.ack_wait) || 30e9),
    max_deliver,
    max_ack_pending:
      ack_policy === "none" ? 0 : integer(p.max_ack_pending, 1000, -1) || 1000,
    max_waiting: deliver_subject ? 0 : integer(p.max_waiting, 512) || 512,
    max_batch: integer(p.max_batch, 0),
    max_bytes: integer(p.max_bytes, 0),
    max_expires: nanos(p.max_expires),
    idle_heartbeat,
    flow_control,
    headers_only: flag(p.headers_only),
    num_replicas,
    inactive_threshold: nanos(p.inactive_threshold, durable ? 0 : 300e9),
    ...metadata(p),
  };
}
export type ConsumerConfig = ReturnType<typeof consumerConfig>;
export function patterns(c: ConsumerConfig) {
  return "filter_subjects" in c && c.filter_subjects.length
    ? c.filter_subjects
    : [("filter_subject" in c && c.filter_subject) || ">"];
}
export function same(a: unknown, b: unknown) {
  return isDeepStrictEqual(a, b);
}
export const iso = (millis: number) =>
  millis ? new Date(millis).toISOString() : "0001-01-01T00:00:00Z";
