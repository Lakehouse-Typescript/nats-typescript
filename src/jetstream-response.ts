import { integer, type Params } from "./config.js";
import { empty, headers, type Message } from "./protocol.js";
import type { Consumer } from "./streams.js";

export interface Pull {
  reply: string;
  left: number;
  bytes: number;
  deadline: number;
  noWait: boolean;
  heartbeat: number;
  beatAt: number;
}

export type Output = { route: string; message: Message; group?: string | undefined };

export function page<T>(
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

export function json(reply: string, body: unknown): Output {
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

export function status(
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

export function endPull(p: Pull, description: string) {
  return status(p.reply, description, {
    "Nats-Pending-Messages": p.left,
    "Nats-Pending-Bytes": p.bytes,
  });
}

export function heartbeat(route: string, c: Consumer, stalled?: string) {
  return status(route, "100 Idle Heartbeat", {
    "Nats-Last-Consumer": c.delivered,
    "Nats-Last-Stream": c.lastStream,
    ...(stalled ? { "Nats-Consumer-Stalled": stalled } : {}),
  });
}
