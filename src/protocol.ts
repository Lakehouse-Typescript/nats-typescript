import { validSubject } from "./subjects.js";

export const empty = Buffer.alloc(0);
export type Message = {
  subject: string;
  reply: string;
  data: Buffer;
  headers: Buffer;
};
export type Command =
  | { op: "CONNECT"; options: Record<string, unknown> }
  | { op: "SUB"; subject: string; queue: string; sid: string }
  | { op: "UNSUB"; sid: string; max: number }
  | { op: "PING" | "PONG" }
  | { op: "PUB"; message: Message };

export class ProtocolError extends Error {}

function check(ok: unknown, message = "Invalid Protocol"): asserts ok {
  if (!ok) throw new ProtocolError(message);
}

function size(s: string) {
  const n = Number(s);
  check(/^\d+$/.test(s) && Number.isSafeInteger(n));
  return n;
}

export function headers(fields: Record<string, string | number>, status = "") {
  let h = status ? "NATS/1.0 " + status + "\r\n" : "NATS/1.0\r\n";
  for (const [key, value] of Object.entries(fields))
    h += key + ": " + value + "\r\n";
  return Buffer.from(h + "\r\n");
}

export function fields(raw: Uint8Array) {
  const h = new Map<string, string>();
  for (const line of Buffer.from(raw).toString().split("\r\n").slice(1)) {
    const i = line.indexOf(":");
    if (i > 0) h.set(line.slice(0, i).toLowerCase(), line.slice(i + 1).trim());
  }
  return h;
}

export function addHeaders(
  raw: Uint8Array,
  additions: Record<string, string | number>,
) {
  const extra = headers(additions);
  return raw.length
    ? Buffer.concat([raw.subarray(0, -2), extra.subarray(10)])
    : extra;
}

export function frame(sid: string, msg: Message, useHeaders: boolean): Buffer {
  const h = useHeaders ? msg.headers : empty;
  const line = [h.length ? "HMSG" : "MSG", msg.subject, sid];
  if (msg.reply) line.push(msg.reply);
  if (h.length) line.push(String(h.length));
  line.push(String(h.length + msg.data.length));
  return Buffer.concat([
    Buffer.from(line.join(" ") + "\r\n"),
    h,
    msg.data,
    crlf,
  ]);
}
const crlf = Buffer.from("\r\n");

interface Payload {
  subject: string;
  reply: string;
  hlen: number;
  body: Buffer;
  offset: number;
}

export class Parser {
  private partial: Buffer = empty;
  private used = 0;
  private payload: Payload | undefined;
  constructor(
    private readonly maxPayload: number,
    private readonly maxLine: number,
  ) {}

  *read(chunk: Buffer): Generator<Command> {
    let offset = 0;
    while (offset < chunk.length) {
      const p = this.payload;
      if (p) {
        const n = Math.min(chunk.length - offset, p.body.length - p.offset);
        chunk.copy(p.body, p.offset, offset, offset + n);
        offset += n;
        p.offset += n;
        if (p.offset < p.body.length) return;
        check(p.body.subarray(-2).equals(crlf), "Invalid Payload");
        const raw = p.body.subarray(0, p.hlen);
        if (raw.length) {
          const lines = raw.toString().split("\r\n");
          check(
            /^NATS\/1\.0(?: \d{3}(?: [^\r\n]*)?)?$/.test(lines[0]!) &&
              raw.subarray(-4).toString() === "\r\n\r\n" &&
              lines
                .slice(1, -2)
                .every((line) => /^[^:\s\x00-\x1f]+:[^\r\n\x00]*$/.test(line)),
            "Bad Header",
          );
        }
        this.payload = undefined;
        yield {
          op: "PUB",
          message: {
            subject: p.subject,
            reply: p.reply,
            headers: raw,
            data: p.body.subarray(p.hlen, -2),
          },
        };
        continue;
      }
      const nl = chunk.indexOf(10, offset);
      const piece = chunk.subarray(offset, nl === -1 ? chunk.length : nl);
      const length = this.used + piece.length;
      check(length <= this.maxLine + 1, "Maximum Control Line Exceeded");
      let line = piece;
      if (nl === -1 || this.used > 0) {
        // Own fragmented input so callers can immediately reuse their read buffer.
        if (length > this.partial.length) {
          const capacity = Math.min(
            this.maxLine + 1,
            Math.max(length, 64, this.partial.length * 2),
          );
          const next = Buffer.allocUnsafe(capacity);
          this.partial.copy(next, 0, 0, this.used);
          this.partial = next;
        }
        piece.copy(this.partial, this.used);
        if (nl === -1) {
          this.used = length;
          return;
        }
        line = this.partial.subarray(0, length);
        this.used = 0;
      }
      offset = nl + 1;
      check(line.at(-1) === 13);
      const value = line.subarray(0, -1).toString().trim();
      check(!/[\r\n\0]/.test(value));
      const args = value.split(/[ \t]+/);
      const op = args.shift()!.toUpperCase();
      switch (op) {
        case "PING":
        case "PONG":
          check(!args.length);
          yield { op };
          break;
        case "CONNECT": {
          let options;
          try {
            options = JSON.parse(value.slice(op.length));
          } catch {
            throw new ProtocolError("Invalid Client Protocol");
          }
          check(
            options && typeof options === "object" && !Array.isArray(options),
            "Invalid Client Protocol",
          );
          yield { op, options };
          break;
        }
        case "SUB": {
          check(args.length === 2 || args.length === 3);
          const [subject] = args;
          check(validSubject(subject, true), "Invalid Subject");
          yield {
            op,
            subject,
            queue: args.length === 3 ? args[1]! : "",
            sid: args.at(-1)!,
          };
          break;
        }
        case "UNSUB":
          check(args.length === 1 || args.length === 2);
          yield {
            op,
            sid: args[0]!,
            max: args.length === 2 ? size(args[1]!) : 0,
          };
          break;
        case "PUB":
        case "HPUB": {
          const count = op === "PUB" ? 2 : 3;
          check(args.length === count || args.length === count + 1);
          const subject = args[0],
            reply = args.length > count ? args[1]! : "";
          check(
            validSubject(subject, subject?.startsWith("$JS.API.")) &&
              (!reply || validSubject(reply)),
            "Invalid Publish Subject",
          );
          const total = size(args.at(-1)!);
          const hlen = count === 3 ? size(args.at(-2)!) : 0;
          check(hlen <= total && (hlen === 0 || hlen >= 12), "Bad Header");
          check(total <= this.maxPayload, "Maximum Payload Violation");
          this.payload = {
            subject,
            reply,
            hlen,
            body: Buffer.allocUnsafe(total + 2),
            offset: 0,
          };
          break;
        }
        default:
          throw new ProtocolError("Unknown Protocol Operation");
      }
    }
  }
}
