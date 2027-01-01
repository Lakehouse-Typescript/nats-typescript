#!/usr/bin/env node
import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { parseArgs } from "node:util";
import { createNatsServer } from "./server.js";
import type { ServerOptions } from "./options.js";

const usage = `Usage: nats-typescript [options]
  -a, --host <host>        Bind host (127.0.0.1)
  -p, --port <port>        Client port (4222, 0 assigns a free port)
  -c, --config <path>      Server options as JSON
      --store-dir <path>   JetStream data directory (./nats-data)
      --name <name>        Server name
      --max-payload <n>    Maximum bytes per publication (1048576)
      --no-jetstream       Run only Core NATS
  -m, --monitor <port>     Loopback HTTP health and statistics
  -h, --help               Show this help
  --version                Print the installed version

Example:
  nats-typescript --port 0 --no-jetstream

NATS_TOKEN sets client authentication. NATS_CLUSTER_TOKEN sets the peer token.`;

async function main() {
  if (process.argv.length === 3 && process.argv[2] === "--version") {
    const { version } = createRequire(import.meta.url)("../package.json") as {
      version: string;
    };
    console.log(version);
    return;
  }
  const { values: v } = parseArgs({
    args: process.argv
      .slice(2)
      .map((x) =>
        x === "-sd" ? "--store-dir" : x === "-js" ? "--jetstream" : x,
      ),
    options: {
      host: { type: "string", short: "a" },
      port: { type: "string", short: "p" },
      config: { type: "string", short: "c" },
      "store-dir": { type: "string" },
      name: { type: "string" },
      "max-payload": { type: "string" },
      jetstream: { type: "boolean" },
      "no-jetstream": { type: "boolean" },
      monitor: { type: "string", short: "m" },
      help: { type: "boolean", short: "h" },
    },
  });
  if (v.help) {
    console.log(usage);
    return;
  }
  const opts: ServerOptions = v.config
    ? JSON.parse(readFileSync(v.config, "utf8"))
    : {};
  if (v.host) opts.host = v.host;
  if (v.port !== undefined) opts.port = Number(v.port);
  if (v["store-dir"]) opts.dataDirectory = v["store-dir"];
  if (v.name) opts.name = v.name;
  if (v["max-payload"]) opts.maxPayload = Number(v["max-payload"]);
  if (v.jetstream || v["no-jetstream"]) opts.jetstream = !v["no-jetstream"];
  if (process.env.NATS_TOKEN) opts.token = process.env.NATS_TOKEN;
  if (opts.cluster && process.env.NATS_CLUSTER_TOKEN)
    opts.cluster.token = process.env.NATS_CLUSTER_TOKEN;
  let monitor: Server | undefined;
  opts.onError = (error) => {
    console.error(error);
    process.exitCode = 1;
    void close();
  };
  const server = createNatsServer(opts);
  async function close() {
    monitor?.close();
    await server.close();
  }
  try {
    const addr = await server.listen();
    process.once("SIGTERM", close);
    process.once("SIGINT", close);
    console.log(
      JSON.stringify({
        event: "listening",
        address: addr.address,
        port: addr.port,
      }),
    );
    if (v.monitor !== undefined) {
      const http = (monitor = createServer((req, res) => {
        res.setHeader("Content-Type", "application/json");
        if (req.url === "/healthz") {
          if (!server.status.ready) res.statusCode = 503;
          res.end(JSON.stringify(server.status));
        } else if (req.url === "/varz")
          res.end(JSON.stringify({ ...server.status, ...server.stats }));
        else {
          res.statusCode = 404;
          res.end("{}");
        }
      }));
      http.on("error", opts.onError);
      http.listen(Number(v.monitor), "127.0.0.1", () =>
        console.log(
          JSON.stringify({ event: "monitor", address: http.address() }),
        ),
      );
    }
  } catch (error) {
    await close();
    throw error;
  }
}
main().catch((error) => {
  console.error(error instanceof Error ? error.message : error);
  if (
    error instanceof Error &&
    "code" in error &&
    error.code === "ERR_PARSE_ARGS_UNKNOWN_OPTION"
  ) {
    console.error("Run nats-typescript --help for usage.");
  }
  process.exitCode = 1;
});
