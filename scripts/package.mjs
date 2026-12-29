import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { createInterface } from "node:readline";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import { connect } from "@nats-io/transport-node";
import { jetstreamManager } from "@nats-io/jetstream";

const exec = promisify(execFile);
const temp = await mkdtemp(join(tmpdir(), "nats-package-"));
const npm = process.platform === "win32" ? "npm.cmd" : "npm";
try {
  const packed = await exec(npm, [
    "pack",
    "--json",
    "--ignore-scripts",
    "--pack-destination",
    temp,
  ]);
  const [{ filename, files }] = JSON.parse(packed.stdout);
  for (const path of [
    "dist/index.js",
    "dist/index.d.ts",
    "dist/cli.js",
    "LICENSE",
    "README.md",
    "GUIDE.md",
  ])
    assert.ok(
      files.some((f) => f.path === path),
      "missing " + path,
    );
  assert.ok(
    files.every(
      (f) => !f.path.includes("node_modules/") && !f.path.endsWith(".sqlite"),
    ),
  );
  await writeFile(
    join(temp, "package.json"),
    '{"type":"module","private":true}',
  );
  await exec(
    npm,
    [
      "install",
      "--offline",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      "./" + filename,
    ],
    { cwd: temp },
  );
  await writeFile(
    join(temp, "example.ts"),
    `
    import {createNatsServer,type ServerOptions,type ClusterOptions} from "nats-typescript";
    const options:ServerOptions={port:0,dataDirectory:":memory:"};
    const server=createNatsServer(options);
    const {port}=await server.listen();
    if (port<=0 || !server.status.ready) throw new Error("listener unavailable");
    await server.close();
  `,
  );
  await writeFile(
    join(temp, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "NodeNext",
        target: "ES2023",
        strict: true,
        types: ["node"],
        typeRoots: [resolve("node_modules/@types")],
        skipLibCheck: false,
      },
      include: ["example.ts"],
    }),
  );
  await exec(resolve("node_modules/.bin/tsc"), ["-p", temp], { cwd: temp });
  await exec(process.execPath, ["example.js"], { cwd: temp, timeout: 5000 });
  const child = spawn(
    join(temp, "node_modules/.bin/nats-typescript"),
    ["--port", "0", "-m", "0", "-sd", "data"],
    {
      cwd: temp,
      env: { ...process.env, NATS_TOKEN: "pack-test" },
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  let nc;
  try {
    const lines = createInterface({ input: child.stdout })[
      Symbol.asyncIterator
    ]();
    const { port } = JSON.parse((await lines.next()).value);
    const monitor = JSON.parse((await lines.next()).value);
    nc = await connect({
      servers: "127.0.0.1:" + port,
      token: "pack-test",
      reconnect: false,
    });
    const mgr = await jetstreamManager(nc);
    assert.equal((await mgr.getAccountInfo()).streams, 0);
    const url = "http://127.0.0.1:" + monitor.address.port;
    assert.equal((await (await fetch(url + "/healthz")).json()).ready, true);
    assert.equal((await (await fetch(url + "/varz")).json()).connections, 1);
    console.log(
      "Installed",
      filename,
      "and verified types, API, CLI, authentication and health endpoints",
    );
  } finally {
    await nc?.close();
    if (child.pid && child.exitCode === null) {
      const done = once(child, "exit");
      child.kill("SIGTERM");
      const [code] = await done;
      assert.equal(code, 0);
    }
  }
} finally {
  await rm(temp, { recursive: true, force: true });
}
