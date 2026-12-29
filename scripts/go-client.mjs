import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdtemp, copyFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createNatsServer } from "nats-typescript";
const dir = await mkdtemp(join(tmpdir(), "nats-go-"));
const run = async (...args) => promisify(execFile)("go", args, { cwd: dir });
const server = createNatsServer({ port: 0, dataDirectory: dir });
try {
  await copyFile(
    new URL("./interop.go", import.meta.url),
    join(dir, "main.go"),
  );
  await run("mod", "init", "local/nats-client");
  await run("get", "github.com/nats-io/nats.go/jetstream@latest");
  const { port } = await server.listen();
  const result = await run("run", ".", "nats://127.0.0.1:" + port);
  process.stdout.write(result.stdout);
} finally {
  await server.close();
  await rm(dir, { recursive: true, force: true });
}
