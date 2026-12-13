import assert from "node:assert/strict";
import { test } from "node:test";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import contribute from "../index.server.ts";

const values = { enabled: true, binaryPath: "", hubHome: "/tmp/test hub", mailbox: "agent", bearerFile: "/tmp/private file", peer: "" };
const request = { agentId: "test", mcpServers: { other: { type: "stdio", command: "other" } } };
function host(overrides = {}, legacy = false) {
  const handlers = {};
  contribute({
    registerSettings: definition => ({
      read: async () => ({ status: "ready", values: definition.schema.parse({ ...values, ...overrides }) }),
    }),
    handle(contract, callback) {
      assert.equal(contract.name, "run-demo");
      handlers.demo = callback;
    },
    [legacy ? "before" : "addHook"](name, callback) {
      assert.equal(name, legacy ? "agent.session_open" : "agent.open.before");
      handlers.attach = callback;
      return () => {};
    },
  });
  return handlers;
}

test("attach on open preserves other entries and passes paths as individual arguments", async () => {
  for (const peer of ["", "other-agent", "a", "a--2", "a".repeat(128)]) {
    for (const legacy of [true, false]) {
      const result = await host({ peer }, legacy).attach({ request });
      assert.deepEqual(result, { ...request, mcpServers: {
        ...request.mcpServers, "p-999k": { type: "stdio", command: join(homedir(), ".local/bin/999k"),
          args: ["stdio-mcp", "--home", values.hubHome, "--mailbox", "agent", "--bearer-file", values.bearerFile,
            ...(peer ? ["--peer", peer] : [])] },
      } });
    }
  }
});

test("invalid route names and peer filters never attach a broader session", async () => {
  for (const id of ["other.agent", "other_agent", "-agent", "2agent", "agent-", "A", "a\n",
                    "a/b", "mailbox", "admin", "receiver", "rpc"]) {
    assert.equal(await host({ peer: id }).attach({ request }), undefined);
    assert.equal(await host({ mailbox: id }).attach({ request }), undefined);
  }
  for (const peer of [values.mailbox, "a".repeat(129)]) {
    assert.equal(await host({ peer }).attach({ request }), undefined);
  }
  assert.equal(await host({ mailbox: "codex-local" }).attach({ request }), undefined);
});

test("attach expands home paths for the command and both file arguments", async () => {
  const result = await host({ binaryPath: "~/bin/999k", hubHome: "~/test hub", bearerFile: "~/private file" }).attach({ request });
  assert.deepEqual(result.mcpServers["p-999k"], {
    type: "stdio", command: join(homedir(), "bin/999k"),
    args: ["stdio-mcp", "--home", join(homedir(), "test hub"), "--mailbox", "agent", "--bearer-file", join(homedir(), "private file")],
  });
  for (const field of ["binaryPath", "hubHome", "bearerFile"]) {
    for (const path of ["foo/bar", "~/a/../b", "~/a\0b"]) {
      assert.equal(await host({ [field]: path }).attach({ request }), undefined);
    }
  }
});

test("disabled, incomplete and invalid settings leave the session alone", async () => {
  for (const overrides of [{ enabled: false }, { mailbox: "" }, { mailbox: "Agent" }, { peer: "a\n" },
    { hubHome: "" }, { bearerFile: "" }, { hubHome: "relative" },
    { bearerFile: "/a/../b" }, { binaryPath: "/bin/\0" }]) {
    assert.equal(await host(overrides).attach({ request }), undefined);
  }
  assert.equal(await host().attach({ request: { mcpServers: { "p-999k": {} } } }), undefined);
});

test("demo rejects relative paths and returns only validated checks", async t => {
  assert.equal((await host({ binaryPath: "999k" }).demo()).errorCode, "invalid_settings");
  const directory = await mkdtemp(join(tmpdir(), "paseo-test-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const binaryPath = join(directory, "test cli");
  for (const [atomic_ack, expected] of [[true, null], [false, "check_failed"], ["true", "invalid_output"]]) {
    const output = JSON.stringify({ atomic_ack, restart_verified: true, unexpected: "private" });
    await writeFile(binaryPath, `#!/bin/sh\n[ "$#" = 2 ] && [ "$1" = demo ] && [ "$2" = --json ] || exit 1\necho '${output}'\n`, { mode: 0o700 });
    assert.deepEqual(await host({ binaryPath }).demo(), {
      ok: expected === null, atomicAck: atomic_ack === true, restartVerified: expected !== "invalid_output", errorCode: expected,
    });
  }
});

test("overview follows registry installation-copy rules", async () => {
  const overview = await readFile(new URL("../OVERVIEW.md", import.meta.url), "utf8");
  assert.doesNotMatch(overview, /paseo plugin add|npm install|npm i/i);
});

test("the package ships cross-entry contracts in Paseo's shared directory", async () => {
  const manifest = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"));
  const path = "shared/contracts.ts";
  assert.ok(manifest.files.includes(path));
  for (const entry of ["index.server.ts", "index.client.tsx"]) {
    const source = await readFile(new URL("../" + entry, import.meta.url), "utf8");
    assert.ok(source.includes('from "./' + path + '"'), entry);
  }
});
