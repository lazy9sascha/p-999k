import { execFile } from "node:child_process";
import { homedir, tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { promisify } from "node:util";
import type { PluginServerContext, PluginSessionOpenRequest } from "@getpaseo/plugin/server";
import { z } from "zod";
import { runDemo, settings } from "./shared/contracts.ts";

const execute = promisify(execFile);
const checks = z.object({ atomic_ack: z.boolean(), restart_verified: z.boolean() });
const validPath = (path: string) =>
  isAbsolute(path) && !path.includes("\0") && !path.split("/").includes("..");
const expandHome = (path: string) => path.startsWith("~/") ? homedir() + path.slice(1) : path;
const executable = (path: string) => expandHome(path) || join(homedir(), ".local/bin/999k");

function failed(errorCode: "invalid_settings" | "invalid_output" | "execution_failed") {
  return { ok: false, atomicAck: false, restartVerified: false, errorCode };
}

export default function contribute(server: PluginServerContext) {
  const stored = server.registerSettings(settings);
  async function read() {
    const state = await stored.read().catch(() => undefined);
    return state?.status === "ready" ? state.values : undefined;
  }
  async function attach({ request }: { request: PluginSessionOpenRequest }) {
    if (Object.hasOwn(request.mcpServers, "p-999k")) return;
    const values = await read();
    if (!values?.enabled) return;
    const { mailbox, peer } = values;
    const hubHome = expandHome(values.hubHome);
    const bearerFile = expandHome(values.bearerFile);
    const command = executable(values.binaryPath);
    if (![command, hubHome, bearerFile].every(validPath) ||
        !mailbox || /[^a-z0-9_-]/.test(mailbox) || /[^a-z0-9._-]/.test(peer)) return;
    const args = ["stdio-mcp", "--home", hubHome, "--mailbox", mailbox, "--bearer-file", bearerFile];
    if (peer) args.push("--peer", peer);
    return { ...request, mcpServers: { ...request.mcpServers, "p-999k": { type: "stdio" as const, command, args } } };
  }
  server.handle(runDemo, async (): Promise<z.output<typeof runDemo.output>> => {
    const values = await read();
    if (!values) return failed("invalid_settings");
    const command = executable(values.binaryPath);
    if (!validPath(command)) return failed("invalid_settings");
    let stdout;
    try {
      ({ stdout } = await execute(command, ["demo", "--json"], {
        timeout: 10000, killSignal: "SIGKILL", maxBuffer: 65536, cwd: tmpdir(),
        env: { PATH: process.env.PATH, HOME: homedir() },
      }));
    } catch {
      return failed("execution_failed");
    }
    try {
      const { atomic_ack: atomicAck, restart_verified: restartVerified } = checks.parse(JSON.parse(stdout));
      const ok = atomicAck && restartVerified;
      return { ok, atomicAck, restartVerified, errorCode: ok ? null : "check_failed" };
    } catch {
      return failed("invalid_output");
    }
  });
  return typeof server.addHook === "function"
    ? server.addHook("agent.open.before", attach)
    : server.before("agent.session_open", attach);
}
