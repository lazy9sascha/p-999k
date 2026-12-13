import { defineRpc, defineSettings } from "@getpaseo/plugin";
import { z } from "zod";

// Mirror stdio_mcp::named_route and stdio_peer::Scope::new in both entry points.
const validRoute = (id: string) =>
  /^[a-z]/.test(id) && !/[^a-z0-9-]/.test(id) && !id.endsWith("-") &&
  !["mailbox", "receiver", "admin", "rpc"].includes(id);

export function scopeError(mailbox: string, peer: string) {
  if (!validRoute(mailbox) || mailbox === "codex-local") return "Enter a valid MCP mailbox ID.";
  if (peer === mailbox) return "Choose a peer other than your mailbox.";
  if (peer && (!validRoute(peer) || peer.length > 128)) return "Enter a valid MCP peer ID, such as other-agent.";
}

export const settings = defineSettings({
  id: "mailbox", scope: "host", version: 1,
  schema: z.object({
    enabled: z.boolean().default(false),
    binaryPath: z.string().default(""),
    hubHome: z.string().default(""),
    mailbox: z.string().default(""),
    bearerFile: z.string().default(""),
    peer: z.string().default(""),
  }),
});

export const runDemo = defineRpc({
  name: "run-demo",
  input: z.strictObject({}),
  output: z.object({
    ok: z.boolean(), atomicAck: z.boolean(), restartVerified: z.boolean(),
    errorCode: z.enum(["invalid_settings", "execution_failed", "invalid_output", "check_failed"]).nullable(),
  }),
});
