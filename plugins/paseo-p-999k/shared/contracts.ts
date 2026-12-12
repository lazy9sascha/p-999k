import { defineRpc, defineSettings } from "@getpaseo/plugin";
import { z } from "zod";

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
