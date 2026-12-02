import { useState } from "react";
import { useRpc, useSettings, type PluginClientContext } from "@getpaseo/plugin/client";
import { SettingsAction, SettingsInput, SettingsRow, SettingsSection, SettingsSwitch } from "@getpaseo/plugin/client/ui";
import { runDemo, settings } from "./contracts.ts";

const fields = [
  ["binaryPath", "999k binary path", "~/.local/bin/999k"],
  ["hubHome", "Hub home path", "/absolute/path/to/hub"],
  ["mailbox", "Mailbox name", "paseo"],
  ["bearerFile", "Private bearer file path", "/absolute/path/to/bearer"],
  ["peer", "Peer filter (optional)", "peer"],
] as const;

function Screen() {
  const state = useSettings(settings);
  if (state.status !== "ready") {
    return <SettingsRow label={state.status === "loading" ? "Loading settings…" : "Settings unavailable"} />;
  }
  return <Form key={state.revision} state={state} />;
}

type Ready = Extract<ReturnType<typeof useSettings<typeof settings.schema>>, { status: "ready" }>;
function Form({ state }: { state: Ready }) {
  const [draft, setDraft] = useState(state.values);
  const [result, setResult] = useState("");
  const [running, setRunning] = useState(false);
  const invokeDemo = useRpc(runDemo);
  const dirty = draft.enabled !== state.values.enabled || fields.some(([key]) => draft[key] !== state.values[key]);
  async function check() {
    setRunning(true);
    try {
      const { ok, atomicAck, restartVerified, errorCode } = await invokeDemo({});
      setResult(`${ok ? "Passed" : "Failed (" + errorCode + ")"} · Atomic ACK: ${atomicAck} · Restart verified: ${restartVerified}`);
    } catch {
      setResult("Demo unavailable");
    } finally {
      setRunning(false);
    }
  }
  return <SettingsSection title="Mailbox">
    <SettingsSwitch label="Attach P-999K to opened Paseo agents" value={draft.enabled}
      onValueChange={enabled => setDraft(current => ({ ...current, enabled }))} />
    <SettingsRow label="Use ~/ or absolute paths. For the bearer file, use the token_file printed by 999k init." />
    {fields.map(([key, label, placeholder]) =>
      <SettingsInput key={key} label={label} placeholder={placeholder} initialValue={state.values[key]}
        onChangeText={value => setDraft(current => ({ ...current, [key]: value }))} />)}
    <SettingsAction label="Mailbox settings" actionLabel="Save" disabled={!dirty || state.saving}
      error={state.saveError} onPress={() => void state.save(draft, state.revision)} />
    <SettingsAction label="Run local demo (999k demo)" actionLabel={running ? "Running…" : "Run"}
      hint={dirty ? "Save your changes before running the demo." : result} disabled={dirty || running} onPress={check} />
  </SettingsSection>;
}

export default function contribute(client: PluginClientContext) {
  return client.addSettingsScreen({ id: "mailbox", title: "P-999K", icon: "Inbox", Component: Screen });
}
