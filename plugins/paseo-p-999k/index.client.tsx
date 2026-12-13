import { useState } from "react";
import { useRpc, useSettings, type PluginClientContext } from "@getpaseo/plugin/client";
import { ExternalLink, SettingsAction, SettingsInput, SettingsRow, SettingsSection, SettingsSwitch } from "@getpaseo/plugin/client/ui";
import { runDemo, scopeError, settings } from "./shared/contracts.ts";

const fields = [
  ["binaryPath", "999k binary path", "~/.local/bin/999k"],
  ["hubHome", "Hub home path", "/absolute/path/to/hub"],
  ["mailbox", "Mailbox name", "paseo"],
  ["bearerFile", "Private bearer file path", "/absolute/path/to/bearer"],
  ["peer", "Peer filter (optional)", "peer"],
] as const;

function Screen() {
  const state = useSettings(settings);
  return <SettingsSection title="Mailbox">
    {state.status === "ready"
      ? <Form key={state.revision} state={state} />
      : <SettingsRow label={state.status === "loading" ? "Loading settings…" : "Settings unavailable"} />}
    <SettingsRow label="Report a problem" hint="GitHub issues are public. Remove private details before posting.">
      <ExternalLink href="https://github.com/lazy9sascha/p-999k/issues/new/choose">Open GitHub</ExternalLink>
    </SettingsRow>
  </SettingsSection>;
}

type Ready = Extract<ReturnType<typeof useSettings<typeof settings.schema>>, { status: "ready" }>;
function Form({ state }: { state: Ready }) {
  const [draft, setDraft] = useState(state.values);
  const [result, setResult] = useState("");
  const [running, setRunning] = useState(false);
  const invokeDemo = useRpc(runDemo);
  const dirty = draft.enabled !== state.values.enabled || fields.some(([key]) => draft[key] !== state.values[key]);
  const error = draft.enabled ? scopeError(draft.mailbox, draft.peer) : undefined;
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
  return <>
    <SettingsSwitch label="Attach P-999K to opened Paseo agents" value={draft.enabled}
      onValueChange={enabled => setDraft(current => ({ ...current, enabled }))} />
    <SettingsRow label="Use ~/ or absolute paths. For the bearer file, use the token_file printed by 999k init." />
    {fields.map(([key, label, placeholder]) =>
      <SettingsInput key={key} label={label} placeholder={placeholder} initialValue={state.values[key]}
        onChangeText={value => setDraft(current => ({ ...current, [key]: value }))} />)}
    <SettingsAction label="Mailbox settings" actionLabel="Save" disabled={!dirty || state.saving || !!error}
      error={error ?? state.saveError} onPress={() => void state.save(draft, state.revision)} />
    <SettingsAction label="Run local demo (999k demo)" actionLabel={running ? "Running…" : "Run"}
      hint={dirty ? "Save your changes before running the demo." : result} disabled={dirty || running} onPress={check} />
  </>;
}

export default function contribute(client: PluginClientContext) {
  return client.addSettingsScreen({ id: "mailbox", title: "P-999K", icon: "Inbox", Component: Screen });
}
