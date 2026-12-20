export const cueSetupPrompt = 'Cue, add a separate P-999K connection for this Mac in this chat. Keep my other connections. Show me a secure form for this Mac’s HTTPS hub address and one-time pairing code. If private input is unavailable, tell me and stop. Pair at /cue/pair on the address I enter. Save the credential privately for that address and confirm that /cue/mcp on that same address lists the mailbox tools. Keep the address and code out of chat.'

export const initialTarget = 'initial'
export const setupTargets = [
  { value: initialTarget, label: 'Initial setup' },
  { value: 'dot', label: 'Dot' },
  { value: 'instinct', label: 'Instinct' },
  { value: 'cue', label: 'Cue' },
  { value: 'muse', label: 'Muse' },
  { value: 'grok-bot', label: 'GrokBot' }
]

const setupCommand = '"$HOME/.local/bin/999k" init --orca'
const setupTitle = 'P-999K setup'
const pairingPeers = ['muse', 'grok-bot', 'cue', 'instinct']
const hostedPeers = ['dot', ...pairingPeers]

export const previewNotice = 'P-999K is experimental. Hosted tunnel addresses stay active while connected, but unused addresses are reclaimed after 12 hours if never connected or 14 days continuously offline, and may be revoked when needed. Use your own HTTPS domain for a stable address. Your queue stays on your Mac.'
export const upgradeVersion = '0.3.18'
const installerSha256 = 'e4f4fcc023d678f3161c402ecced2b67bc1c4fd8c6c657ae947fe4ebe919c89f'
const upgradeCommand = `sh -euc '
cli="$HOME/.local/bin/999k"
pending="$HOME/.local/share/999k/orca-restart-pending"
labels="p-999k.hub pigeonmq.hub p-999k.hosted-connector pigeonmq.hosted-connector p-999k.email-relay pigeonmq.email-relay"
current=
if [ -x "$cli" ]; then
  current=$("$cli" --version)
  current=\${current#999k }
fi
if [ "$current" = "${upgradeVersion}" ] && [ -x "$HOME/.local/bin/999k-dot-resolve" ] && [ ! -d "$pending/installing" ]; then
  if [ ! -d "$pending" ]; then
    echo "999k $current is already installed."
    exec "$cli" doctor --probe-public
  fi
  echo "Resuming unfinished service restarts."
else
  newest=$(printf "%s\\n" "$current" "${upgradeVersion}" | sort -V | tail -n 1)
  if [ "$newest" != "${upgradeVersion}" ]; then
    echo "Installed CLI $current is newer than ${upgradeVersion}. Update the Orca plugin first." >&2
    exit 1
  fi
  tmp=$(mktemp -d "\${TMPDIR:-/tmp}/.999k-upgrade.XXXXXXXX")
  cleanup() { rm -rf "$tmp"; }
  trap cleanup 0
  trap "exit 1" HUP INT TERM
  curl -q --proto "=https" --proto-redir "=https" -fLsS -o "$tmp/install.sh" https://github.com/lazy9sascha/p-999k/releases/download/v${upgradeVersion}/install.sh
  digest=$(shasum -a 256 < "$tmp/install.sh")
  if [ "\${digest%% *}" != "${installerSha256}" ]; then
    echo "Upgrade stopped: installer SHA-256 mismatch." >&2
    exit 1
  fi
  # The CLI can change before the installer verifies both binaries.
  umask 077
  mkdir -p "$pending/installing"
  for label in $labels; do mkdir -p "$pending/$label"; done
  P999K_VERSION="${upgradeVersion}" RADIO999K_VERSION="${upgradeVersion}" sh "$tmp/install.sh" --upgrade
  rmdir "$pending/installing"
fi
if [ "$("$cli" --version)" != "999k ${upgradeVersion}" ]; then
  echo "Unexpected CLI version. Services were not restarted." >&2
  exit 1
fi
uid=$(id -u)
restarted=
for label in $labels; do
  [ -d "$pending/$label" ] || continue
  if error=$(launchctl print "gui/$uid/$label" 2>&1 >/dev/null); then
    launchctl kickstart -k "gui/$uid/$label" || {
      code=$?
      echo "Could not restart $label. Retry Upgrade CLI." >&2
      exit "$code"
    }
    restarted=1
  elif [ "$?" -ne 113 ] || ! printf "%s\\n" "$error" | grep -q "^Could not find service "; then
    echo "Could not inspect $label. Retry Upgrade CLI." >&2
    exit 1
  fi
  rmdir "$pending/$label"
done
rmdir "$pending"
if [ -n "$restarted" ]; then sleep 2; fi
"$cli" --version
"$cli" doctor --probe-public'`
export const ownDomainSetupGuide = [
  'Point your HTTPS proxy or tunnel at the existing hub on this Mac. Keep the current hub home and publish only the selected peer’s authenticated MCP and pairing routes. Dot uses a protected OAuth endpoint.',
  'In the owner-private orca-ingress.json in that hub home, set the peer ID to its exact HTTPS MCP URL. For example, use {"muse":"https://radio.example.com/muse/mcp"}. Keep entries for other peers.',
  `Run ${setupCommand} --orca-peer <id> and update that peer in its app’s private settings. Use a new setup code where applicable. Confirm a linked reply in the original Orca project chat before retiring the previous address.`
]

const peerIds = setupTargets.filter(({ value }) => value !== initialTarget).map(({ value }) => value)
const emailWakeSetup = 'For Cue and Instinct, ask the owner for each peer’s arrival email address and pass --orca-email-recipient <email>. If the hub has no saved relay command, also pass --orca-relay-command with the approved private mail relay path. Pass --orca-manual-wake only if the owner explicitly declines email wake for that peer.'
export const allPeersSetupRequest = [
  'Set up P-999K on this Mac from this Orca workspace. Use Computer Use for the existing peer apps.',
  'For hosted setup, start with "$HOME/.local/bin/999k" init --reserve-address. Let me approve the email verification in the browser if prompted. If I choose my own HTTPS domain, use my private ingress configuration and skip address reservation.',
  `Then run ${setupCommand} --orca-peer <id> for each of ${peerIds.join(', ')}. For a hosted address, add --orca-reserve-address for ${hostedPeers.join(', ')} to attach their paths to the saved address. Keep the same hub home, existing conversations and matching relays.`,
  emailWakeSetup,
  'For Dot, use the configured OAuth endpoint or its existing private Secure MCP Tunnel. For Cue, Muse, GrokBot and Instinct, follow the terminal handoff in each existing app. Open its private setup form before requesting a one-time code. Transfer the saved address and code directly into the form. Keep both out of chat.',
  'Ask me only for an approval or a step that needs me. If one app is blocked, continue with the others.',
  'Check that each peer returns a linked answer to this Orca project chat. Report which peers answered and what is still pending.'
].join(' ')

export const managementBotPurpose = [
  'You are the P-999K management bot.',
  previewNotice,
  `When asked to list peers, run ${setupCommand}.`,
  `When asked to connect one peer, run ${setupCommand} --orca-peer <id>. Use one of these IDs: ${peerIds.join(', ')}.`,
  emailWakeSetup,
  `If the owner chose hosted setup, add --orca-reserve-address for ${hostedPeers.join(', ')} to attach their paths to the saved address.`,
  'To reserve a hosted address before connecting peers, run "$HOME/.local/bin/999k" init --reserve-address. The owner approves registration in their browser.',
  'When asked “Use my own domain” or “Switch to my own domain”, explain these steps before running setup. Let the owner configure their own DNS and proxy, and keep live endpoints and credentials out of chat.',
  ...ownDomainSetupGuide,
  'Report setup status, any owner approval needed, and any remote handoff printed by the command in this Home Chat.'
].join(' ')

export function setupFor(target: unknown, action: unknown = 'setup') {
  const option = setupTargets.find(({ value }) => value === target)
  if (!option) return undefined

  if (action === 'status' && option.value === initialTarget) {
    return { command: '"$HOME/.local/bin/999k" doctor --probe-public', title: 'P-999K status' }
  }
  if (action === 'upgrade' && option.value === initialTarget) {
    return { command: upgradeCommand, title: 'P-999K upgrade' }
  }
  if (action === 'hosted' && option.value === initialTarget) {
    return { command: '"$HOME/.local/bin/999k" init --reserve-address', title: 'P-999K hosted address' }
  }
  if (action === 'hosted' && hostedPeers.includes(option.value)) {
    return {
      command: `${setupCommand} --orca-peer ${option.value} --orca-reserve-address`,
      title: `P-999K hosted setup · ${option.label}`
    }
  }
  if (action === 'pair' && pairingPeers.includes(option.value)) {
    return {
      command: `"$HOME/.local/bin/999k" pair offer ${option.value}`,
      title: `P-999K pairing · ${option.label}`
    }
  }
  if (action !== 'setup') return undefined
  if (option.value === initialTarget) {
    return { command: setupCommand, title: setupTitle }
  }

  return {
    command: `${setupCommand} --orca-peer ${option.value}`,
    title: `${setupTitle} · ${option.label}`
  }
}

declare module 'orca' {
  interface PluginRequests {
    'setup.open': { input: { target: string; action?: 'pair' | 'hosted' | 'status' | 'upgrade' }; output: { opened: boolean } }
  }
}
