import { assert, mockHost, mountWorker, test } from 'orca/testing'
import { spawnSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { upgradeVersion } from './setup'
import * as worker from './worker'

function hostFor(hostId: string | null) {
  return mockHost({
    capabilities: ['workspace:read', 'terminal:send'],
    results: {
      'workspace.readContext': { workspaceId: 'fixture', branch: '', displayName: 'Fixture', terminals: [] },
      'workspace.list': {
        workspaces: [{ id: 'fixture', kind: 'folder', name: 'Fixture', path: '/fixture', branch: null, hostId }],
        truncated: false
      },
      'terminal.create': { terminalId: 'fixture-terminal' }
    }
  })
}

test('opens a fresh terminal for the fixed setup command', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  assert.deepEqual(await mounted.request('setup.open', { target: 'initial' }), { opened: true })
  assert.deepEqual(host.callsOf('terminal.create'), [{
    workspaceId: 'fixture',
    title: 'P-999K setup',
    command: '"$HOME/.local/bin/999k" init --orca'
  }])
  assert.deepEqual(host.refusals, [])
  await mounted.deactivate()
})

test('never launches setup for a remote workspace', async () => {
  const host = hostFor('ssh:fixture')
  const mounted = await mountWorker(worker, { host })
  assert.deepEqual(await mounted.request('setup.open', { target: 'initial' }), { opened: false })
  assert.deepEqual(host.callsOf('terminal.create'), [])
  await mounted.deactivate()
})

test('opens a terminal for the selected peer', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  assert.deepEqual(await mounted.request('setup.open', { target: 'grok-bot' }), { opened: true })
  assert.deepEqual(host.callsOf('terminal.create'), [{
    workspaceId: 'fixture',
    title: 'P-999K setup · GrokBot',
    command: '"$HOME/.local/bin/999k" init --orca --orca-peer grok-bot'
  }])
  await mounted.deactivate()
})

test('rejects an unsupported target before contacting the host', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  await assert.rejects(mounted.request('setup.open', { target: 'dot; echo fixture' }))
  assert.deepEqual(host.callsOf('workspace.readContext'), [])
  assert.deepEqual(host.callsOf('terminal.create'), [])
  await mounted.deactivate()
})

test('issues a code only for an allowed pairing target on a local workspace', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  await assert.rejects(mounted.request('setup.open', { target: 'dot', action: 'pair' }))
  assert.deepEqual(host.callsOf('terminal.create'), [])
  await mounted.request('setup.open', { target: 'cue', action: 'pair' })
  assert.deepEqual(host.callsOf('terminal.create'), [{
    workspaceId: 'fixture',
    title: 'P-999K pairing · Cue',
    command: '"$HOME/.local/bin/999k" pair offer cue'
  }])
  await mounted.deactivate()
})

test('reserves an address and attaches each pairing peer through its own terminal', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  await assert.rejects(mounted.request('setup.open', { target: 'dot', action: 'status' }))
  assert.deepEqual(host.callsOf('terminal.create'), [])
  await mounted.request('setup.open', { target: 'initial', action: 'status' })
  await mounted.request('setup.open', { target: 'initial', action: 'hosted' })
  const hostedPeers = [
    { id: 'dot', name: 'Dot' },
    { id: 'muse', name: 'Muse' },
    { id: 'grok-bot', name: 'GrokBot' },
    { id: 'cue', name: 'Cue' },
    { id: 'instinct', name: 'Instinct' }
  ]
  for (const { id } of hostedPeers) {
    await mounted.request('setup.open', { target: id, action: 'hosted' })
  }
  assert.deepEqual(host.callsOf('terminal.create'), [{
    workspaceId: 'fixture',
    title: 'P-999K status',
    command: '"$HOME/.local/bin/999k" doctor --probe-public'
  }, {
    workspaceId: 'fixture',
    title: 'P-999K hosted address',
    command: '"$HOME/.local/bin/999k" init --reserve-address'
  }, ...hostedPeers.map(({ id, name }) => ({
    workspaceId: 'fixture',
    title: `P-999K hosted setup · ${name}`,
    command: `"$HOME/.local/bin/999k" init --orca --orca-peer ${id} --orca-reserve-address`
  }))])
  await mounted.deactivate()
})

test('opens the upgrade terminal only for initial setup and rejects peer targets', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  await assert.rejects(mounted.request('setup.open', { target: 'dot', action: 'upgrade' }))
  assert.deepEqual(host.callsOf('terminal.create'), [])
  assert.deepEqual(await mounted.request('setup.open', { target: 'initial', action: 'upgrade' }), { opened: true })
  const calls = host.callsOf('terminal.create')
  assert.equal(calls.length, 1)
  assert.equal(calls[0].workspaceId, 'fixture')
  assert.equal(calls[0].title, 'P-999K upgrade')
  assert.match(calls[0].command, /install\.sh" --upgrade/)
  assert.match(calls[0].command, /launchctl kickstart -k "gui\/\$uid\/\$label"/)
  assert.match(calls[0].command, /"\$cli" --version\n"\$cli" doctor --probe-public/)
  await mounted.deactivate()
})

test('a changed release installer stops the upgrade before shell execution', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  const home = mkdtempSync(join(tmpdir(), '999k-orca-upgrade-'))
  try {
    await mounted.request('setup.open', { target: 'initial', action: 'upgrade' })
    const command = host.callsOf('terminal.create')[0].command
    writeFileSync(join(home, 'curl'), [
      '#!/bin/sh',
      'while [ "$1" != "-o" ]; do shift; done',
      'case "$3" in https://github.com/lazy9sascha/p-999k/releases/download/v*/install.sh) ;; *) exit 22 ;; esac',
      `echo 'touch "$HOME/installer-ran"' > "$2"`
    ].join('\n'), { mode: 0o700 })
    const result = spawnSync('sh', ['-c', command], {
      env: { HOME: home, TMPDIR: home, PATH: home + ':/usr/bin:/bin' }, encoding: 'utf8'
    })
    assert.equal(result.status, 1)
    assert.match(result.stderr, /installer SHA-256 mismatch/)
    assert.equal(existsSync(join(home, 'installer-ran')), false)
  } finally {
    rmSync(home, { recursive: true, force: true })
    await mounted.deactivate()
  }
})

test('upgrade retries a partial install or just the unfinished restarts', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  const home = mkdtempSync(join(tmpdir(), '999k-orca-retry-'))
  try {
    await mounted.request('setup.open', { target: 'initial', action: 'upgrade' })
    const installer = [
      'echo install >> "$HOME/log"',
      'test "$P999K_VERSION" = "$RADIO999K_VERSION"',
      'echo "$P999K_VERSION" > "$HOME/version"',
      'if [ "$FAIL" = interrupted ]; then exit 92; fi',
      'echo "$P999K_VERSION" > "$HOME/resolver-version"'
    ].join('\n')
    writeFileSync(join(home, 'fixture.sh'), installer)
    const digest = createHash('sha256').update(installer).digest('hex')
    const command = host.callsOf('terminal.create')[0].command.replace(/[a-f0-9]{64}/, digest)
    const bin = join(home, '.local/bin')
    mkdirSync(bin, { recursive: true })
    function tool(name: string, contents: string) {
      writeFileSync(join(bin, name), '#!/bin/sh\nset -eu\n' + contents + '\n', { mode: 0o700 })
    }
    tool('999k', 'echo 999k "$(cat "$HOME/version")"')
    tool('999k-dot-resolve', 'cat "$HOME/resolver-version"')
    tool('curl', 'while [ "$1" != "-o" ]; do shift; done\ncp "$HOME/fixture.sh" "$2"')
    tool('sleep', 'exit 0')
    tool('launchctl', [
      'test "$(999k-dot-resolve)" = "$(cat "$HOME/version")"',
      'if [ "$1" = print ]; then',
      '  case "$FAIL:$2" in inspect:*) exit 113 ;; absent:*|old:*/p-999k.*|current:*/pigeonmq.*) echo "Could not find service $2" >&2; exit 113 ;; esac',
      '  exit 0',
      'fi',
      'label=${3##*/}',
      'echo "$label" >> "$HOME/log"',
      'if [ "$label" = "$FAIL" ]; then exit 91; fi',
    ].join('\n'))
    function run(fail: string) {
      return spawnSync('sh', ['-c', command], {
        env: { HOME: home, TMPDIR: home, PATH: bin + ':/usr/bin:/bin', FAIL: fail }, encoding: 'utf8'
      }).status
    }
    const current = ['p-999k.hub', 'p-999k.hosted-connector', 'p-999k.email-relay']
    const old = ['pigeonmq.hub', 'pigeonmq.hosted-connector', 'pigeonmq.email-relay']
    const labels = current.flatMap((label, index) => [label, old[index]])
    // A Mac runs one set of services. The other set is not loaded.
    const loaded: Record<string, string[]> = { absent: [], old, current }
    const codes: Record<string, number> = { inspect: 1, absent: 0, old: 0, current: 0, interrupted: 92 }
    for (const fail of [...labels, ...Object.keys(codes)]) {
      writeFileSync(join(home, 'version'), '0.3.14')
      writeFileSync(join(home, 'resolver-version'), '0.3.14')
      writeFileSync(join(home, 'log'), '')
      assert.equal(run(fail), codes[fail] ?? 91)
      assert.equal(run(''), 0)
      assert.equal(readFileSync(join(home, 'resolver-version'), 'utf8').trim(), upgradeVersion)
      assert.equal(run(''), 0)
      const installs = fail === 'interrupted' ? ['install', 'install'] : ['install']
      const attempts = (loaded[fail] ?? labels).flatMap(label => label === fail ? [label, label] : [label])
      assert.deepEqual(readFileSync(join(home, 'log'), 'utf8').trim().split('\n'),
        [...installs, ...attempts])
    }
  } finally {
    rmSync(home, { recursive: true, force: true })
    await mounted.deactivate()
  }
})

test('current and newer CLIs skip download and restart', async () => {
  const host = hostFor('local')
  const mounted = await mountWorker(worker, { host })
  const home = mkdtempSync(join(tmpdir(), '999k-orca-current-'))
  try {
    await mounted.request('setup.open', { target: 'initial', action: 'upgrade' })
    const command = host.callsOf('terminal.create')[0].command
    const bin = join(home, '.local/bin')
    mkdirSync(bin, { recursive: true })
    const resolver = join(bin, '999k-dot-resolve')
    writeFileSync(resolver, '#!/bin/sh\nexit 0\n', { mode: 0o700 })
    const env = { HOME: home, TMPDIR: home, PATH: bin + ':/usr/bin:/bin' }
    for (const tool of ['curl', 'launchctl']) {
      writeFileSync(join(bin, tool), '#!/bin/sh\ntouch "$HOME/attempted"\nexit 1\n', { mode: 0o700 })
    }
    for (const version of [upgradeVersion, '99999.0.0']) {
      writeFileSync(join(bin, '999k'), `#!/bin/sh\necho 999k ${version}\n`, { mode: 0o700 })
      const result = spawnSync('sh', ['-c', command], { env, encoding: 'utf8' })
      assert.equal(result.status, version === upgradeVersion ? 0 : 1)
      assert.equal(existsSync(join(home, 'attempted')), false)
    }
    rmSync(resolver)
    writeFileSync(join(bin, '999k'), `#!/bin/sh\necho 999k ${upgradeVersion}\n`)
    const repair = spawnSync('sh', ['-c', command], { env, encoding: 'utf8' })
    assert.equal(repair.status, 1)
    assert.equal(existsSync(join(home, 'attempted')), true)
  } finally {
    rmSync(home, { recursive: true, force: true })
    await mounted.deactivate()
  }
})
