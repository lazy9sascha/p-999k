# Release installers

To build for hosted setup, set `RADIO999K_RELEASE_REGISTRATION_URL` to the approved public HTTPS registration origin before running `scripts/package-release.sh`. The release workflow reads the repository variable with the same name. The build embeds this public address in the CLI. The registration service controls which peer routes each installation can attach. Leave the variable unset for a local distribution. Users request browser enrollment with `init --reserve-address` or with `--orca-reserve-address` when setting up an Orca peer. Keep management credentials on the operator Mac.

Build and smoke-test each native archive before rendering its installers.

```sh
python3 packaging/render.py 0.3.15 target/artifacts target/distribution
```

The archive directory must contain `SHA256SUMS` and the archives it lists.
Use a new output directory. The renderer checks the archive hashes and layout.
It generates three install paths for the same release:

- `install.sh`: a release asset. It installs both binaries in `$HOME/.local/bin` by default.
  When the matching native archive is beside the downloaded script, the installer uses that file and verifies the same pinned checksum.
  Use `--bin-dir /absolute/path` to choose another writable directory.
  It does not replace existing files that differ from the release binaries.
  If another install holds the directory lock, try again after it stops.
  After a forced stop, verify no installer is running before removing a stale
  `.pigeonmq-install.lock` directory.
- `npm/`: the unpublished npm package. It contains the exact generated script.
  The launcher verifies both files before each run. It keeps them in
  `$HOME/.local/share/999k/npm/<version>-<target>/bin`, not in the npm cache.
- `radio999k.rb`: the unpublished Homebrew formula. Homebrew checks the pinned
  archive SHA-256 before installation.

The direct and npm installers require `sh`, `curl`, `tar`, and either `sha256sum`
or `shasum`. None of the installers starts a service, configures a tunnel, or
copies credentials. The installer renderer requires Python.

Rendering does not publish anything. Publish the archives before enabling the
npm package or formula so their pinned URLs can resolve.

The release needs three native archives: macOS on Apple Silicon, Linux on x86-64, and Linux on ARM64. Each archive contains both executables.

## Upgrade an existing installation

Run `sh ./install.sh --upgrade` to upgrade the pair in `$HOME/.local/bin`.
The installer prints the backup path for each binary it replaces.
To select another tagged release, set `RADIO999K_VERSION` (or its older name
`PIGEONMQ_VERSION`) to a version such as `0.3.15` or `v0.3.15`. The installer
downloads that release’s installer and uses its checksum pins. If both
variables are set, `RADIO999K_VERSION` takes precedence.

The new installer writes `999k` and `999k-dot-resolve`. It leaves older
`pigeonmq` executables, your hub home, queue, bearer files, and service settings
in place.

A managed hub's LaunchAgent and an Orca tool may point at an absolute executable
path. To upgrade those callers without rebinding them, back up the installed
binary and place the verified new binary at the same path as a regular executable.
Keep the existing owner and permissions. A symlink to a different executable
may fail managed service ownership checks. Use your existing service's restart
procedure and verify the original home with `999k health --home <existing-home>`.

Restart the managed services on macOS to load the upgraded binary.

```sh
launchctl kickstart -k "gui/$(id -u)/pigeonmq.hub" && launchctl kickstart -k "gui/$(id -u)/pigeonmq.hosted-connector"
```

Use `RADIO999K_BIN` to refer to the new executable when following the quickstart.
The Homebrew formula is named `radio999k` and installs commands named `999k`
and `999k-dot-resolve`. The npm package is named `@lazy9sascha/999k`.

## Orca plugin archive

Install the [0.3.15 CLI](../docs/orca.md#install-the-cli-and-plugin) first.
The plugin runs `$HOME/.local/bin/999k` and requires Orca 1.4.268 or later.
Download `p-999k-0.3.15.tar.gz` and `SHA256SUMS-orca` from the
[0.3.15 release](https://github.com/lazy9sascha/p-999k/releases/tag/v0.3.15).
Run these commands in the download directory.

```sh
(
	set -e
	orca_bin=$(command -v orca || printf "%s" /Applications/Orca.app/Contents/Resources/bin/orca)
	shasum -a 256 --check SHA256SUMS-orca
	tar -xzf p-999k-0.3.15.tar.gz
	"$orca_bin" plugin validate ./p-999k-0.3.15
	"$orca_bin" plugin install ./p-999k-0.3.15
)
```

The catalog ID is `lazy9sascha.p-999k`. Existing local installations of 0.2.0 use `local.radio999k`. The trusted worker uses `workspace:read` to find the active local workspace and `terminal:send` to run the setup command in a terminal there. To remove the installed plugin and its approval, run `orca plugin uninstall lazy9sascha.p-999k`. The first install can stop to request approval. Review the access and use the approval command Orca prints for that exact archive. After installation, open **P-999K** in your local workspace. For a custom 999K
executable path, run that executable's `init --orca` in a local Orca terminal.

### Build a plugin archive

The archive version comes from the plugin manifest. Run these commands
from the repository root with Python 3 and `jq`.

```sh
(
	set -e
	version=$(jq -er .version plugins/p-999k/orca-plugin.json)
	python3 packaging/package_orca.py "$version" target/orca-plugin
	python3 tests/orca_release_package.py
	cd target/orca-plugin
	shasum -a 256 "p-999k-$version.tar.gz" > SHA256SUMS-orca
)
```

The Orca upgrade button targets a published CLI release. When updating its
target, set `upgradeVersion` and `installerSha256` together in
`plugins/p-999k/setup.ts`. Check the versioned release asset's SHA-256
before submitting the plugin for review.

For a catalog release, commit the new plugin version in `plugins/p-999k`.
Run `orca plugin release-entry plugins/p-999k` and add its output to the
plugin's releases in `orca-catalog.json`. Validate the catalog with
`orca plugin validate orca-catalog.json`. Tag the commit that contains the
updated catalog once for both the CLI and the plugin, for example `v0.3.15`.
