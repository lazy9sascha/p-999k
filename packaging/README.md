# Release installers

To build for hosted setup, set `P999K_RELEASE_REGISTRATION_URL` to the approved public HTTPS registration origin before running `scripts/package-release.sh`. The release workflow reads the repository variable with the same name, or the earlier `RADIO999K_RELEASE_REGISTRATION_URL`. The build embeds this public address in the CLI. The registration service controls which peer routes each installation can attach. The script stops if the variable is missing. For a local test archive, use a placeholder such as `https://registration.example.invalid`. Users request browser enrollment with `init --reserve-address` or with `--orca-reserve-address` when setting up an Orca peer. Keep management credentials on the operator Mac.

Build and smoke-test each native archive before rendering its installers.

```sh
python3 packaging/render.py 0.3.19 target/artifacts target/distribution
```

The archive directory must contain `SHA256SUMS` and the archives it lists.
Use a new output directory. The renderer checks the archive hashes and layout.
It generates three install paths for the same release:

- `install.sh`: a release asset. It installs both binaries in `$HOME/.local/bin` by default.
  When the matching native archive is beside the downloaded script, the installer uses that file and verifies the same pinned checksum.
  Use `--bin-dir /absolute/path` to choose another writable directory.
  It does not replace existing files that differ from the release binaries.
  If another install holds the directory lock, wait for it to finish and retry.
- `npm/`: the unpublished npm package. It contains the exact generated script.
  The launcher verifies both files before each run. It keeps them in
  `$HOME/.local/share/999k/npm/<version>-<target>/bin`, not in the npm cache.
- `p-999k.rb`: the unpublished Homebrew formula. Homebrew checks the pinned
  archive SHA-256 before installation.

The direct and npm installers require `sh`, `curl`, `tar`, and either `sha256sum`
or `shasum`. None of the installers starts a service, configures a tunnel, or
copies credentials. The installer renderer requires Python.

Rendering does not publish anything. Publish the archives before enabling the
npm package or formula so their pinned URLs can resolve.

The release needs three native archives: macOS on Apple Silicon, Linux on x86-64, and Linux on ARM64. Each archive contains both executables.

## Upgrade an existing installation

If you upgrade a hub from 0.3.19 or earlier to a later release, first read
[Update the peers with the hub](../docs/quickstart.md#update-the-peers-with-the-hub).

Run `sh ./install.sh --upgrade` to upgrade the pair in `$HOME/.local/bin`.
The installer prints the backup path for each binary it replaces.
To select another tagged release, set `P999K_VERSION` to a version such as `0.3.19` or `v0.3.19`. The installer
downloads that release’s installer and uses its checksum pins. The
earlier names `RADIO999K_VERSION` and `PIGEONMQ_VERSION` still work. The newest
name takes precedence.

If an upgrade stops between file replacements, the two executables can be
from different releases. Retry the same upgrade before restarting services.
With a directory lock from Perl or `flock`, the installer can reuse its marked
staging directory after the previous installer and its children exit.

The installer holds two lock directories, `.999k-install.lock` and the
`.pigeonmq-install.lock` of earlier releases. Older installers and systems
without a directory lock can leave one of them unmarked. If the lock error persists, confirm that all installers
and their child processes have stopped. Before starting another install, move
the lock directory shown in the error to an unused name. Retry the upgrade.
Keep the `.bak.*` files until you verify both executables.

The new installer writes `999k` and `999k-dot-resolve`. It leaves older
`pigeonmq` executables, your hub home, queue, bearer files, and service settings
in place.

A managed hub's LaunchAgent and an Orca tool may point at an absolute executable
path. To upgrade those callers without rebinding them, back up the installed
binary and place the verified new binary at the same path as a regular executable.
Keep the existing owner and permissions. A symlink to a different executable
may fail managed service ownership checks. Use your existing service's restart
procedure and verify the original home with `999k health --home <existing-home>`.

On macOS, restart each loaded service to use the upgraded binary.
Skip the connector or email relay if it is not installed. The installer prints the
names for this Mac. A home from 0.3.18 or earlier uses `pigeonmq.` instead of `p-999k.`.

```sh
launchctl kickstart -k "gui/$(id -u)/p-999k.hub"
launchctl kickstart -k "gui/$(id -u)/p-999k.hosted-connector"
launchctl kickstart -k "gui/$(id -u)/p-999k.email-relay"
```

When you use **Upgrade CLI** in Orca, it restarts the loaded services.
If installation or a restart fails, click **Upgrade CLI** again. Orca retries an
interrupted install before it finishes the remaining restarts.

Use `P999K_BIN` to refer to the new executable when following the quickstart.
The Homebrew formula is named `p-999k` and installs commands named `999k`
and `999k-dot-resolve`. The npm package is named `@lazy9sascha/999k`.

## Orca plugin archive

Install the [0.3.19 CLI](../docs/orca.md#install-the-cli-and-plugin) first.
The plugin runs `$HOME/.local/bin/999k` and requires Orca 1.4.268 or later.
Download `p-999k-0.3.19.tar.gz` and `SHA256SUMS-orca` from the
[0.3.19 release](https://github.com/lazy9sascha/p-999k/releases/tag/v0.3.19).
Run these commands in the download directory.

```sh
(
	set -e
	orca_bin=$(command -v orca || printf "%s" /Applications/Orca.app/Contents/Resources/bin/orca)
	shasum -a 256 --check SHA256SUMS-orca
	tar -xzf p-999k-0.3.19.tar.gz
	"$orca_bin" plugin validate ./p-999k-0.3.19
	"$orca_bin" plugin install ./p-999k-0.3.19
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

### Match the Orca upgrade button to the release

1. Commit the version changes on the release branch. Run **Release artifacts**
   manually on that commit. Save the three native archives, `SHA256SUMS` and
   `install.sh` from that run in one staging directory.
2. Run `python3 -B packaging/pin_orca_installer.py STAGING --write`. It checks
   the archives and reproduces the installer before updating the version and
   SHA-256 in `plugins/p-999k/setup.ts`. Commit the pin.
3. Run `orca plugin release-entry plugins/p-999k`. Add its output to
   `orca-catalog.json`, run `orca plugin validate orca-catalog.json` and commit
   the catalog. Open the version PR.
4. Check that only the pin and catalog changed since the native build.
   Take the Orca archive and its checksum from the final PR build. Use the
   original staged native files. A rebuild can change archive checksums.
5. Keep exactly seven files in staging. Complete [the review](../REVIEW.md).
   After the required checks pass, use **Create a merge commit** for the
   `release/VERSION` PR. A squash or rebase can remove the commit that
   `orca-catalog.json` pins.

### Verify and publish

Use a clean checkout of the merge commit with full history on a trusted Mac.
Install Orca Desktop, Python 3.12+, Node 24, npm and the authenticated GitHub
CLI. Keep staging outside the checkout. Replace PR with the PR number.

```sh
python3.12 -B scripts/publish-release.py PR STAGING
```

This checks the merged tree, review, CI, installer pins, Orca archive and both
hosts. The catalog commit must be an ancestor of the merge and contain the
same Orca plugin tree. The script runs `orca plugin inspect` on that pinned
tree and checks its content hash against the catalog. The check rejects existing tags and versions at or
below the latest stable release. With publication approval, repeat the
command with `--publish`.
It verifies the draft's target and file digests before publishing the tag and
release. On interruption, inspect the draft and rerun with the same files.

**Verify public release** checks the latest GitHub release, public downloads,
Orca Community and Paseo. A registry delay leaves that check red. After the
listings update, run `gh workflow run publication.yml -f tag=v0.3.19` with the
new tag. Manual runs check the named release against the current listings.

### Check Paseo publication

Submit the release commit and `plugins/paseo-p-999k` to
[getpaseo/plugins](https://github.com/getpaseo/plugins). Update the linked
issue if a review is open. The reviewer's intake snapshot can lag the issue.
Run `python3 scripts/check-paseo-release.py v0.3.19` to check both the listing
and the install record. Add `--issue NUMBER --pr NUMBER` to inspect a review.
Exit code 1 means the public pins differ. Exit code 2 means the check failed.
