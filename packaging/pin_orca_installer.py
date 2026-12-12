#!/usr/bin/env python3
"""Check or update Orca's installer pin against a staged release."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import tarfile
from tempfile import TemporaryDirectory

from package_orca import package
from render import render


PLUGIN = Path(__file__).resolve().parents[1] / "plugins/p-999k"
PIN = re.compile(
    r"^export const upgradeVersion = '[0-9]+\.[0-9]+\.[0-9]+'\n"
    r"const installerSha256 = '[0-9a-f]{64}'$", re.MULTILINE
)


def check_plugin_archive(assets, version):
    # Compare payloads because gzip output can vary across build hosts.
    with TemporaryDirectory() as scratch:
        expected = package(version, Path(scratch))
        with tarfile.open(expected) as reference, tarfile.open(assets / expected.name) as staged:
            if staged.getnames() != reference.getnames():
                raise ValueError("Unexpected Orca archive contents.")
            for entry in staged:
                if not entry.isfile() or staged.extractfile(entry).read() != reference.extractfile(entry.name).read():
                    raise ValueError(f"Orca archive differs from the release checkout: {entry.name}")


def verify(assets, write):
    version = json.loads((PLUGIN / "orca-plugin.json").read_text())["version"]
    installer = (assets / "install.sh").read_bytes()
    with TemporaryDirectory() as scratch:
        output = Path(scratch) / "distribution"
        render(version, assets, output)
        if (output / "install.sh").read_bytes() != installer:
            raise ValueError("The installer does not match the checked release archives.")

    digest = hashlib.sha256(installer).hexdigest()
    setup = PLUGIN / "setup.ts"
    source = setup.read_text()
    updated, count = PIN.subn(
        f"export const upgradeVersion = '{version}'\nconst installerSha256 = '{digest}'", source
    )
    if count != 1:
        raise ValueError("Expected one installer pin in setup.ts.")
    if updated != source:
        if not write:
            raise ValueError("Orca's upgrade pin does not match the staged release.")
        setup.write_text(updated)
    if not write:
        check_plugin_archive(assets, version)
    print(f"Orca CLI {version} installer SHA-256 {digest}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("assets", type=Path, help="Staged installer, SHA256SUMS, native archives and final Orca archive")
    cli.add_argument("--write", action="store_true", help="Update the two pin constants in setup.ts")
    args = cli.parse_args()
    try:
        verify(args.assets, args.write)
    except (KeyError, ValueError, OSError, tarfile.TarError) as error:
        cli.exit(1, f"999k: {error}\n")
