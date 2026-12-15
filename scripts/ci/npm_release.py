"""Validate the packed npm artifact before granting a separate job OIDC access."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import tarfile
import time
from urllib.error import HTTPError
from urllib.request import urlopen


PACKAGE = "@riaskov/nevo-messaging"
REPOSITORY = "https://github.com/ARyaskov/nevo-messaging.git"
REGISTRY = "https://registry.npmjs.org/@riaskov%2Fnevo-messaging"
NUMBER = r"(?:0|[1-9][0-9]*)"
IDENTIFIER = rf"(?:{NUMBER}|[0-9A-Za-z-]*[A-Za-z-][0-9A-Za-z-]*)"
VERSION = re.compile(rf"{NUMBER}\.{NUMBER}\.{NUMBER}(?:-{IDENTIFIER}(?:\.{IDENTIFIER})*)?")


def check_archive(path):
    with tarfile.open(path, "r:gz") as archive:
        manifest = json.load(archive.extractfile("package/package.json"))
        files = {member.name for member in archive if member.isfile() and member.size}
    if manifest["name"] != PACKAGE or manifest["repository"]["url"] != REPOSITORY:
        raise ValueError("Unexpected package name or GitHub repository")
    if manifest.get("private") or manifest.get("publishConfig"):
        raise ValueError("Unexpected publication settings in the packed manifest")
    required = {
        "dist/index.js", "dist/index.d.ts", "dist/devtools-ui/public/index.html",
        "dist/devtools-ui/public/app.js", "dist/devtools-ui/public/app.css",
        manifest["main"], manifest["types"], *manifest["bin"].values(),
    }
    missing = sorted(f for f in required if "package/" + f.removeprefix("./") not in files)
    if missing:
        raise ValueError(f"Missing files in npm archive: {missing}")
    version = manifest["version"]
    if not VERSION.fullmatch(version):
        raise ValueError("Expected a canonical npm version without build metadata")
    return version


def channel_for(version, tag, prerelease):
    if tag not in {version, "v" + version}:
        raise ValueError("The release tag must match the packed package version")
    if "-" in version:
        return "next"
    if prerelease:
        raise ValueError("Use a prerelease package version for a GitHub prerelease")
    return "latest"


def should_publish(version, data):
    try:
        with urlopen(f"{REGISTRY}/{version}", timeout=20) as response:
            existing = json.load(response)
    except HTTPError as error:
        error.close()
        if error.code == 404:
            return True
        raise
    integrity = "sha512-" + base64.b64encode(hashlib.sha512(data).digest()).decode()
    if existing["dist"]["integrity"] != integrity:
        raise ValueError("npm already contains different bytes for this version. Bump the version.")
    return False


def wait_for_publication(version, data, timeout=900):
    # npm accepts the upload before the public version endpoint becomes readable.
    deadline = time.monotonic() + timeout
    while should_publish(version, data):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"{PACKAGE}@{version} is still unavailable. Check npm before retrying.")
        print(f"Waiting for npm to expose {PACKAGE}@{version}...", flush=True)
        time.sleep(min(20, remaining))
    print(f"Confirmed the published SHA-512 integrity for {PACKAGE}@{version}.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--tag")
    mode.add_argument("--wait-for-publication", action="store_true")
    args = parser.parse_args()
    version = check_archive(args.archive)
    print(f"Verified {PACKAGE}@{version}")
    if args.wait_for_publication:
        wait_for_publication(version, args.archive.read_bytes())
        return
    if args.tag is None:
        return
    channel = channel_for(version, args.tag, os.environ.get("PRERELEASE") == "true")
    data = args.archive.read_bytes()
    publish = should_publish(version, data)
    if not publish:
        print(f"{PACKAGE}@{version} already matches the archive. Skipping publication.")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print(f"publish={str(publish).lower()}", file=output)
        print(f"channel={channel}", file=output)
        print(f"checksum={hashlib.sha256(data).hexdigest()}", file=output)


if __name__ == "__main__":
    main()
