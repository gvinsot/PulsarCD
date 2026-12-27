#!/usr/bin/env python3
"""Download the GeoLite2 City database while the image is built.

Run by the Dockerfile's geoip stage, with the MaxMind credentials mounted as
the BuildKit secrets ``maxmind_account_id`` and ``maxmind_license_key``.

The database only adds a city and a country to the Security view, so nothing
here fails the build: without credentials, or when MaxMind refuses (GeoLite2
accounts get 30 downloads a day) or is down, a warning is printed and the image
is built without it. Credentials are never printed.

usage: fetch_geolite2.py OUT_DIR
"""

from __future__ import annotations

import base64
import io
import os
import sys
import tarfile
import urllib.request

import maxminddb

EDITION = "GeoLite2-City"
URL = f"https://download.maxmind.com/geoip/databases/{EDITION}/download?suffix=tar.gz"
SECRETS_DIR = "/run/secrets"
TIMEOUT_SECONDS = 60


def read_secret(name: str, secrets_dir: str = SECRETS_DIR) -> str:
    try:
        with open(os.path.join(secrets_dir, name), encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        return ""


def build_request(account_id: str, license_key: str) -> urllib.request.Request:
    request = urllib.request.Request(URL, headers={"User-Agent": "geolite2-fetch"})
    token = base64.b64encode(f"{account_id}:{license_key}".encode()).decode()
    # MaxMind redirects to a presigned storage URL on another host, which must
    # not receive the credentials (and rejects a second authentication).
    request.add_unredirected_header("Authorization", f"Basic {token}")
    return request


def extract_database(archive: bytes) -> bytes:
    """The .mmdb of MaxMind's archive, whose directory is named after its date."""
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as tar:
        for member in tar:
            if member.isfile() and os.path.basename(member.name) == f"{EDITION}.mmdb":
                content = tar.extractfile(member)
                if content is not None:
                    return content.read()
    raise ValueError(f"no {EDITION}.mmdb in the archive")


def install(database: bytes, out_dir: str) -> int:
    """Write the database once it proves readable; returns its build epoch."""
    with maxminddb.open_database(io.BytesIO(database), maxminddb.MODE_FD) as reader:
        metadata = reader.metadata()
    if metadata.database_type != EDITION:
        raise ValueError(f"unexpected database type {metadata.database_type!r}")
    path = os.path.join(out_dir, f"{EDITION}.mmdb")
    with open(path, "wb") as f:
        f.write(database)
    os.chmod(path, 0o644)
    return metadata.build_epoch


def main(argv: list[str], secrets_dir: str = SECRETS_DIR) -> int:
    if len(argv) != 2:
        print("usage: fetch_geolite2.py OUT_DIR", file=sys.stderr)
        return 2
    out_dir = argv[1]
    os.makedirs(out_dir, exist_ok=True)
    account_id = read_secret("maxmind_account_id", secrets_dir)
    license_key = read_secret("maxmind_license_key", secrets_dir)
    if not account_id or not license_key:
        print(f"WARNING: {EDITION} not included: set MAXMIND_ACCOUNT_ID and "
              "MAXMIND_LICENSE_KEY in devops/.env.build", file=sys.stderr)
        return 0
    try:
        with urllib.request.urlopen(build_request(account_id, license_key), timeout=TIMEOUT_SECONDS) as response:
            archive = response.read()
        epoch = install(extract_database(archive), out_dir)
    except (OSError, EOFError, ValueError, tarfile.TarError, maxminddb.InvalidDatabaseError) as exc:
        print(f"WARNING: {EDITION} not included: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 0
    print(f"{EDITION} included (build epoch {epoch})")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
