#!/usr/bin/env python3
"""Download the city database of the Security view while the image is built.

Run by the Dockerfile's geoip stage. GeoLite2 City comes first, with the MaxMind
credentials mounted as the BuildKit secrets ``maxmind_account_id`` and
``maxmind_license_key``. Without them, or when MaxMind refuses (GeoLite2
accounts get 30 downloads a day) or is down, DB-IP City Lite is used instead: it
has the same format and needs no account.

The database only adds a city and a country to the Security view, so nothing
here fails the build: when both downloads fail, a warning is printed and the
image is built without it. Credentials are never printed.

usage: fetch_geolite2.py OUT_DIR
"""

from __future__ import annotations

import base64
import gzip
import io
import os
import sys
import tarfile
import urllib.request
import zlib
from datetime import date, timedelta

import maxminddb

EDITION = "GeoLite2-City"
URL = f"https://download.maxmind.com/geoip/databases/{EDITION}/download?suffix=tar.gz"
DBIP_EDITION = "DBIP-City-Lite"
DBIP_URL = "https://download.db-ip.com/free/dbip-city-lite-{month}.mmdb.gz"
# Read by backend/geoip.py, whichever the source.
FILENAME = "city.mmdb"
USER_AGENT = "geolite2-fetch"
SECRETS_DIR = "/run/secrets"
TIMEOUT_SECONDS = 60
DOWNLOAD_ERRORS = (OSError, EOFError, ValueError, zlib.error, tarfile.TarError,
                   maxminddb.InvalidDatabaseError)


def read_secret(name: str, secrets_dir: str = SECRETS_DIR) -> str:
    try:
        with open(os.path.join(secrets_dir, name), encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        return ""


def build_request(account_id: str, license_key: str) -> urllib.request.Request:
    request = urllib.request.Request(URL, headers={"User-Agent": USER_AGENT})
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


def install(database: bytes, out_dir: str, edition: str) -> int:
    """Write the database once it proves readable; returns its build epoch."""
    with maxminddb.open_database(io.BytesIO(database), maxminddb.MODE_FD) as reader:
        metadata = reader.metadata()
    if metadata.database_type != edition:
        raise ValueError(f"unexpected database type {metadata.database_type!r}")
    path = os.path.join(out_dir, FILENAME)
    with open(path, "wb") as f:
        f.write(database)
    os.chmod(path, 0o644)
    return metadata.build_epoch


def download(request: urllib.request.Request) -> bytes:
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        return response.read()


def fetch_maxmind(out_dir: str, secrets_dir: str) -> bool:
    account_id = read_secret("maxmind_account_id", secrets_dir)
    license_key = read_secret("maxmind_license_key", secrets_dir)
    if not account_id or not license_key:
        print(f"{EDITION} skipped: MAXMIND_ACCOUNT_ID and MAXMIND_LICENSE_KEY "
              "are not set in devops/.env.build", file=sys.stderr)
        return False
    try:
        archive = download(build_request(account_id, license_key))
        epoch = install(extract_database(archive), out_dir, EDITION)
    except DOWNLOAD_ERRORS as exc:
        print(f"WARNING: {EDITION} not included: {type(exc).__name__}: {exc}", file=sys.stderr)
        return False
    print(f"{EDITION} included (build epoch {epoch})")
    return True


def dbip_months(today: date) -> list[str]:
    """This month and the previous one: a new edition may be late on the 1st."""
    previous = today.replace(day=1) - timedelta(days=1)
    return [today.strftime("%Y-%m"), previous.strftime("%Y-%m")]


def fetch_dbip(out_dir: str) -> bool:
    for month in dbip_months(date.today()):
        request = urllib.request.Request(DBIP_URL.format(month=month), headers={"User-Agent": USER_AGENT})
        try:
            install(gzip.decompress(download(request)), out_dir, DBIP_EDITION)
        except DOWNLOAD_ERRORS as exc:
            print(f"WARNING: {DBIP_EDITION} {month} not included: {type(exc).__name__}: {exc}", file=sys.stderr)
            continue
        print(f"{DBIP_EDITION} {month} included")
        return True
    return False


def main(argv: list[str], secrets_dir: str = SECRETS_DIR) -> int:
    if len(argv) != 2:
        print("usage: fetch_geolite2.py OUT_DIR", file=sys.stderr)
        return 2
    out_dir = argv[1]
    os.makedirs(out_dir, exist_ok=True)
    if not fetch_maxmind(out_dir, secrets_dir) and not fetch_dbip(out_dir):
        print("WARNING: no city database: the Security view will not locate clients", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
