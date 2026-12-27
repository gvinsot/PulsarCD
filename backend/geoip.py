"""City and country of client addresses, from a local city database.

The image build downloads GeoLite2 City or, without MaxMind credentials, DB-IP
City Lite, which has the same format (scripts/fetch_geolite2.py). It is optional: without it, every lookup answers None and the Security view says so.
"""

import ipaddress
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

import maxminddb
import structlog

logger = structlog.get_logger()

DATABASE_PATH = Path(__file__).resolve().parent.parent / "geoip" / "city.mmdb"

Location = Dict[str, Optional[str]]


class GeoIP:
    """Reader opened on first use and kept open: the file never changes in an image."""

    def __init__(self, path: Path = DATABASE_PATH):
        self._path = path
        self._reader: Optional[maxminddb.Reader] = None
        self._opened = False

    def _database(self) -> Optional[maxminddb.Reader]:
        if not self._opened:
            self._opened = True
            try:
                self._reader = maxminddb.open_database(str(self._path))
            except FileNotFoundError:
                logger.warning("No city database: client locations are unavailable", path=str(self._path))
            except (OSError, ValueError, maxminddb.InvalidDatabaseError) as e:
                logger.error("Unreadable city database", path=str(self._path), error=str(e))
        return self._reader

    @property
    def available(self) -> bool:
        return self._database() is not None

    @property
    def database_type(self) -> Optional[str]:
        """"GeoLite2-City" or "DBIP-City-Lite"; the view credits the source."""
        reader = self._database()
        return reader.metadata().database_type if reader else None

    def locate(self, ip: str) -> Optional[Location]:
        """City and country (English names) of one address; None when unknown.

        The city is often missing, notably for hosting providers. A CIDR range
        has no single location and is not looked up.
        """
        reader = self._database()
        if reader is None:
            return None
        try:
            record: Any = reader.get(ipaddress.ip_address(ip))
        except (ValueError, maxminddb.InvalidDatabaseError):
            return None
        if not isinstance(record, dict):
            return None
        # An address may only have the country its network is registered in.
        country = record.get("country") or record.get("registered_country") or {}
        location = {
            "city": record.get("city", {}).get("names", {}).get("en"),
            "country": country.get("names", {}).get("en"),
            "country_code": country.get("iso_code"),
        }
        return location if location["city"] or location["country"] else None

    def locate_all(self, ips: Iterable[Optional[str]]) -> Dict[str, Location]:
        """Address -> location, for the known ones only."""
        located = {ip: self.locate(ip) for ip in {ip for ip in ips if ip}}
        return {ip: location for ip, location in located.items() if location}


geoip = GeoIP()
