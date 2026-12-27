"""City and country of client addresses, from the GeoLite2 City database.

The image build downloads the database (scripts/fetch_geolite2.py). It is
optional: without it, every lookup answers None and the Security view says so.
"""

import ipaddress
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

import maxminddb
import structlog

logger = structlog.get_logger()

DATABASE_PATH = Path(__file__).resolve().parent.parent / "geoip" / "GeoLite2-City.mmdb"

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
                logger.warning("No GeoLite2 database: client locations are unavailable", path=str(self._path))
            except (OSError, ValueError, maxminddb.InvalidDatabaseError) as e:
                logger.error("Unreadable GeoLite2 database", path=str(self._path), error=str(e))
        return self._reader

    @property
    def available(self) -> bool:
        return self._database() is not None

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
