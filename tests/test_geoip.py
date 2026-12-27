"""Client locations: GeoLite2 lookups, the image build's download, the Security API.

fixtures/GeoLite2-City-Test.mmdb comes from https://github.com/maxmind/MaxMind-DB
(test-data), which publishes it for this purpose.
"""

import io
import tarfile
import urllib.error
import urllib.request
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

import backend.api as api_module
from backend.geoip import GeoIP
from backend.routes import security as security_routes
from scripts import fetch_geolite2 as fetch

ROOT = Path(__file__).resolve().parent.parent
DATABASE = Path(__file__).parent / "fixtures" / "GeoLite2-City-Test.mmdb"
LONDON = {"city": "London", "country": "United Kingdom", "country_code": "GB"}


class TestLookup:
    def test_city_and_country(self):
        assert GeoIP(DATABASE).locate("81.2.69.160") == LONDON

    @pytest.mark.parametrize("ip", ["10.0.0.1", "81.2.69.0/24", "not-an-ip", ""])
    def test_no_location(self, ip):
        assert GeoIP(DATABASE).locate(ip) is None

    def test_locate_all_keeps_known_addresses_only(self):
        assert GeoIP(DATABASE).locate_all(["81.2.69.160", "10.0.0.1", None]) == {"81.2.69.160": LONDON}

    def test_missing_or_corrupt_database(self, tmp_path):
        corrupt = tmp_path / "corrupt.mmdb"
        corrupt.write_bytes(b"not a database")
        for path in (tmp_path / "absent.mmdb", corrupt):
            geoip = GeoIP(path)
            assert not geoip.available
            assert geoip.locate("81.2.69.160") is None


def _archive(name="GeoLite2-City_20261225/GeoLite2-City.mmdb", content=None):
    content = DATABASE.read_bytes() if content is None else content
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as tar:
        info = tarfile.TarInfo(name)
        info.size = len(content)
        tar.addfile(info, io.BytesIO(content))
    return out.getvalue()


@pytest.fixture
def credentials(tmp_path):
    secrets = tmp_path / "secrets"
    secrets.mkdir()
    (secrets / "maxmind_account_id").write_text("42\n")
    (secrets / "maxmind_license_key").write_text("s3cret-key\n")
    return str(secrets)


class TestDownload:
    def _run(self, tmp_path, secrets, **urlopen):
        out = tmp_path / "out"
        with patch.object(fetch.urllib.request, "urlopen", **urlopen) as mock:
            code = fetch.main(["fetch", str(out)], secrets)
        return code, out / "GeoLite2-City.mmdb", mock

    def test_database_is_installed(self, tmp_path, credentials):
        code, database, _ = self._run(tmp_path, credentials, return_value=io.BytesIO(_archive()))
        assert code == 0
        assert GeoIP(database).locate("81.2.69.160") == LONDON

    def test_without_credentials_nothing_is_requested(self, tmp_path, capsys):
        code, database, urlopen = self._run(tmp_path, str(tmp_path / "none"))
        assert code == 0 and not database.exists()
        urlopen.assert_not_called()
        assert "MAXMIND_LICENSE_KEY" in capsys.readouterr().err

    @pytest.mark.parametrize("result", [
        {"side_effect": urllib.error.HTTPError(fetch.URL, 429, "Too Many Requests", None, None)},
        {"side_effect": urllib.error.URLError("no route")},
        {"return_value": io.BytesIO(b"<html>maintenance</html>")},
        {"return_value": io.BytesIO(_archive()[:2000])},
        {"return_value": io.BytesIO(_archive(name="x/README.txt"))},
        {"return_value": io.BytesIO(_archive(content=b"garbage"))},
    ])
    def test_a_failed_download_only_warns(self, tmp_path, credentials, capsys, result):
        code, database, _ = self._run(tmp_path, credentials, **result)
        assert code == 0 and not database.exists()
        err = capsys.readouterr().err
        assert "WARNING" in err and "s3cret-key" not in err

    def test_credentials_do_not_follow_the_redirect(self):
        request = fetch.build_request("42", "s3cret-key")
        assert request.get_header("Authorization", "").startswith("Basic ")
        redirected = urllib.request.HTTPRedirectHandler().redirect_request(
            request, None, 302, "Found", {}, "https://storage.example/db")
        assert redirected is not None and not redirected.has_header("Authorization")


class TestBuildWiring:
    def test_every_build_refreshes_the_production_image(self):
        import yaml
        compose = yaml.safe_load((ROOT / "devops/docker-compose.swarm.yml").read_text(encoding="utf-8"))
        assert compose["services"]["swarm-manager"]["build"]["args"] == {
            "GEOIP_REFRESH": "${PULSARCD_BUILD_ID:-}"}
        assert "export PULSARCD_BUILD_ID=" in (ROOT / "scripts/build-push.sh").read_text(encoding="utf-8")
        dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
        assert "ARG GEOIP_REFRESH" in dockerfile and "COPY --from=geoip /geoip/ ./geoip/" in dockerfile


class TestSecurityApi:
    @pytest.fixture(autouse=True)
    def database(self, monkeypatch):
        monkeypatch.setattr(security_routes, "geoip", GeoIP(DATABASE))

    def _get(self, client, headers, method, payload, url):
        with patch.object(api_module.logstore, method, AsyncMock(return_value=payload)):
            resp = client.get(url, headers=headers)
        assert resp.status_code == 200
        return resp.json()

    def test_overview_locates_clients_of_every_tab(self, client, auth_headers):
        payload = {"ips": [{"ip": "81.2.69.160"}],
                   "endpoints": [{"top_ips": [{"key": "89.160.20.112", "count": 1}]}],
                   "attacks": [{"top_ips": [{"key": "2.125.160.216", "count": 1}]}]}
        data = self._get(client, auth_headers, "get_security_overview", payload, "/api/security/overview")
        assert set(data["locations"]) == {"81.2.69.160", "89.160.20.112", "2.125.160.216"}
        assert data["geoip_available"] is True

    def test_requests_and_client(self, client, auth_headers):
        events = [{"client_ip": "81.2.69.160"}, {"client_ip": "10.0.0.1"}]
        data = self._get(client, auth_headers, "get_security_requests",
                         {"events": events, "limit": 500}, "/api/security/requests")
        assert data["locations"] == {"81.2.69.160": LONDON}
        data = self._get(client, auth_headers, "get_security_ip_events", [], "/api/security/ips/81.2.69.160")
        assert data["locations"] == {"81.2.69.160": LONDON}
