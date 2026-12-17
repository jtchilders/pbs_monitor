"""Single-hostname multi-system dashboard: path-prefix re-rooting + switcher."""
import re
from pathlib import Path

import pytest

from pbs_monitor.web.base_path import (
    SWITCHER_PLACEHOLDER, parse_base_path, parse_systems, render_page_html)

STATIC = Path(__file__).resolve().parents[1] / "pbs_monitor" / "web" / "static"
SYSTEMS = [("polaris", "/polaris"), ("aurora", "/aurora")]
PAGES = ["index.html", "analytics.html", "leaderboard.html",
         "user.html", "project.html", "reservation.html"]
UNPREFIXED = re.compile(r"""["'`]/(api|page|css|js|analytics|leaderboard)\b""")


def test_parse_base_path_fails_closed():
    assert parse_base_path(None) == ""
    assert parse_base_path("/aurora/") == "/aurora"
    for bad in ["aurora", "/a/b", "/a b", "//x", "/x?y", "javascript:x"]:
        with pytest.raises(ValueError):
            parse_base_path(bad)


def test_parse_systems():
    assert parse_systems("polaris=/polaris, aurora=/aurora") == SYSTEMS
    assert parse_systems("") == []
    for bad in ["polaris", "=/x", "a\"b=/x", "x=/a/b"]:
        with pytest.raises(ValueError):
            parse_systems(bad)


@pytest.mark.parametrize("page", PAGES)
def test_every_page_is_fully_rerooted(page):
    out = render_page_html((STATIC / page).read_text(), "/aurora", SYSTEMS, "aurora")
    assert not UNPREFIXED.findall(out), UNPREFIXED.findall(out)[:5]
    assert not re.search(r'(href|src)="(css|js)/', out)
    assert 'var B="/aurora";window.PBS_BASE=B' in out
    assert SWITCHER_PLACEHOLDER not in out


def test_switcher_marks_current_and_only_on_multi_system():
    html = (STATIC / "index.html").read_text()
    out = render_page_html(html, "/aurora", SYSTEMS, "aurora")
    assert '<option value="/aurora" selected>Aurora</option>' in out
    assert '<option value="/polaris">Polaris</option>' in out
    single = render_page_html(html, "", [], "polaris")
    assert "system-switcher" not in single and SWITCHER_PLACEHOLDER not in single


def test_no_base_path_leaves_urls_untouched():
    html = (STATIC / "index.html").read_text()
    assert render_page_html(html, "", [], None) == html.replace(SWITCHER_PLACEHOLDER, "")


def test_served_pages_and_api_through_app(monkeypatch, tmp_path):
    from fastapi.testclient import TestClient
    from pbs_monitor.config import Config
    from pbs_monitor.web.server import create_app

    monkeypatch.setenv("PBS_MONITOR_BASE_PATH", "/aurora")
    monkeypatch.setenv("PBS_MONITOR_SYSTEMS", "polaris=/polaris,aurora=/aurora")
    monkeypatch.setenv("PBS_MONITOR_SYSTEM", "aurora")
    cfg = Config()
    cfg.database.url = f"sqlite:///{tmp_path}/x.db"
    from sqlalchemy import create_engine
    from pbs_monitor.database.models import Base
    Base.metadata.create_all(create_engine(cfg.database.url))
    with TestClient(create_app(cfg)) as c:
        for route in ["/", "/analytics", "/leaderboard", "/page/user/u"]:
            r = c.get(route)
            assert r.status_code == 200 and "/aurora/" in r.text
            assert r.headers["cache-control"] == "no-cache"
        assert c.get("/css/dashboard.css").status_code == 200   # gateway strips the prefix
