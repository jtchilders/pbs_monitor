"""Multi-system front door for the dashboard.

One hostname serves several clusters, one dashboard instance per cluster
behind a path prefix (``/polaris``, ``/aurora``).  The gateway strips the
prefix before forwarding, so FastAPI routes stay rooted at ``/``; this module
re-roots the browser-facing URLs in the served HTML at the prefix and renders
the system switcher.

Configuration (environment):
  PBS_MONITOR_BASE_PATH  ''  or '/name'           - this instance's prefix
  PBS_MONITOR_SYSTEMS    'polaris=/polaris,aurora=/aurora' - switcher entries
"""
from __future__ import annotations

import html as _html
import json
import re

_BASE_PATH_RE = re.compile(r"^(/[A-Za-z0-9_-]+)?$")
# Quoted absolute app URLs: "/api/..", '/page/..', `/js/..`, "/analytics", ...
_ABS_URL_RE = re.compile(r"""(["'`])/(api|page|css|js|analytics|leaderboard)(?=[/"'`?])""")
# Relative asset refs: href="css/x.css", src="js/x.js"
_REL_ASSET_RE = re.compile(r'((?:href|src)=")(css|js)/')
# Bare root link: href="/"
_ROOT_HREF_RE = re.compile(r'href="/"')

SWITCHER_PLACEHOLDER = '<span id="pbs-system-switcher"></span>'


def parse_base_path(value: str | None) -> str:
    """Validate a base path ('' or '/name'); fail closed on anything else."""
    value = (value or "").strip().rstrip("/")
    if not _BASE_PATH_RE.match(value):
        raise ValueError(f"invalid base path {value!r}: expected '' or '/name'")
    return value


def parse_systems(value: str | None) -> list[tuple[str, str]]:
    """Parse 'polaris=/polaris,aurora=/aurora' into [(name, path), ...]."""
    out: list[tuple[str, str]] = []
    for item in (value or "").split(","):
        item = item.strip()
        if not item:
            continue
        name, sep, path = item.partition("=")
        name = name.strip()
        if not sep or not re.fullmatch(r"[A-Za-z0-9_-]+", name):
            raise ValueError(f"invalid PBS_MONITOR_SYSTEMS entry {item!r}: expected name=/path")
        out.append((name, parse_base_path(path)))
    return out


# Switch system while keeping the current sub-page and query string
# (e.g. /aurora/analytics?days=7 -> /polaris/analytics?days=7).
_SWITCH_JS = (
    "var B=window.PBS_BASE||'',p=location.pathname;"
    "if(B&&(p===B||p.indexOf(B+'/')===0))p=p.slice(B.length);"
    "location.href=this.value+(p||'/')+location.search;"
)


def switcher_html(systems: list[tuple[str, str]], current: str | None) -> str:
    if len(systems) < 2:
        return ""
    opts = "".join(
        f'<option value="{_html.escape(path)}"{" selected" if name == current else ""}>'
        f"{_html.escape(name.capitalize())}</option>"
        for name, path in systems
    )
    return (
        '<select class="system-switcher" aria-label="System" title="Switch system" '
        f'onchange="{_html.escape(_SWITCH_JS)}">{opts}</select>'
    )


def _fetch_shim(base: str) -> str:
    # External JS files issue fetch('/api/...'); prefix root-relative URLs at runtime.
    return (
        "<script>(function(){var B=%s;window.PBS_BASE=B;var f=window.fetch;"
        "window.fetch=function(u,o){if(typeof u===\"string\"&&u.charAt(0)===\"/\"&&"
        "u.charAt(1)!==\"/\"&&u!==B&&u.indexOf(B+\"/\")!==0)u=B+u;"
        "return f.call(this,u,o);};})();</script>" % json.dumps(base)
    )


def render_page_html(html: str, base: str, systems: list[tuple[str, str]],
                     current: str | None) -> str:
    """Re-root absolute URLs at ``base`` and fill in the system switcher."""
    html = html.replace(SWITCHER_PLACEHOLDER, switcher_html(systems, current))
    if not base:
        return html
    html = _ABS_URL_RE.sub(lambda m: f"{m.group(1)}{base}/{m.group(2)}", html)
    html = _REL_ASSET_RE.sub(lambda m: f"{m.group(1)}{base}/{m.group(2)}/", html)
    html = _ROOT_HREF_RE.sub(f'href="{base}/"', html)
    return html.replace("<head>", "<head>\n    " + _fetch_shim(base), 1)
