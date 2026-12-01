"""Minimal client for the FMI open data WFS 2.0 API (no API key needed)."""

from __future__ import annotations

import time
import urllib.error
import urllib.parse
import urllib.request

WFS_URL = "https://opendata.fmi.fi/wfs"
USER_AGENT = "fmi-weather-lakehouse/0.1 (+https://github.com/MedalKing/fmi-weather-lakehouse)"

# FMI allows 600 requests per 5 minutes; one request every 2 s stays far below that.
MIN_INTERVAL_S = 2.0
RETRY_STATUSES = {429, 500, 502, 503, 504}

_last_request = 0.0


def build_url(stored_query_id: str, **params: str | int | float) -> str:
    """Return a GetFeature URL for a stored query. Parameters keep their given order."""
    query = {
        "service": "WFS",
        "version": "2.0.0",
        "request": "getFeature",
        "storedquery_id": stored_query_id,
        **{k: str(v) for k, v in params.items()},
    }
    return f"{WFS_URL}?{urllib.parse.urlencode(query, safe=',:')}"


def fetch(url: str, *, retries: int = 4, timeout: float = 300.0) -> bytes:
    """GET a URL politely: throttled, with exponential back-off on transient errors."""
    global _last_request
    for attempt in range(retries + 1):
        wait = _last_request + MIN_INTERVAL_S - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        _last_request = time.monotonic()
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read()
        except urllib.error.HTTPError as err:
            if err.code not in RETRY_STATUSES or attempt == retries:
                raise
        except (urllib.error.URLError, TimeoutError):
            if attempt == retries:
                raise
        time.sleep(10 * 2**attempt)
    raise AssertionError("unreachable")
