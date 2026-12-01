"""Minimal client for the FMI open data WFS 2.0 API (no API key needed)."""

from __future__ import annotations

import http.client
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

WFS_URL = "https://opendata.fmi.fi/wfs"
USER_AGENT = "fmi-weather-lakehouse/0.1 (+https://github.com/MedalKing/fmi-weather-lakehouse)"

# FMI allows 600 requests per 5 minutes; one request every 2 s stays far below that.
MIN_INTERVAL_S = 2.0
RETRY_STATUSES = {429, 500, 502, 503, 504}
# Back-off doubles from 15 s: 15+30+60+120+240 = 465 s over 5 retries, which outlasts
# FMI's 5-minute rate-limit window.
RETRIES = 5
BACKOFF_BASE_S = 15.0
MAX_RETRY_AFTER_S = 600.0

NS = {
    "wfs": "http://www.opengis.net/wfs/2.0",
    "ows": "http://www.opengis.net/ows/1.1",
}

_last_request: float | None = None


class WfsResponseError(ValueError):
    """The response is not a complete WFS FeatureCollection."""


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


def _throttle() -> None:
    global _last_request
    if _last_request is not None:
        wait = _last_request + MIN_INTERVAL_S - time.monotonic()
        if wait > 0:
            time.sleep(wait)
    _last_request = time.monotonic()


def _retry_after(err: urllib.error.HTTPError) -> float:
    value = err.headers.get("Retry-After", "") if err.headers else ""
    try:
        return min(float(value), MAX_RETRY_AFTER_S)
    except ValueError:
        return 0.0  # missing, or an HTTP date: fall back to the computed back-off


def fetch(url: str, *, retries: int = RETRIES, timeout: float = 300.0) -> bytes:
    """GET a URL politely: throttled, with exponential back-off on transient errors.

    Retries 429/5xx responses (honouring Retry-After), connection errors, and
    connections that drop mid-response. Other HTTP errors fail at once.
    """
    for attempt in range(retries + 1):
        _throttle()
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        delay = BACKOFF_BASE_S * 2**attempt
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read()
        except urllib.error.HTTPError as err:
            err.close()
            if err.code not in RETRY_STATUSES or attempt == retries:
                raise
            delay = max(delay, _retry_after(err))
        except (urllib.error.URLError, http.client.HTTPException, OSError):
            # OSError covers TimeoutError, ConnectionResetError and ssl.SSLError;
            # HTTPException covers IncompleteRead and RemoteDisconnected.
            if attempt == retries:
                raise
        time.sleep(delay)
    raise AssertionError("unreachable")


def parse_feature_collection(xml: bytes) -> ET.Element:
    """Parse a WFS response and check it is a complete FeatureCollection.

    Raises WfsResponseError for an OWS ExceptionReport (FMI's error format), any other
    document, or a collection whose numberReturned is below numberMatched.
    """
    try:
        root = ET.fromstring(xml)
    except ET.ParseError as err:
        raise WfsResponseError(f"response is not XML: {err}") from err
    if root.tag == f"{{{NS['ows']}}}ExceptionReport":
        texts = [t.strip() for t in root.itertext() if t.strip()]
        raise WfsResponseError("WFS exception: " + " | ".join(texts)[:500])
    if root.tag != f"{{{NS['wfs']}}}FeatureCollection":
        raise WfsResponseError(f"expected wfs:FeatureCollection, got {root.tag}")
    matched, returned = root.get("numberMatched"), root.get("numberReturned")
    if matched not in (None, "unknown") and returned is not None and matched != returned:
        raise WfsResponseError(f"truncated response: {returned} of {matched} features")
    if returned is not None and len(root.findall("wfs:member", NS)) != int(returned):
        raise WfsResponseError(f"numberReturned={returned} does not match the members")
    return root
