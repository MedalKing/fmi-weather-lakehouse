import http.client
import io
import urllib.error

import pytest

from fmi_lakehouse.ingest import wfs


class FakeClock:
    def __init__(self):
        self.now = 1000.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class FakeResponse:
    def __init__(self, body=b"<ok/>", error=None):
        self.body, self.error = body, error

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self):
        if self.error:
            raise self.error
        return self.body


def http_error(code, headers=None):
    return urllib.error.HTTPError("u", code, "err", headers or {}, io.BytesIO(b""))


@pytest.fixture
def clock(monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr(wfs.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(wfs.time, "sleep", clock.sleep)
    monkeypatch.setattr(wfs, "_last_request", None)
    return clock


@pytest.fixture
def urlopen(monkeypatch):
    """Queue of outcomes: an exception to raise from urlopen, or a FakeResponse."""
    outcomes, requests = [], []

    def fake(request, timeout):
        requests.append(request)
        outcome = outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(wfs.urllib.request, "urlopen", fake)
    fake.outcomes, fake.requests = outcomes, requests
    return fake


def test_first_request_does_not_wait_and_sends_user_agent(clock, urlopen):
    urlopen.outcomes.append(FakeResponse(b"body"))
    assert wfs.fetch("https://x.test") == b"body"
    assert clock.sleeps == []
    assert urlopen.requests[0].get_header("User-agent") == wfs.USER_AGENT


def test_requests_are_throttled(clock, urlopen):
    urlopen.outcomes += [FakeResponse(), FakeResponse()]
    wfs.fetch("https://x.test")
    clock.now += 0.5
    wfs.fetch("https://x.test")
    assert clock.sleeps == [pytest.approx(wfs.MIN_INTERVAL_S - 0.5)]


@pytest.mark.parametrize(
    "error",
    [
        http_error(503),
        urllib.error.URLError("dns"),
        TimeoutError(),
        ConnectionResetError(),
        http.client.RemoteDisconnected(),
    ],
)
def test_transient_errors_are_retried_with_backoff(clock, urlopen, error):
    urlopen.outcomes += [error, error, FakeResponse(b"done")]
    assert wfs.fetch("https://x.test") == b"done"
    assert clock.sleeps == [15.0, 30.0]


def test_a_dropped_body_is_retried(clock, urlopen):
    urlopen.outcomes += [
        FakeResponse(error=http.client.IncompleteRead(b"part", 100)),
        FakeResponse(b"done"),
    ]
    assert wfs.fetch("https://x.test") == b"done"


def test_retry_after_is_honoured(clock, urlopen):
    urlopen.outcomes += [http_error(429, {"Retry-After": "180"}), FakeResponse()]
    wfs.fetch("https://x.test")
    assert clock.sleeps == [180.0]


@pytest.mark.parametrize("code", [400, 404])
def test_client_errors_fail_at_once(clock, urlopen, code):
    urlopen.outcomes.append(http_error(code))
    with pytest.raises(urllib.error.HTTPError):
        wfs.fetch("https://x.test")
    assert clock.sleeps == []


def test_gives_up_after_the_last_retry(clock, urlopen):
    urlopen.outcomes += [http_error(503)] * (wfs.RETRIES + 1)
    with pytest.raises(urllib.error.HTTPError):
        wfs.fetch("https://x.test")
    assert clock.sleeps == [15.0, 30.0, 60.0, 120.0, 240.0]
    assert sum(clock.sleeps) > 300  # outlasts FMI's 5-minute window
