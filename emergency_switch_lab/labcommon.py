"""Shared helpers for the local emergency-switch lab (stdlib only)."""
from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Optional

SAFE_LOAD_THRESHOLD = 0.70  # probe: load <= this means the instance is back in the safe zone


def wall_now() -> float:
    return time.time()


def mono_now() -> float:
    return time.monotonic()


def iso(ts: Optional[float] = None) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(ts if ts is not None else time.time())) + (
        f".{int((ts if ts is not None else time.time()) % 1 * 1000):03d}"
    )


class JsonlWriter:
    """Thread-safe JSONL append writer (one line per record)."""

    def __init__(self, path: str):
        self.path = path
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._lock = threading.Lock()
        self._fh = open(path, "a", encoding="utf-8")

    def write(self, record: dict[str, Any]) -> None:
        line = json.dumps(record, ensure_ascii=False, sort_keys=False)
        with self._lock:
            self._fh.write(line + "\n")
            self._fh.flush()

    def close(self) -> None:
        with self._lock:
            try:
                self._fh.close()
            except Exception:
                pass


def read_jsonl(path: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if not os.path.exists(path):
        return out
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out


def http_request(
    method: str,
    url: str,
    body: Optional[dict[str, Any]] = None,
    timeout: float = 3.0,
    headers: Optional[dict[str, str]] = None,
) -> tuple[int, Optional[dict[str, Any]], str, Optional[str]]:
    """Perform an HTTP call.

    Returns (status, json_body_or_None, raw_text, transport_error_or_None).
    HTTP error statuses (4xx/5xx) are returned as normal responses; only
    connection/timeout failures produce status == 0 and an error string.
    """
    data = None
    hdrs = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            status = resp.status
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        status = exc.code
    except Exception as exc:  # connection refused, reset, timeout, ...
        return 0, None, "", f"{type(exc).__name__}: {exc}"
    try:
        obj = json.loads(raw) if raw else None
    except json.JSONDecodeError:
        obj = None
    return status, obj, raw, None


def wait_for_http(url: str, path: str = "/healthz", timeout: float = 12.0, interval: float = 0.1) -> bool:
    deadline = mono_now() + timeout
    while mono_now() < deadline:
        status, _, _, err = http_request("GET", url.rstrip("/") + path, timeout=1.0)
        if status == 200:
            return True
        time.sleep(interval)
    return False


def failure_probability(load: float) -> float:
    """Simulated upstream high-cost feature failure rate under load."""
    return min(0.55, max(0.0, (load - SAFE_LOAD_THRESHOLD) / 0.30) * 0.55)
