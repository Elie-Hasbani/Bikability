"""HTTP calls to the open-data APIs, with retries."""

from __future__ import annotations

import time
from typing import Any

import requests

USER_AGENT = "bikeability-lyon-student-project/1.0"
TIMEOUT_S = 60


def request_json(method: str, url: str, retries: int = 4, **kwargs) -> Any:
    kwargs.setdefault("timeout", TIMEOUT_S)
    kwargs.setdefault("headers", {"User-Agent": USER_AGENT})
    error: Exception | None = None
    for attempt in range(retries):
        try:
            response = requests.request(method, url, **kwargs)
            if response.status_code == 429 or response.status_code >= 500:
                raise requests.HTTPError(f"{response.status_code} from {url}", response=response)
            response.raise_for_status()
            return response.json()
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            status = getattr(e.response, "status_code", None) if isinstance(e, requests.HTTPError) else None
            if status is not None and status < 500 and status != 429:
                raise
            error = e
            time.sleep(2 * 2 ** attempt)
    raise RuntimeError(f"{url} failed after {retries} attempts: {error}")


def get_json(url: str, **kwargs) -> Any:
    return request_json("GET", url, **kwargs)
