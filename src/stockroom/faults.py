"""Breaking the network on purpose, through Toxiproxy's control API.

The store reaches three things through Toxiproxy: `primary`, `replica` and `payments`.
A "toxic" changes what happens on one of those links, for example adding a delay.
"""

from __future__ import annotations

import httpx

LINKS = ("primary", "replica", "payments")


class Faults:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    def links(self) -> dict:
        return httpx.get(f"{self.base_url}/proxies", timeout=5).raise_for_status().json()

    def add_latency(self, link: str, ms: int, jitter_ms: int = 0, toxicity: float = 1.0) -> dict:
        """Delays every response on the link by `ms` milliseconds (on a share of connections)."""
        return self._add(
            link,
            {
                "name": f"{link}-latency",
                "type": "latency",
                "stream": "downstream",
                "toxicity": toxicity,
                "attributes": {"latency": ms, "jitter": jitter_ms},
            },
        )

    def cut(self, link: str) -> dict:
        """Disables the link: new and open connections fail."""
        return self._set_enabled(link, False)

    def restore(self, link: str) -> dict:
        return self._set_enabled(link, True)

    def reset(self) -> None:
        """Removes every toxic and turns every link back on."""
        httpx.post(f"{self.base_url}/reset", timeout=5).raise_for_status()

    def _add(self, link: str, toxic: dict) -> dict:
        _check(link)
        url = f"{self.base_url}/proxies/{link}/toxics"
        httpx.delete(f"{url}/{toxic['name']}", timeout=5)  # replace any earlier one
        return httpx.post(url, json=toxic, timeout=5).raise_for_status().json()

    def _set_enabled(self, link: str, enabled: bool) -> dict:
        _check(link)
        resp = httpx.post(f"{self.base_url}/proxies/{link}", json={"enabled": enabled}, timeout=5)
        return resp.raise_for_status().json()


def _check(link: str) -> None:
    if link not in LINKS:
        raise ValueError(f"unknown link {link!r}; choose from {', '.join(LINKS)}")
