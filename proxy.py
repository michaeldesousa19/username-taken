#!/usr/bin/env python3
"""Black Watch â€“ proxy manager with rotation, cooldowns and scoring."""

from __future__ import annotations

import asyncio
import itertools
import random
import re
import time

import aiohttp

from config import ENDPOINT

_VALID_PROXY = re.compile(
    r"^https?://(?:[^@\s]+@)?[a-zA-Z0-9](?:[a-zA-Z0-9\-.]*[a-zA-Z0-9])?:\d{1,5}$"
)


class ProxyManager:
    """Rotating / static / free-proxy pool with cooldowns and dead tracking."""

    def __init__(
        self,
        proxies: list[str],
        remove_on_fail: bool = True,
        scored: bool = False,
    ) -> None:
        cleaned = [p.strip() if p else None for p in proxies]
        self._proxies: list[str | None] = cleaned if cleaned else [None]
        self._proxyless = all(p is None for p in self._proxies)
        self._cycle = itertools.cycle(self._proxies)
        self._dead: set[str] = set()
        self._cooldowns: dict[str, float] = {}
        self._available_at: dict[str, float] = {}
        self._min_interval = 0.8
        self.remove_on_fail = remove_on_fail
        self._lock = asyncio.Lock()

        self._scored = scored
        self._scores: dict[str, int] = {}
        self._rate_limited_until: dict[str, float] = {}
        if scored:
            for raw in self._proxies:
                if raw and raw.strip():
                    key = self._format(raw) or raw.strip()
                    self._scores[key] = 1

    @property
    def is_proxyless(self) -> bool:
        return self._proxyless

    @property
    def is_single(self) -> bool:
        return len(self._proxies) == 1 and not self._proxyless

    @property
    def alive_count(self) -> int:
        if self.is_single:
            return 1
        return max(0, len(self._proxies) - len(self._dead))

    @property
    def total_count(self) -> int:
        return len(self._proxies)

    @staticmethod
    def _format(raw: str | None) -> str | None:
        if raw is None:
            return None
        raw = raw.strip()

        # Formato comum fornecido por provedores: ip:porta:usuario:senha.
        # aiohttp espera as credenciais antes do host: usuario:senha@ip:porta.
        if "://" not in raw and "@" not in raw:
            parts = raw.split(":", 3)
            if len(parts) == 4 and parts[1].isdigit():
                host, port, username, password = parts
                if host and username and password:
                    raw = f"{username}:{password}@{host}:{port}"

        return f"http://{raw}" if not raw.startswith("http") else raw

    async def next(self) -> str | None:
        if self._proxyless:
            return None


        if self._scored:
            while True:
                async with self._lock:
                    live = {
                        k: v
                        for k, v in self._scores.items()
                        if k
                        and v > 0
                        and k not in self._dead
                        and (k not in self._cooldowns or time.time() >= self._cooldowns.get(k, 0))
                        and (
                            k not in self._rate_limited_until
                            or time.time() >= self._rate_limited_until.get(k, 0)
                        )
                    }
                    if not live:
                        return None
                    keys = list(live.keys())
                    weights = [live[k] for k in keys]
                    total_w = sum(weights)
                    pick = random.uniform(0, total_w) if total_w > 0 else 0
                    acc = 0
                    for i, k in enumerate(keys):
                        acc += weights[i]
                        if acc >= pick:
                            return k
                    return keys[-1]

        while True:
            async with self._lock:
                if len(self._dead) >= len(self._proxies):
                    return None

                for _ in range(len(self._proxies) * 2):
                    raw = next(self._cycle)
                    proxy = self._format(raw) if raw else None
                    key = proxy or ""
                    if key in self._dead:
                        continue
                    if key in self._cooldowns and time.time() < self._cooldowns[key]:
                        continue
                    if time.time() < self._available_at.get(key, 0):
                        continue
                    self._available_at[key] = time.time() + self._min_interval
                    return proxy

                now = time.time()
                earliest = min(
                    (
                        v
                        for v in (*self._cooldowns.values(), *self._available_at.values())
                        if v > now
                    ),
                    default=now + 1,
                )
                wait = max(earliest - now, 0.2)

            await asyncio.sleep(wait)

    def score_hit(self, proxy: str | None) -> None:
        if not self._scored or not proxy:
            return
        if proxy in self._scores:
            self._scores[proxy] = min(self._scores[proxy] + 5, 100)

    def set_rate_limit(self, proxy: str | None, seconds: float) -> None:
        if not self._scored or not proxy:
            return
        if proxy in self._scores:
            self._rate_limited_until[proxy] = time.time() + seconds

    def score_miss(self, proxy: str | None) -> None:
        if not self._scored or not proxy:
            return
        if proxy in self._scores:
            self._scores[proxy] -= 1
            if self._scores[proxy] <= 0:
                self._dead.add(proxy)
                del self._scores[proxy]

    async def mark_dead(self, proxy: str | None) -> None:
        if not self.remove_on_fail or proxy is None:
            return
        async with self._lock:
            self._dead.add(proxy)

    async def set_cooldown(self, proxy: str | None, seconds: float) -> None:
        if proxy is None:
            return
        async with self._lock:
            self._cooldowns[proxy] = time.time() + seconds

    async def validate(
        self,
        timeout: float = 15.0,
        concurrency: int = 200,
        sample: int | None = None,
    ) -> tuple[int, int]:
        async def _test_one(proxy_raw: str | None) -> bool:
            proxy = self._format(proxy_raw) if proxy_raw else None
            if proxy and not _VALID_PROXY.match(proxy):
                return False
            try:
                async with aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=timeout),
                    trust_env=False,
                ) as sess:
                    async with sess.post(
                        ENDPOINT,
                        json={"username": "a"},
                        proxy=proxy,
                        headers={"Content-Type": "application/json"},
                    ) as resp:
                        return resp.status in (200, 201, 204)
            except Exception:
                return False

        sem = asyncio.Semaphore(concurrency)

        async def _test_with_limit(p: str) -> bool:
            async with sem:
                return await _test_one(p)

        pool = self._proxies[:]
        if sample is not None:
            pool = random.sample(pool, min(sample, len(pool)))

        results = await asyncio.gather(*[_test_with_limit(p) for p in pool])
        return sum(results), len(pool)





