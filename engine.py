#!/usr/bin/env python3
"""Black Watch – checker engine, circuit breaker and webhook sender."""

from __future__ import annotations

import asyncio
import sys
import time

import aiohttp

from config import ENDPOINT, Stats
from proxy import ProxyManager

_debug: bool = False

# Pausa global (proxyless) após 429 — todos os workers respeitam
_global_pause_until: float = 0.0
# Espaçamento mínimo entre requests no IP local (evita tempestade de 429)
_pace_lock: asyncio.Lock | None = None
_pace_next: float = 0.0
_PROXYLESS_MIN_INTERVAL = 0.45  # ~2.2 req/s sustentado sem proxy


def set_debug(enabled: bool) -> None:
    global _debug
    _debug = enabled


def dbg(*args, **kwargs) -> None:
    if _debug:
        print(*args, file=sys.stderr, flush=True, **kwargs)


def reset_rate_state() -> None:
    """Chamar no início de cada scan."""
    global _global_pause_until, _pace_next, _pace_lock
    _global_pause_until = 0.0
    _pace_next = 0.0
    _pace_lock = asyncio.Lock()


async def _wait_global_pause() -> None:
    now = time.time()
    if now >= _global_pause_until:
        return
    await asyncio.sleep(_global_pause_until - now)


def _set_global_pause(seconds: float) -> None:
    global _global_pause_until
    until = time.time() + max(0.1, seconds)
    if until > _global_pause_until:
        _global_pause_until = until


async def _pace_proxyless() -> None:
    """Garante intervalo mínimo entre requests no IP local."""
    global _pace_next, _pace_lock
    if _pace_lock is None:
        _pace_lock = asyncio.Lock()
    async with _pace_lock:
        now = time.time()
        if now < _pace_next:
            await asyncio.sleep(_pace_next - now)
        _pace_next = time.time() + _PROXYLESS_MIN_INTERVAL


class CircuitBreaker:
    """Pauses workers when a rotating gateway is failing hard."""

    def __init__(
        self,
        threshold: int = 8,
        window: float = 2.0,
        cooldown: float = 2.0,
        on_open=None,
    ) -> None:
        self.threshold = threshold
        self.window = window
        self.cooldown = cooldown
        self._failures: list[float] = []
        self._lock = asyncio.Lock()
        self._open_until: float = 0.0
        self._on_open = on_open

    async def record_failure(self) -> None:
        async with self._lock:
            now = time.time()
            self._failures.append(now)
            self._failures = [t for t in self._failures if now - t < self.window]
            if len(self._failures) >= self.threshold:
                self._open_until = now + self.cooldown
                if self._on_open:
                    asyncio.ensure_future(self._on_open())

    async def wait_if_open(self) -> None:
        now = time.time()
        if now < self._open_until:
            await asyncio.sleep(self._open_until - now)


class Checker:
    """Async Discord username availability checker (tokenless API).

    Importante:
    - 429 NÃO conta como falha fatal — espera e tenta de novo.
    - Só devolve ERROR após esgotar orçamento de tempo / falhas duras.
    - Proxyless usa pace + pause global para maximizar TAKEN/UNTAKEN reais.
    """

    MAX_HARD_FAILS = 30
    MAX_HARD_FAILS_ROTATING = 100
    MAX_HARD_FAILS_SCRAPED = 35
    STATIC_TOTAL_TIMEOUT = 180.0
    SCRAPED_TOTAL_TIMEOUT = 20.0
    PROXYLESS_TOTAL_TIMEOUT = 120.0  # por username, se precisar esperar 429

    def __init__(
        self,
        proxy_manager: ProxyManager,
        timeout: int = 10,
        scraped: bool = False,
        circuit_breaker: CircuitBreaker | None = None,
        stats: Stats | None = None,
        stop_event: asyncio.Event | None = None,
        event_callback=None,
    ) -> None:
        self.pm = proxy_manager
        self.timeout = timeout
        self._rotating = proxy_manager.is_single
        self._scraped = scraped
        self._cb = circuit_breaker
        self._stats = stats
        self._stop = stop_event
        self._event_callback = event_callback

        if scraped:
            self._max_hard = self.MAX_HARD_FAILS_SCRAPED
        elif self._rotating:
            self._max_hard = self.MAX_HARD_FAILS_ROTATING
        else:
            self._max_hard = self.MAX_HARD_FAILS

    async def _emit(self, event: dict) -> None:
        if self._event_callback:
            await self._event_callback(event)

    def _budget(self) -> float:
        if self._scraped:
            return self.SCRAPED_TOTAL_TIMEOUT
        if self.pm.is_proxyless:
            return self.PROXYLESS_TOTAL_TIMEOUT
        return self.STATIC_TOTAL_TIMEOUT

    async def check(
        self,
        session: aiohttp.ClientSession,
        username: str,
    ) -> tuple[bool | str, dict | None, int | None]:
        """
        Returns:
            (True, data, code)  – available
            (False, data, code) – taken / invalid
            ("EXHAUSTED", None, None) – no live proxies
            ("ERROR", None, None) – hard failures only
        """
        hard_fails = 0
        started = time.time()
        budget = self._budget()

        while True:
            if self._stop and self._stop.is_set():
                return ("ERROR", {"reason": "tempo limite ou falhas esgotadas"}, None)

            if time.time() - started > budget:
                return ("ERROR", {"reason": "tempo limite ou falhas esgotadas"}, None)

            if self.pm.is_proxyless:
                await _wait_global_pause()
                await _pace_proxyless()

            proxy = await self.pm.next()
            if proxy is None and not self.pm.is_proxyless:
                return ("EXHAUSTED", {"reason": "nenhum proxy disponivel"}, None)

            if self._stats:
                await self._stats.inc_requests()

            try:
                if self._scraped:
                    _timeout = aiohttp.ClientTimeout(total=2.5, sock_connect=1.5)
                elif self._rotating:
                    _timeout = aiohttp.ClientTimeout(
                        total=min(self.timeout, 5), sock_connect=2
                    )
                else:
                    _timeout = aiohttp.ClientTimeout(
                        total=max(self.timeout, 4), sock_connect=3
                    )

                async with session.post(
                    ENDPOINT,
                    json={"username": username},
                    proxy=proxy,
                    headers={
                        "Content-Type": "application/json",
                        "User-Agent": (
                            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                            "AppleWebKit/537.36 (KHTML, like Gecko) "
                            "Chrome/122.0.0.0 Safari/537.36"
                        ),
                        "Accept": "application/json",
                    },
                    timeout=_timeout,
                ) as resp:
                    dbg(f"  {username} → HTTP {resp.status}")

                    # ── 429 Rate Limited: NÃO é ERROR ──
                    if resp.status == 429:
                        cooldown = 1.5
                        try:
                            data = await resp.json()
                            cooldown = float(data.get("retry_after", cooldown))
                        except Exception:
                            pass
                        try:
                            hdr = resp.headers.get("Retry-After")
                            if hdr is not None:
                                cooldown = max(cooldown, float(hdr))
                        except Exception:
                            pass

                        if self._stats:
                            await self._stats.inc_ratelimited()

                        await self._emit(
                            {
                                "type": "diagnostic",
                                "name": username,
                                "tag": f"RATE_LIMIT {cooldown:.1f}s",
                            }
                        )

                        # Bloqueio longo no IP local (minutos) → para o scan com aviso
                        # Continuar a cada 30s só piora e gera ERROR em massa.
                        if self.pm.is_proxyless and cooldown >= 60:
                            _set_global_pause(min(cooldown, 900))
                            return (
                                "RATE_LIMITED",
                                {"retry_after": cooldown},
                                429,
                            )

                        if self.pm.is_proxyless:
                            cooldown = max(0.5, min(cooldown + 0.2, 45.0))
                        else:
                            cooldown = max(0.5, min(cooldown + 0.2, 120.0))

                        if self._scraped and proxy:
                            self.pm.set_rate_limit(proxy, cooldown)
                            continue


                        if proxy:
                            await self.pm.set_cooldown(proxy, cooldown)
                        else:
                            _set_global_pause(cooldown)
                            await _wait_global_pause()
                        continue  # tenta o MESMO username de novo

                    # ── Resposta definitiva ──
                    if resp.status in (200, 201, 204):
                        try:
                            data = await resp.json()
                        except Exception:
                            data = {}
                        taken = data.get("taken", True)
                        if self._scraped and proxy:
                            self.pm.score_hit(proxy)
                        return (not taken, data, resp.status)

                    if resp.status == 400:
                        try:
                            data = await resp.json()
                        except Exception:
                            data = {}
                        return (False, data, resp.status)

                    # status desconhecido
                    hard_fails += 1
                    if hard_fails > self._max_hard:
                        return ("ERROR", {"reason": "tempo limite ou falhas esgotadas"}, None)
                    await asyncio.sleep(0.2)
                    continue

            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                dbg(f"  {username} → {type(exc).__name__}")
                hard_fails += 1

                if self._scraped:
                    if proxy:
                        self.pm.score_miss(proxy)
                    if hard_fails > self._max_hard:
                        return ("ERROR", {"reason": "tempo limite ou falhas esgotadas"}, None)
                    continue

                if self._rotating:
                    if self._cb:
                        await self._cb.record_failure()
                        await self._cb.wait_if_open()
                    if hard_fails > self._max_hard:
                        return ("ERROR", {"reason": "tempo limite ou falhas esgotadas"}, None)
                    await asyncio.sleep(min(hard_fails * 0.1, 1.0))
                    continue

                if proxy:
                    await self.pm.set_cooldown(proxy, 1.5)
                if hard_fails > self._max_hard:
                    return ("ERROR", {"reason": "tempo limite ou falhas esgotadas"}, None)
                await asyncio.sleep(min(hard_fails * 0.08, 1.0))
                continue

            except Exception as exc:
                dbg(f"  {username} → {type(exc).__name__}: {exc!s:.100}")
                hard_fails += 1
                if hard_fails > self._max_hard:
                    return ("ERROR", {"reason": "tempo limite ou falhas esgotadas"}, None)
                await asyncio.sleep(0.15)
                continue


class WebhookSender:
    """Batch Discord webhook notifications for available names."""

    DISCORD_MAX_CHARS = 1950
    BATCH_SIZE = 15
    FLUSH_INTERVAL = 3.0

    def __init__(
        self,
        webhook_url: str,
        message_template: str,
        session: aiohttp.ClientSession,
        start_time: float = 0.0,
    ) -> None:
        self.url = webhook_url
        self.template = message_template
        self.session = session
        self.start_time = start_time
        self._sent: set[str] = set()
        self._queue: asyncio.Queue[str] = asyncio.Queue()
        self._buffer: list[str] = []
        self._buffer_lock = asyncio.Lock()

    def enqueue(self, username: str) -> None:
        if username not in self._sent:
            self._sent.add(username)
            self._queue.put_nowait(username)

    async def run(self) -> None:
        last_flush = time.time()
        while True:
            try:
                username = await asyncio.wait_for(self._queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                async with self._buffer_lock:
                    if self._buffer and time.time() - last_flush >= self.FLUSH_INTERVAL:
                        await self._flush_locked()
                        last_flush = time.time()
                continue

            async with self._buffer_lock:
                self._buffer.append(username)
                hit_lines = [self.template.replace("<name>", n) for n in self._buffer]
                preview = "\n".join(hit_lines)
                should_flush = (
                    len(self._buffer) >= self.BATCH_SIZE
                    or len(preview) >= self.DISCORD_MAX_CHARS
                    or (self._buffer and time.time() - last_flush >= self.FLUSH_INTERVAL)
                )
                if should_flush:
                    await self._flush_locked()
                    last_flush = time.time()

    async def _flush_locked(self) -> None:
        if not self._buffer:
            return

        names = list(self._buffer)
        self._buffer.clear()
        now = time.time()
        elapsed = int(now - self.start_time)
        ts_discord = f"<t:{int(now)}:R>"

        def _fill(n: str) -> str:
            return (
                self.template.replace("<name>", n)
                .replace("<t:time:R>", ts_discord)
                .replace("<time>", ts_discord)
                .replace("<elapsed>", str(elapsed))
            )

        msg = "\n".join(_fill(n) for n in names)
        if len(msg) > self.DISCORD_MAX_CHARS:
            safe = msg[: self.DISCORD_MAX_CHARS - 3]
            last_nl = safe.rfind("\n")
            msg = (safe[:last_nl] if last_nl > 0 else safe) + "\n..."

        payload = {
            "content": msg,
            "username": "Black Watch",
        }

        for _ in range(3):
            try:
                async with self.session.post(self.url, json=payload) as resp:
                    if resp.status == 429:
                        try:
                            data = await resp.json()
                            wait = data.get("retry_after", 5)
                        except Exception:
                            wait = 5
                        await asyncio.sleep(wait)
                        continue
                    return
            except Exception:
                await asyncio.sleep(1)








