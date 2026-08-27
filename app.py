#!/usr/bin/env python3
"""Black Watch – web UI server + live Discord username checker.

Study-oriented rewrite inspired by CloudChecker (async, tokenless API).
"""

from __future__ import annotations

import asyncio
import itertools
import json
import random
import string
import time
from pathlib import Path
from typing import Any

import aiohttp
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from config import (
    DATA_DIR,
    LOGS_DIR,
    MAX_CONCURRENCY,
    PROJECT_ROOT,
    RESULTS_DIR,
    TAKEN_CACHE_PATH,
    USERNAME_CHARS,
    VERSION,
    Stats,
    ensure_dir,
    ensure_file,
    is_valid_username,
    load_taken_cache,
)
from engine import (
    Checker,
    CircuitBreaker,
    WebhookSender,
    _pace_proxyless,
    _set_global_pause,
    _wait_global_pause,
    reset_rate_state,
    set_debug,
)
from proxy import ProxyManager

# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

app = FastAPI(title="Black Watch", version=VERSION)
ensure_dir(DATA_DIR, LOGS_DIR, RESULTS_DIR)
ensure_file(DATA_DIR / "proxies.txt")
ensure_file(DATA_DIR / "names_to_check.txt")
ensure_file(RESULTS_DIR / "hits.txt")
ensure_file(TAKEN_CACHE_PATH)

# ---------------------------------------------------------------------------
# Scan state
# ---------------------------------------------------------------------------

_scan_lock = asyncio.Lock()
_scan_task: asyncio.Task | None = None
_stop_event = asyncio.Event()
_event_queues: list[asyncio.Queue] = []
_status: dict[str, Any] = {
    "running": False,
    "done": 0,
    "total": 0,
    "works": 0,
    "taken": 0,
    "requests": 0,
    "ratelimited": 0,
    "rps": 0.0,
    "elapsed": 0.0,
    "proxy_alive": 0,
    "message": "idle",
}


class ScanRequest(BaseModel):
    length: int = Field(default=3, ge=2, le=32)
    charset: str = Field(default="abcdefghijklmnopqrstuvwxyz")
    max_names: int = Field(default=500, ge=1, le=50_000)
    concurrency: int = Field(default=50, ge=1, le=MAX_CONCURRENCY)
    timeout: int = Field(default=3, ge=1, le=60)
    proxies_text: str = Field(default="")
    remove_bad_proxies: bool = True
    auto_scrape_proxies: bool = False  # free proxies costumam ser ruins no Discord
    webhook_url: str = Field(default="")
    webhook_message: str = Field(default="**<name>** available | <t:time:R>")
    names: list[str] = Field(default_factory=list)
    generate: bool = True
    danger: bool = False  # testa TODAS as combinações do charset/length; para no 1º nome livre


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_PROXY_LINE_RE = __import__("re").compile(
    r"^(?:https?://)?(?:[^@\s]+@)?[a-zA-Z0-9](?:[a-zA-Z0-9\-.]*[a-zA-Z0-9])?:\d{1,5}$"
)

PROXY_SCRAPE_SOURCES = [
    ("TheSpeedX", "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt"),
    ("monosans", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt"),
    ("proxifly", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/http/data.txt"),
    ("openproxylist", "https://api.openproxylist.xyz/http.txt"),
    ("proxyscrape", "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=10000&country=all&ssl=all&anonymity=all"),
    ("mmpx12", "https://raw.githubusercontent.com/mmpx12/proxy-list/master/http.txt"),
    ("sunny9577", "https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/http_proxies.txt"),
]


def _parse_proxies(text: str) -> list[str]:
    out: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            out.append(line)
    return out


async def _scrape_free_proxies(limit: int = 800) -> list[str]:
    """Baixa proxies free de várias fontes (rápido, em paralelo)."""
    await _broadcast({"type": "info", "message": "Baixando proxies free..."})

    async def _fetch(name: str, url: str) -> list[str]:
        try:
            timeout = aiohttp.ClientTimeout(total=8, sock_connect=4)
            async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as sess:
                async with sess.get(url) as resp:
                    if resp.status != 200:
                        return []
                    text = await resp.text()
                    return [
                        p.strip()
                        for p in text.splitlines()
                        if _PROXY_LINE_RE.match(p.strip())
                    ]
        except Exception:
            return []

    batches = await asyncio.gather(
        *[_fetch(n, u) for n, u in PROXY_SCRAPE_SOURCES]
    )
    seen: set[str] = set()
    proxies: list[str] = []
    for batch in batches:
        for p in batch:
            key = p.split("@")[-1] if "@" in p else p
            if key not in seen:
                seen.add(key)
                proxies.append(p)
            if len(proxies) >= limit:
                break
        if len(proxies) >= limit:
            break

    await _broadcast(
        {
            "type": "info",
            "message": f"{len(proxies)} proxies free carregados",
        }
    )
    return proxies


def _build_usernames(req: ScanRequest, taken: set[str] | None = None) -> list[str]:
    taken = taken or set()

    if req.names:
        names = [n.strip().lower() for n in req.names if n.strip()]
        return [
            n for n in names if is_valid_username(n) and n not in taken
        ][: req.max_names]

    raw_charset = req.charset or string.ascii_lowercase
    charset = "".join(dict.fromkeys(c for c in raw_charset if c in USERNAME_CHARS))
    if not charset:
        charset = string.ascii_lowercase

    length = req.length
    total_possible = len(charset) ** length

    if length >= 5 or total_possible > req.max_names * 3:
        seen: set[str] = set()
        names: list[str] = []
        # válvula de segurança: se quase todo o espaço já está no cache de taken,
        # evita loop infinito tentando achar candidatos novos que não existem.
        max_attempts = max(req.max_names * 50, 5000)
        attempts = 0
        while len(names) < req.max_names and attempts < max_attempts:
            attempts += 1
            cand = "".join(random.choices(charset, k=length))
            if cand in seen or cand in taken:
                continue
            if is_valid_username(cand):
                seen.add(cand)
                names.append(cand)
        return names

    combos = ["".join(c) for c in itertools.product(charset, repeat=length)]
    valid = [c for c in combos if is_valid_username(c) and c not in taken]
    if len(valid) > req.max_names:
        return random.sample(valid, req.max_names)
    return valid


def _iter_all_combos_from_random(charset: str, length: int, taken: set[str]):
    """Gera TODAS as combinações do charset/length, sem materializar em lista,
    começando de um ponto aleatório e dando a volta — cobre o espaço inteiro."""
    base = len(charset)
    domain = base**length
    start = random.randrange(domain)
    for step in range(domain):
        idx = (start + step) % domain
        chars = []
        for _ in range(length):
            idx, r = divmod(idx, base)
            chars.append(charset[r])
        cand = "".join(reversed(chars))
        if cand in taken:
            continue
        if is_valid_username(cand):
            yield cand


async def _broadcast(event: dict) -> None:
    dead: list[asyncio.Queue] = []
    for q in _event_queues:
        try:
            q.put_nowait(event)
        except Exception:
            dead.append(q)
    for q in dead:
        if q in _event_queues:
            _event_queues.remove(q)


async def _rps_loop(stats: Stats, stop: asyncio.Event, start: float) -> None:
    while not stop.is_set():
        prev_req = stats.requests
        prev_done = stats.works + stats.taken
        await asyncio.sleep(1)
        await stats.set_rps(float(stats.requests - prev_req))
        await stats.set_checks_rps(float(stats.works + stats.taken - prev_done))
        _status["rps"] = stats.rps
        _status["elapsed"] = time.time() - start
        _status["requests"] = stats.requests
        _status["works"] = stats.works
        _status["taken"] = stats.taken
        _status["ratelimited"] = stats.ratelimited
        _status["done"] = stats.works + stats.taken
        await _broadcast(
            {
                "type": "stats",
                "done": _status["done"],
                "total": _status["total"],
                "works": stats.works,
                "taken": stats.taken,
                "requests": stats.requests,
                "ratelimited": stats.ratelimited,
                "rps": stats.rps,
                "elapsed": _status["elapsed"],
                "proxy_alive": _status["proxy_alive"],
            }
        )


async def _run_scan(req: ScanRequest) -> None:
    global _status

    taken_cache = load_taken_cache()
    danger_mode = bool(req.danger)

    combo_charset = ""
    combo_domain = 0
    usernames: list[str] = []

    if danger_mode:
        combo_charset = "".join(
            dict.fromkeys(c for c in (req.charset or string.ascii_lowercase) if c in USERNAME_CHARS)
        ) or string.ascii_lowercase
        combo_domain = len(combo_charset) ** req.length
        if combo_domain == 0:
            _status["running"] = False
            _status["message"] = "invalid charset"
            await _broadcast({"type": "error", "message": "Charset inválido para o DANGER mode."})
            await _broadcast({"type": "done"})
            return
    else:
        usernames = _build_usernames(req, taken_cache)
        if not usernames:
            _status["running"] = False
            _status["message"] = "no valid usernames"
            await _broadcast({"type": "error", "message": "Nenhum username válido para checar."})
            await _broadcast({"type": "done"})
            return

    total_display = combo_domain if danger_mode else len(usernames)

    proxies = _parse_proxies(req.proxies_text)
    if not proxies:
        proxy_file = DATA_DIR / "proxies.txt"
        if proxy_file.exists():
            proxies = [
                ln.strip()
                for ln in proxy_file.read_text(encoding="utf-8").splitlines()
                if ln.strip() and not ln.strip().startswith("#")
            ]

    scraped = False
    if not proxies and req.auto_scrape_proxies:
        proxies = await _scrape_free_proxies(limit=1000)
        scraped = bool(proxies)

    concurrency = min(req.concurrency, MAX_CONCURRENCY)
    # Proxyless: 1 worker + pace ~2 req/s = quase zero ERROR
    if not proxies:
        concurrency = 1
    elif scraped:
        concurrency = min(max(concurrency, 40), 200)
    else:
        # Um worker por proxy evita requisicoes simultaneas no mesmo IP.
        concurrency = min(concurrency, len(proxies))

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    hits_path = RESULTS_DIR / "hits.txt"
    hits_file = hits_path.open("a", encoding="utf-8")
    hits_lock = asyncio.Lock()
    hits_buf: list[str] = []

    taken_cache_file = TAKEN_CACHE_PATH.open("a", encoding="utf-8")
    taken_cache_lock = asyncio.Lock()
    taken_cache_buf: list[str] = []

    reset_rate_state()
    pm = ProxyManager(
        proxies,
        remove_on_fail=req.remove_bad_proxies,
        scored=scraped,
    )
    stats = Stats()
    start_time = time.time()
    _stop_event.clear()

    _status.update(
        {
            "running": True,
            "done": 0,
            "total": total_display,
            "works": 0,
            "taken": 0,
            "requests": 0,
            "ratelimited": 0,
            "rps": 0.0,
            "elapsed": 0.0,
            "proxy_alive": pm.alive_count,
            "message": "running",
        }
    )
    await _broadcast(
        {
            "type": "started",
            "total": total_display,
            "concurrency": concurrency,
            "proxies": len(proxies),
            "proxyless": not bool(proxies),
            "scraped": scraped,
            "danger": danger_mode,
        }
    )
    if danger_mode:
        await _broadcast(
            {
                "type": "info",
                "message": (
                    f"DANGER: testando TODAS as {combo_domain:,} combinações "
                    f"({combo_charset!r} × {req.length}) até achar um nome livre."
                ),
            }
        )

    connector = aiohttp.TCPConnector(
        limit=max(concurrency * 4, 100),
        limit_per_host=0,
        force_close=False,
        enable_cleanup_closed=True,
        ttl_dns_cache=600,
        keepalive_timeout=30,
    )
    session = aiohttp.ClientSession(
        connector=connector,
        trust_env=False,
        timeout=aiohttp.ClientTimeout(total=None, sock_connect=3, sock_read=8),
        headers={
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        },
    )

    paused = False
    cb: CircuitBreaker | None = None
    if pm.is_single and not pm.is_proxyless:

        async def _on_open():
            nonlocal paused
            paused = True
            await stats.inc_circuit_open()
            await asyncio.sleep(1.0)
            paused = False

        cb = CircuitBreaker(threshold=12, window=2.0, cooldown=1.0, on_open=_on_open)

    http_timeout = max(3, min(req.timeout, 8))
    checker = Checker(
        pm,
        timeout=http_timeout,
        scraped=scraped,
        circuit_breaker=cb,
        stats=stats,
        stop_event=_stop_event,
        event_callback=_broadcast,
    )

    webhook: WebhookSender | None = None
    webhook_task: asyncio.Task | None = None
    if req.webhook_url.strip():
        webhook = WebhookSender(
            req.webhook_url.strip(),
            req.webhook_message or "**<name>** available | <t:time:R>",
            session,
            start_time,
        )
        webhook_task = asyncio.create_task(webhook.run())

    # Fila com re-tentativa: ERROR/EXHAUSTED voltam pra fila (até N vezes)
    work_q: asyncio.Queue[tuple[str, int]] = asyncio.Queue()
    max_requeues = 8 if not proxies else 3
    pending_left = 0
    pending_lock = asyncio.Lock()
    producer_done = asyncio.Event()
    producer_task: asyncio.Task | None = None

    if danger_mode:
        combo_iter = _iter_all_combos_from_random(combo_charset, req.length, taken_cache)

        async def _combo_producer() -> None:
            nonlocal pending_left
            try:
                for cand in combo_iter:
                    if _stop_event.is_set():
                        break
                    # backpressure: não deixa a fila crescer sem limite
                    while work_q.qsize() > max(2000, concurrency * 20) and not _stop_event.is_set():
                        await asyncio.sleep(0.05)
                    if _stop_event.is_set():
                        break
                    work_q.put_nowait((cand, 0))
                    async with pending_lock:
                        pending_left += 1
            finally:
                producer_done.set()

        producer_task = asyncio.create_task(_combo_producer())
    else:
        for n in usernames:
            work_q.put_nowait((n, 0))
        pending_left = len(usernames)
        producer_done.set()

    async def _flush_hits() -> None:
        if not hits_buf:
            return
        async with hits_lock:
            if hits_buf:
                hits_file.write("".join(f"{n}\n" for n in hits_buf))
                hits_file.flush()
                hits_buf.clear()

    async def _flush_taken_cache() -> None:
        if not taken_cache_buf:
            return
        async with taken_cache_lock:
            if taken_cache_buf:
                taken_cache_file.write("".join(f"{n}\n" for n in taken_cache_buf))
                taken_cache_file.flush()
                taken_cache_buf.clear()

    async def _finish_one() -> None:
        nonlocal pending_left
        async with pending_lock:
            pending_left -= 1

    async def _direct_check(name: str) -> bool | None:
        """Fallback sem proxy. True=livre, False=taken, None=inconclusivo."""
        try:
            timeout = aiohttp.ClientTimeout(total=6, sock_connect=3)
            await _wait_global_pause()
            await _pace_proxyless()
            async with session.post(
                "https://discord.com/api/v9/unique-username/username-attempt-unauthed",
                json={"username": name},
                timeout=timeout,
            ) as resp:
                await stats.inc_requests()
                if resp.status in (200, 201, 204):
                    data = await resp.json()
                    return not data.get("taken", True)
                if resp.status == 400:
                    return False
                if resp.status == 429:
                    await stats.inc_ratelimited()
                    try:
                        data = await resp.json()
                        cd = float(data.get("retry_after", 2))
                    except Exception:
                        cd = 2.0
                    _set_global_pause(min(cd + 0.2, 20.0))
                return None
        except Exception:
            return None

    async def _worker() -> None:
        while not _stop_event.is_set():
            try:
                name, tries = await asyncio.wait_for(work_q.get(), timeout=0.5)
            except asyncio.TimeoutError:
                async with pending_lock:
                    if pending_left <= 0 and producer_done.is_set():
                        return
                continue

            try:
                result, _data, _code = await checker.check(session, name)


                if result == "RATE_LIMITED":
                    wait_s = 0.0
                    if isinstance(_data, dict):
                        wait_s = float(_data.get("retry_after") or 0)
                    mins = max(1, int(wait_s // 60))
                    await _broadcast(
                        {
                            "type": "info",
                            "message": (
                                f"Discord bloqueou este IP por ~{mins} min "
                                f"(retry_after={wait_s:.0f}s). "
                                "Pare o scan e use proxies, ou aguarde o unlock."
                            ),
                        }
                    )
                    await _broadcast(
                        {
                            "type": "result",
                            "name": name,
                            "available": None,
                            "tag": f"RATE_LIMIT ~{mins}m",
                        }
                    )
                    # Esvazia a fila: continuar sem proxy só gera lixo
                    while not work_q.empty():
                        try:
                            work_q.get_nowait()
                            await _finish_one()
                        except Exception:
                            break
                    await _finish_one()
                    _stop_event.set()
                    return

                if result is True:
                    await stats.inc_works()
                    hits_buf.append(name)
                    if len(hits_buf) >= 10:
                        await _flush_hits()
                    if webhook:
                        webhook.enqueue(name)
                    await _broadcast(
                        {"type": "result", "name": name, "available": True, "tag": "UNTAKEN"}
                    )
                    await _finish_one()

                    if danger_mode:
                        await _broadcast(
                            {
                                "type": "info",
                                "message": f"DANGER: nome livre encontrado — '{name}'. Parando o scan.",
                            }
                        )
                        _stop_event.set()
                        while not work_q.empty():
                            try:
                                work_q.get_nowait()
                                await _finish_one()
                            except Exception:
                                break
                        return
                elif result is False:
                    await stats.inc_taken()
                    if name not in taken_cache:
                        taken_cache.add(name)
                        taken_cache_buf.append(name)
                        if len(taken_cache_buf) >= 20:
                            await _flush_taken_cache()
                    await _broadcast(
                        {"type": "result", "name": name, "available": False, "tag": "TAKEN"}
                    )
                    await _finish_one()
                else:
                    reason = (
                        _data.get("reason", result)
                        if isinstance(_data, dict)
                        else str(result)
                    )
                    if tries < max_requeues and not _stop_event.is_set():
                        await asyncio.sleep(0.4 + tries * 0.3)
                        work_q.put_nowait((name, tries + 1))
                        await _broadcast(
                            {
                                "type": "retry",
                                "name": name,
                                "tries": tries + 1,
                                "tag": f"ERROR {reason} · RETRY {tries + 1}",
                            }
                        )
                    else:
                        await _broadcast(
                            {
                                "type": "result",
                                "name": name,
                                "available": None,
                                "tag": f"SKIP {reason}",
                            }
                        )
                        await _finish_one()

                _status["done"] = stats.works + stats.taken
                _status["works"] = stats.works
                _status["taken"] = stats.taken
                _status["requests"] = stats.requests
                _status["proxy_alive"] = pm.alive_count

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                reason = type(exc).__name__
                if tries < max_requeues:
                    work_q.put_nowait((name, tries + 1))
                    await _broadcast(
                        {
                            "type": "retry",
                            "name": name,
                            "tries": tries + 1,
                            "tag": f"ERROR {reason} · RETRY {tries + 1}",
                        }
                    )
                else:
                    await _broadcast(
                        {
                            "type": "result",
                            "name": name,
                            "available": None,
                            "tag": f"SKIP {reason}",
                        }
                    )
                    await _finish_one()

    if not proxies:
        await _broadcast(
            {
                "type": "info",
                "message": "Modo estável: 1 worker · ~2 req/s · espera 429 (sem spam de ERROR)",
            }
        )

    stop_rps = asyncio.Event()
    rps_task = asyncio.create_task(_rps_loop(stats, stop_rps, start_time))
    workers = [asyncio.create_task(_worker()) for _ in range(concurrency)]

    try:
        await asyncio.gather(*workers)
    except asyncio.CancelledError:
        for w in workers:
            w.cancel()
    finally:
        _stop_event.set()
        stop_rps.set()
        rps_task.cancel()
        if webhook_task:
            webhook_task.cancel()
        if producer_task:
            producer_task.cancel()
            try:
                await producer_task
            except (asyncio.CancelledError, Exception):
                pass
        try:
            await _flush_hits()
        except Exception:
            pass
        hits_file.close()
        try:
            await _flush_taken_cache()
        except Exception:
            pass
        taken_cache_file.close()
        await session.close()

        elapsed = time.time() - start_time
        snap = await stats.snapshot()
        _status.update(
            {
                "running": False,
                "done": snap["works"] + snap["taken"],
                "works": snap["works"],
                "taken": snap["taken"],
                "requests": snap["requests"],
                "ratelimited": snap["ratelimited"],
                "rps": 0.0,
                "elapsed": elapsed,
                "message": "done",
            }
        )
        await _broadcast(
            {
                "type": "done",
                "works": snap["works"],
                "taken": snap["taken"],
                "requests": snap["requests"],
                "ratelimited": snap["ratelimited"],
                "elapsed": elapsed,
                "peak_rps": snap["peak_rps"],
                "hits_file": str(hits_path),
            }
        )


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/")
async def index():
    html = PROJECT_ROOT / "black-watch.html"
    if not html.exists():
        raise HTTPException(404, "black-watch.html not found")
    return FileResponse(html)


@app.get("/api/health")
async def health():
    return {"ok": True, "version": VERSION, "name": "Black Watch"}


@app.get("/api/status")
async def status():
    return dict(_status)


@app.post("/api/scan/start")
async def scan_start(req: ScanRequest):
    global _scan_task

    async with _scan_lock:
        if _status["running"]:
            raise HTTPException(409, "Scan já em andamento. Pare antes de iniciar outro.")

        _stop_event.clear()
        _scan_task = asyncio.create_task(_run_scan(req))

    return {"ok": True, "message": "Scan iniciado"}


@app.post("/api/scan/stop")
async def scan_stop():
    global _scan_task
    _stop_event.set()
    if _scan_task and not _scan_task.done():
        _scan_task.cancel()
        try:
            await _scan_task
        except (asyncio.CancelledError, Exception):
            pass
    _status["running"] = False
    _status["message"] = "stopped"
    await _broadcast({"type": "stopped"})
    return {"ok": True}


@app.get("/api/scan/events")
async def scan_events():
    queue: asyncio.Queue = asyncio.Queue(maxsize=500)
    _event_queues.append(queue)

    async def event_stream():
        try:
            # snapshot atual
            yield f"data: {json.dumps({'type': 'hello', 'status': _status})}\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {json.dumps(event)}\n\n"
                    if event.get("type") in ("done", "stopped"):
                        break
                except asyncio.TimeoutError:
                    yield f"data: {json.dumps({'type': 'ping'})}\n\n"
        finally:
            if queue in _event_queues:
                _event_queues.remove(queue)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/hits")
async def get_hits():
    path = RESULTS_DIR / "hits.txt"
    if not path.exists():
        return {"hits": []}
    hits = [ln.strip() for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    return {"hits": hits[-200:], "total": len(hits)}


# logo static
logo_dir = PROJECT_ROOT / "logo"
if logo_dir.exists():
    app.mount("/logo", StaticFiles(directory=str(logo_dir)), name="logo")


def _port_in_use(host: str, port: int) -> bool:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((host, port))
            return False
        except OSError:
            return True


def _pick_port(host: str = "127.0.0.1", preferred: int = 8765, tries: int = 20) -> int:
    for port in range(preferred, preferred + tries):
        if not _port_in_use(host, port):
            return port
    raise SystemExit(
        f"Nenhuma porta livre entre {preferred} e {preferred + tries - 1}.\n"
        "No PowerShell, mate o processo antigo:\n"
        "  Get-NetTCPConnection -LocalPort 8765 | "
        "Select-Object -ExpandProperty OwningProcess -Unique | "
        "ForEach-Object { Stop-Process -Id $_ -Force }"
    )


def main() -> None:
    set_debug(False)
    host = "127.0.0.1"
    port = _pick_port(host, 8765)
    print(f"Black Watch v{VERSION}")
    print(f"Abra: http://{host}:{port}")
    if port != 8765:
        print(f"(porta 8765 ocupada — usando {port})")
    print("Endpoint Discord (tokenless): unique-username/username-attempt-unauthed")
    print("Ctrl+C para parar.")
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()







