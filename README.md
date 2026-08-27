# Username Taken (Black Watch)

Web app that checks whether **Discord usernames** are already taken, using Discord’s public unauthenticated unique-username endpoint. It does not log in as a user and does not require a Discord account token for the checker itself.

The UI (Black Watch) runs locally in your browser. You can paste a list of names, generate random candidates, optionally rotate HTTP proxies, and stream results live.

> Respect [Discord’s Terms of Service](https://discord.com/terms) and rate limits. This is a personal research tool — do not run large-scale or abusive scans.

## Features

- FastAPI + live web UI (`black-watch.html`)
- Async checks with concurrency controls
- Taken / available classification
- Optional HTTP proxies (static list or scraped public lists)
- Rate-limit handling, global pause, and a circuit breaker
- Optional Discord webhook when an available name is found
- Local cache of names already confirmed as taken (not committed)

## Requirements

- Python 3.10+

```bash
python -m pip install -r requirements.txt
```

## Usage

```bash
python app.py
```

Open the URL printed in the terminal (default `http://127.0.0.1:8765`). If 8765 is busy, the next free port is used.

From the panel you can:

1. Set username length and character set
2. Generate names or paste your own list
3. Tune concurrency and timeouts
4. Paste proxies (optional) in `ip:port`, `user:pass@ip:port`, or `ip:port:user:pass` form
5. Start / stop a scan and watch taken vs available in real time

Available names are appended to `results/hits.txt` on your machine (that file is gitignored).

### Data files

| Path | Purpose |
|------|---------|
| `data/names_to_check.txt` | Optional name list (one per line) |
| `data/proxies.txt` | Optional proxy list |
| `data/taken_cache.txt` | Local cache of taken names (generated) |
| `results/hits.txt` | Available names found (generated) |

### Optional Discord helper

`send_oi.py` is a tiny extra script that sends a test message with a **bot token**. Copy `.env.example` to `.env` and set `BLACKHAT_DISCORD_TOKEN`. The checker itself does not need this.

```bash
python send_oi.py
```

## Project layout

```
.
├── app.py              # FastAPI server + scan orchestration
├── engine.py           # async checker, rate limits, webhooks
├── proxy.py            # proxy rotation / scoring
├── config.py           # paths, Discord endpoint, username rules
├── black-watch.html    # UI
├── send_oi.py          # optional Discord bot ping
├── requirements.txt
├── data/
├── results/
└── logo/
```

## API (local)

While `app.py` is running, the UI talks to the same process (scan start/stop and a live event stream). Bind address is `127.0.0.1` only.

## Legal

- Discord usernames are subject to Discord’s rules; grabbing or squatting names at scale may violate those terms.
- Proxies and high concurrency increase the chance of being blocked.
- You are responsible for how you use this software.

## License

Personal / educational project. Add a license file if you want to specify terms for reuse.
