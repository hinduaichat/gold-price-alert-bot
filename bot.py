#!/usr/bin/env python3
"""XauAltBot — Telegram gold & silver price alerts.

Standard library only (the workflow pip-installs matplotlib for the
/add chart). Alert state lives in state/state.json and is pushed
back to this repository after every change, so the next workflow run
resumes where this one ended. The process runs for RUN_MINUTES and exits;
the workflow starts the next run.
"""

import json
import math
import os
import signal
import subprocess
import sys
import tempfile
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib import request as urlrequest
from urllib.error import HTTPError

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_API = "https://api.telegram.org/bot" + TELEGRAM_TOKEN
GOLD_API = "https://api.gold-api.com/price/{symbol}"

RUN_MINUTES = float(os.environ.get("RUN_MINUTES", "50"))
BRANCH = os.environ.get("BOT_BRANCH", "main")

POLL_TIMEOUT = 20          # s, Telegram long poll
PRICE_INTERVAL = 20        # s between price fetches per metal
COMMIT_COOLDOWN = 30       # s between offset-only state commits
HEARTBEAT_INTERVAL = 120   # s between idle heartbeats

STATE_PATH = Path("state/state.json")

METAL_ALIASES = {"gold": "XAU", "xau": "XAU", "silver": "XAG", "xag": "XAG"}
METAL_NAMES = {"XAU": "gold", "XAG": "silver"}
PIP = {"XAU": 0.10, "XAG": 0.01}   # USD per pip
DEFAULT_NEAR_PIPS = 50

# /add chart: public history from ounce-backed tokens (PAXG gold, KAG
# silver — both trade around the clock, no API key needed), and the bot's
# own price samples as the self-contained fallback
COINGECKO_COINS = {"XAU": "pax-gold", "XAG": "kinesis-silver"}
COINGECKO_CHART = ("https://api.coingecko.com/api/v3/coins/{coin}/"
                   "market_chart?vs_currency=usd&days={days}")
YAHOO_CHART = ("https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"
               "?range=1mo&interval=1d")
STOOQ_CSV = "https://stooq.com/q/d/l/?s={ticker}&i=d"
YAHOO_TICKERS = {"XAU": "GC=F", "XAG": "SI=F"}
STOOQ_TICKERS = {"XAU": "xauusd", "XAG": "xagusd"}
HISTORY_KEEP = 720          # points kept per metal
SAMPLE_MIN_GAP = 300        # s between stored samples
CHART_RANGES = {1: "24 hours", 7: "7 days", 30: "30 days"}
RANGE_TTL = {1: 600, 7: 1800, 30: 3600}   # cache seconds per range

LEVEL_ABOVE = {"above", "over", ">", ">=", "\u2265", "higher"}
LEVEL_BELOW = {"below", "under", "<", "<=", "\u2264", "lower"}
MOVE_UP = {"up", "rise", "rising", "rally"}
MOVE_DOWN = {"down", "fall", "falling", "drop", "dropping"}

USAGE = (
    "Examples:\n"
    "/alert above 2700\n"
    "/alert below 2650\n"
    "/alert silver above 50\n"
    "/alert above 2700 near 30   (heads-up 30 pips before, default 50)\n"
    "/alert up 1%\n"
    "/alert down 0.5%"
)

shutdown_requested = False


def log(msg):
    print(datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"), "[bot]", msg,
          flush=True)


def fmt_money(value):
    return "${:,.2f}".format(value)


# ------------------------------------------------------------------ http

class APIError(Exception):
    """HTTP failure with the server's error text, when there is one."""

    def __init__(self, code, detail=""):
        super().__init__(f"HTTP {code}: {detail}" if detail else f"HTTP {code}")
        self.code = code
        self.detail = detail


def http_json(url, data=None, timeout=25, retries=3):
    """POST JSON and decode the JSON reply. Retries transient failures.

    Telegram ignores a JSON body that arrives without the Content-Type
    header, so that header is not optional.
    """
    body = json.dumps(data).encode() if data is not None else None
    headers = {"User-Agent": "XauAltBot/1.0"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            req = urlrequest.Request(url, data=body, headers=headers)
            with urlrequest.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except HTTPError as e:
            try:
                detail = e.read().decode("utf-8", "replace")[:300]
            except Exception:
                detail = ""
            if 400 <= e.code < 500 and e.code != 429:
                raise APIError(e.code, detail)   # a client error will not heal
            last_err = APIError(e.code, detail)
        except Exception as e:
            last_err = e
        if attempt < retries:
            time.sleep(1.5 * attempt)
    raise last_err


def tg_call(method, **params):
    try:
        out = http_json(TELEGRAM_API + "/" + method, data=params)
        if out.get("ok"):
            return out["result"]
        log(f"telegram {method} error: {out.get('description')}")
    except Exception as e:
        log(f"telegram {method} failed: {e}")
    return None


def send(chat_id, text, buttons=None):
    # plain text: parse_mode would reject literal "<id>" etc. in the help
    params = {"chat_id": chat_id, "text": text,
              "disable_web_page_preview": True}
    if buttons:
        params["reply_markup"] = {"inline_keyboard": buttons}
    return tg_call("sendMessage", **params)


def send_html(chat_id, text, buttons=None):
    # only for static text we fully control (/start, /help): no user input
    params = {"chat_id": chat_id, "text": text, "parse_mode": "HTML",
              "disable_web_page_preview": True}
    if buttons:
        params["reply_markup"] = {"inline_keyboard": buttons}
    return tg_call("sendMessage", **params)


def tg_upload(method, file_field, file_path, fields):
    """POST a multipart form (files can't travel as JSON)."""
    boundary = "----xau-alt-bot-" + uuid.uuid4().hex
    body = bytearray()

    def add_field(name, value):
        body.extend(f'--{boundary}\r\nContent-Disposition: form-data; '
                    f'name="{name}"\r\n\r\n{value}\r\n'.encode())

    for name, value in fields.items():
        add_field(name, value)
    mime = "image/png" if str(file_path).endswith(".png") \
        else "application/octet-stream"
    body.extend(f'--{boundary}\r\nContent-Disposition: form-data; '
                f'name="{file_field}"; filename="{Path(file_path).name}"\r\n'
                f'Content-Type: {mime}\r\n\r\n'.encode())
    body.extend(Path(file_path).read_bytes())
    body.extend(f'\r\n--{boundary}--\r\n'.encode())
    try:
        req = urlrequest.Request(TELEGRAM_API + "/" + method, data=bytes(body),
                                 headers={"User-Agent": "XauAltBot/1.0",
                                          "Content-Type":
                                          f"multipart/form-data; boundary={boundary}"})
        with urlrequest.urlopen(req, timeout=60) as resp:
            out = json.loads(resp.read().decode("utf-8"))
        if out.get("ok"):
            return out["result"]
        log(f"telegram {method} error: {out.get('description')}")
    except Exception as e:
        log(f"telegram {method} failed: {e}")
    return None


def send_photo(chat_id, path, caption, buttons=None):
    fields = {"chat_id": str(chat_id), "caption": caption}
    if buttons:
        fields["reply_markup"] = json.dumps({"inline_keyboard": buttons})
    return tg_upload("sendPhoto", "photo", path, fields)


def get_price(symbol):
    try:
        data = http_json(GOLD_API.format(symbol=symbol), timeout=15, retries=2)
        price = data.get("price")
        if isinstance(price, (int, float)) and price > 0:
            return float(price)
        log(f"gold-api {symbol}: bad payload {data!r}")
    except Exception as e:
        log(f"gold-api {symbol} failed: {e}")
    return None


# ------------------------------------------------------------------ charts

def remember_price(state, symbol, price):
    """Store a sample of every price we see, for the /add chart."""
    hist = state.setdefault("history", {}).setdefault(symbol, [])
    now = time.time()
    if hist and now - hist[-1][0] < SAMPLE_MIN_GAP:
        return
    hist.append([now, price])
    if len(hist) > HISTORY_KEEP:
        del hist[:len(hist) - HISTORY_KEEP]


def coingecko_history(symbol, days=30):
    """Metal prices via ounce-backed tokens (PAXG gold, KAG silver);
    no key needed and friendly to datacenter IPs. Small token markets
    throw the occasional thin-print spike, so one-point outliers that
    sit far from both their neighbours are dropped."""
    coin = COINGECKO_COINS.get(symbol)
    if not coin:
        return []
    try:
        data = http_json(COINGECKO_CHART.format(coin=coin, days=days),
                         timeout=10, retries=2)
        points = [(int(ms) / 1000, float(p))
                  for ms, p in (data.get("prices") or []) if p]

        if len(points) > 2:
            cleaned = points[:1]
            for i in range(1, len(points) - 1):
                nxt = points[i + 1][1]
                ref = (cleaned[-1][1] + nxt) / 2
                if abs(points[i][1] - ref) > 0.08 * ref:
                    continue      # thin print: far from both sides
                cleaned.append(points[i])
            cleaned.append(points[-1])
            points = cleaned
        log(f"chart history: {len(points)} point(s) from coingecko")
        return points[-HISTORY_KEEP:]
    except Exception as e:
        log(f"chart history: coingecko failed ({e})")
        return []


def yahoo_history(symbol):
    """Daily closes from Yahoo's chart endpoint; needs no key."""
    try:
        data = http_json(YAHOO_CHART.format(ticker=YAHOO_TICKERS[symbol]),
                         timeout=5, retries=1)
        result = data["chart"]["result"][0]
        stamps = result.get("timestamp") or []
        closes = (result.get("indicators", {}).get("quote") or [{}])[0] \
            .get("close") or []
        points = [(t, float(c)) for t, c in zip(stamps, closes) if c]
        log(f"chart history: {len(points)} point(s) from yahoo")
        return points[-30:]
    except Exception as e:
        log(f"chart history: yahoo failed ({e})")
        return []


def stooq_history(symbol):
    """Daily closes as CSV from stooq.com; needs no key."""
    try:
        req = urlrequest.Request(STOOQ_CSV.format(ticker=STOOQ_TICKERS[symbol]),
                                 headers={"User-Agent": "XauAltBot/1.0"})
        with urlrequest.urlopen(req, timeout=5) as resp:
            text = resp.read().decode("utf-8", "replace")
        points = []
        for line in text.splitlines()[1:]:
            cols = line.split(",")
            if len(cols) < 5:
                continue
            try:
                day = datetime.strptime(cols[0], "%Y-%m-%d")
                close = float(cols[4])
            except ValueError:
                continue
            if close > 0:
                points.append(
                    (day.replace(tzinfo=timezone.utc).timestamp(), close))
        log(f"chart history: {len(points)} point(s) from stooq")
        return points[-30:]
    except Exception as e:
        log(f"chart history: stooq failed ({e})")
        return []


_history_cache = {}   # (symbol, days) -> {"points": [(epoch, price)], "at": stamp}


def fetch_history(symbol, state, days=30):
    """(epoch, price) points for the chart. The daily view runs on our own
    gold-api samples once they cover a day; wider views come from public
    data, cached per range so a rate-limited API can't break /add."""
    now = time.time()
    own = [(p[0], p[1]) for p in state.get("history", {}).get(symbol, [])]
    window = [p for p in own if p[0] >= now - days * 86400]
    if days == 1 and len(own) >= 5 and own[-1][0] - own[0][0] >= 86400:
        return window[-288:]
    hit = _history_cache.get((symbol, days))
    if hit and now - hit["at"] < RANGE_TTL[days]:
        return hit["points"]
    points = coingecko_history(symbol, days)
    if len(points) < 5 and days == 30:      # daily-data-only fallbacks
        for source in (yahoo_history, stooq_history):
            points = source(symbol)
            if len(points) >= 5:
                break
    if len(points) < 5:                     # slice a wider cached range
        for wider in (30, 7):
            if wider > days:
                cached = _history_cache.get((symbol, wider))
                if cached:
                    points = [p for p in cached["points"]
                              if p[0] >= now - days * 86400]
                    break
    if len(points) < 5 and hit:
        points = hit["points"]              # past its hour, real beats nothing
    if len(points) >= 5:
        _history_cache[(symbol, days)] = {"points": points, "at": now}
        return points
    return window


def level_step(symbol):
    """Round-level spacing for the /add picker: $25 gold, $0.50 silver."""
    return 25.0 if symbol == "XAU" else 0.5


def pick_levels(symbol, price):
    """Six round levels around the price: three below, three above."""
    step = level_step(symbol)

    def rounded(value):
        return round(value, 2)

    floor = math.floor(price / step) * step
    below = [rounded(floor - i * step) for i in range(4)
             if price - (floor - i * step) >= 0.2 * step][:3]
    ceil = math.ceil(price / step) * step
    above = [rounded(ceil + i * step) for i in range(4)
             if (ceil + i * step) - price >= 0.2 * step][:3]
    return below, above


def level_buttons(symbol, levels, armed=frozenset(), days=30):
    """Keyboard for /add: the six levels (✓ when already armed), the
    chart ranges, typed-input and the metal swap."""
    below, above = levels
    fmt = "{:,.0f}" if symbol == "XAU" else "{:,.2f}"

    def key(level):
        mark = "\u2713 " if level in armed else ""
        return f"{mark}${fmt.format(level)}"

    rows = []
    if below:
        rows.append([{"text": f"\u25bc {key(l)}",
                      "callback_data": f"lvl {symbol} {l:g}"} for l in below])
    if above:
        rows.append([{"text": f"\u25b2 {key(l)}",
                      "callback_data": f"lvl {symbol} {l:g}"} for l in above])
    rows.append([{"text": f"\u25c9 {label}" if d == days else label,
                  "callback_data": f"rng {symbol} {d}"}
                 for label, d in (("1D", 1), ("1W", 7), ("1M", 30))])
    other = "XAG" if symbol == "XAU" else "XAU"
    rows.append([
        {"text": "\u270e Type a level", "callback_data": f"custom {symbol}"},
        {"text": f"\u21c4 {METAL_NAMES[other].capitalize()}",
         "callback_data": f"chart {other} {days}"},
    ])
    return rows


def anchor(points, price):
    """Shift a public series so it ends at the live spot price, keeping
    every real move (PAXG can drift a bit off spot, e.g. weekends)."""
    if not points:
        return points
    shift = price - points[-1][1]
    return [(t, p + shift) for t, p in points]


def draw_chart(symbol, price, levels, points, armed=()):
    """Render the /add chart PNG, or None when there isn't enough data."""
    if len(points) < 5:
        return None
    points = anchor(points, price)
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import matplotlib.dates as mdates
        from matplotlib.ticker import FuncFormatter
    except Exception as e:
        log(f"chart: matplotlib unavailable ({e})")
        return None

    times = [datetime.fromtimestamp(t, tz=timezone.utc) for t, _ in points]
    closes = [p for _, p in points]
    name = METAL_NAMES[symbol]
    line_c = "#f0b429" if symbol == "XAU" else "#9db8cc"
    fmt = "{:,.0f}" if symbol == "XAU" else "{:,.2f}"
    step = level_step(symbol)
    # skip armed alerts that would collide with another label on the right
    drawn = [a for a in armed
             if abs(a - price) >= 0.25 * step
             and not any(abs(a - p) < 0.25 * step for p in levels[0] + levels[1])]

    fig, ax = plt.subplots(figsize=(10.0, 5.2), dpi=120)
    fig.patch.set_facecolor("#131722")
    ax.set_facecolor("#131722")
    fig.subplots_adjust(left=0.09, right=0.91, top=0.90, bottom=0.11)
    all_levels = [l for l in levels[0] + levels[1]] + list(armed)
    lo = min(min(closes), min(all_levels))
    hi = max(max(closes), max(all_levels))
    pad = (hi - lo) * 0.06 or 1.0
    ax.set_ylim(lo - pad, hi + pad)

    ax.plot(times, closes, color=line_c, linewidth=1.8, zorder=3,
            solid_capstyle="round")
    ax.plot(times[-1], closes[-1], "o", color=line_c, markersize=4.5, zorder=4)
    ax.fill_between(times, closes, lo - pad, color=line_c, alpha=0.12, zorder=1)
    ax.axhline(price, color="#ef5350", linewidth=1.1, alpha=0.9, zorder=2)

    # level lines: \u25bc marks alerts below the live price, \u25b2 above it
    for arrow, group in (("\u25bc", levels[0]), ("\u25b2", levels[1])):
        for level in group:
            ax.axhline(level, color="#5d6673", linewidth=0.8,
                       linestyle=(0, (3, 3)), zorder=2)
            ax.annotate(f"{arrow} ${fmt.format(level)}", xy=(1.006, level),
                        xycoords=("axes fraction", "data"), va="center",
                        fontsize=8.5, color="#b2b5be", annotation_clip=False)

    # the user's armed alerts, \u25c6 marked, in teal
    for level in drawn:
        ax.axhline(level, color="#26a69a", linewidth=1.0,
                   linestyle=(0, (4, 2)), zorder=2.5)
        ax.annotate(f"\u25c6 ${fmt.format(level)}", xy=(1.006, level),
                    xycoords=("axes fraction", "data"), va="center",
                    fontsize=8.5, color="#26a69a", annotation_clip=False)

    ax.annotate(f"now ${fmt.format(price)}", xy=(1.006, price),
                xycoords=("axes fraction", "data"), va="center",
                fontsize=9, color="#ef5350", annotation_clip=False)

    ax.yaxis.set_major_formatter(FuncFormatter(
        lambda v, _: f"{v:,.2f}" if symbol == "XAG" else f"{v:,.0f}"))
    ax.xaxis.set_major_locator(mdates.AutoDateLocator(maxticks=8))
    ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(
        mdates.AutoDateLocator()))
    ax.tick_params(colors="#b2b5be", labelsize=8.5)
    ax.grid(axis="y", color="#2a2e39", linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color("#434651")
    hours = (times[-1] - times[0]).total_seconds() / 3600
    span = f"last {max(1, round(hours))} hours" if hours < 48 \
        else f"last {round(hours / 24)} days"
    chg = (closes[-1] / closes[0] - 1) * 100
    ax.set_title(f"{name.capitalize()} ({symbol}/USD), {span} · {chg:+.1f}%",
                 fontsize=12, loc="left", pad=10, color="#d1d4dc")

    out = Path(tempfile.gettempdir()) / f"chart_{symbol}.png"
    fig.savefig(out, facecolor=fig.get_facecolor())
    plt.close(fig)
    return out


# ------------------------------------------------------------------ state

def default_state():
    return {"offset": 0, "next_id": 1, "alerts": [],
            "history": {}, "pending": {}}


def load_state():
    try:
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default_state()
    state.setdefault("offset", 0)
    state.setdefault("next_id", 1)
    state.setdefault("alerts", [])
    state.setdefault("history", {})
    state.setdefault("pending", {})
    return state


def save_state(state):
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n",
                   encoding="utf-8")
    os.replace(tmp, STATE_PATH)


def git(*args, check=True):
    return subprocess.run(["git", *args], check=check, capture_output=True, text=True)


def adopt_remote_alerts(state):
    """Keep alerts a cancelled predecessor committed after we started."""
    r = git("show", f"origin/{BRANCH}:{STATE_PATH}", check=False)
    if r.returncode != 0:
        return
    try:
        remote = json.loads(r.stdout)
    except ValueError:
        return
    known = {a["id"] for a in state["alerts"]}
    extra = [a for a in remote.get("alerts", []) if a["id"] not in known]
    if extra:
        state["alerts"].extend(extra)
        state["next_id"] = max(state["next_id"],
                               1 + max(a["id"] for a in state["alerts"]))
        log(f"adopted {len(extra)} alert(s) from the remote")


def commit_state(state, reason):
    """Persist state and push it so the next run resumes from here."""
    save_state(state)
    try:
        git("add", str(STATE_PATH))
        if git("diff", "--cached", "--quiet", check=False).returncode == 0:
            return
        git("-c", "user.name=XauAltBot", "-c", "user.email=bot@users.noreply.github.com",
            "commit", "-m", reason)
        for _ in range(3):
            if git("push", "origin", f"HEAD:{BRANCH}", check=False).returncode == 0:
                return
            # the remote moved (a run replaced us): take what it gained, then retry
            git("fetch", "origin", check=False)
            adopt_remote_alerts(state)
            save_state(state)
            git("add", str(STATE_PATH), check=False)
            git("-c", "user.name=XauAltBot",
                "-c", "user.email=bot@users.noreply.github.com",
                "commit", "--amend", "--no-edit", check=False)
            git("-c", "user.name=XauAltBot",
                "-c", "user.email=bot@users.noreply.github.com",
                "rebase", "--autostash", "-X", "theirs", f"origin/{BRANCH}",
                check=False)
        log("warning: state push failed, continuing")
    except Exception as e:
        log(f"state commit failed: {e}")


# ------------------------------------------------------------------ alerts

def find_alert(state, alert):
    """Find the user's existing alert that matches the new one."""
    for a in state["alerts"]:
        if a["chat_id"] != alert["chat_id"] or a["symbol"] != alert["symbol"]:
            continue
        if a["direction"] != alert["direction"]:
            continue
        if alert.get("kind", "level") != a.get("kind", "level"):
            continue
        if alert.get("kind", "level") == "pct" and a["pct"] == alert["pct"]:
            return a
        if alert.get("kind", "level") == "level" and a["price"] == alert["price"]:
            return a
    return None


def describe(alert, price):
    """One-line summary for /alerts and duplicate notices."""
    name = METAL_NAMES[alert["symbol"]]
    if alert.get("kind") == "pct":
        line = (f"#{alert['id']} {name} {alert['direction']} {alert['pct']:g}% "
                f"from {fmt_money(alert['ref'])}")
        if price:
            change = (price - alert["ref"]) / alert["ref"] * 100
            line += f" — now {fmt_money(price)} ({change:+.2f}%)"
        return line
    arrow = "\u2265" if alert["direction"] == "above" else "\u2264"
    line = f"#{alert['id']} {name} {arrow} {fmt_money(alert['price'])}"
    if price:
        distance = alert["price"] - price
        ahead = distance * (1 if alert["direction"] == "above" else -1) > 0
        side = "to go" if ahead else "past the level"
        line += f" — now {fmt_money(price)}, {fmt_money(abs(distance))} {side}"
    return line


def parse_alert(args):
    """Parse /alert arguments into an alert spec, or None if unusable."""
    toks = [a.lower() for a in args]
    near = DEFAULT_NEAR_PIPS
    if "near" in toks:
        i = toks.index("near")
        if i + 1 >= len(toks):
            return None
        try:
            near = float(toks[i + 1].replace(",", ""))
        except ValueError:
            return None
        if near < 0:
            return None
        del toks[i:i + 2]

    symbol, kind, direction, value = "XAU", None, None, None
    for tok in toks:
        if tok in METAL_ALIASES:
            symbol = METAL_ALIASES[tok]
        elif tok in LEVEL_ABOVE:
            kind, direction = "level", "above"
        elif tok in LEVEL_BELOW:
            kind, direction = "level", "below"
        elif tok in MOVE_UP:
            kind, direction = "pct", "up"
        elif tok in MOVE_DOWN:
            kind, direction = "pct", "down"
        else:
            try:
                value = float(tok.replace(",", "").rstrip("%"))
            except ValueError:
                return None
            if tok.endswith("%"):
                kind = "pct"
    if kind is None or direction is None or not value or value <= 0:
        return None
    return {"kind": kind, "symbol": symbol, "direction": direction,
            "value": value, "near": near}


# ------------------------------------------------------------------ commands

def cmd_start(chat_id):
    send_html(chat_id, (
        "XauAltBot — gold &amp; silver price alerts, free and always on.\n\n"
        "<b>Chart</b>\n"
        "/add — real chart, tap a level to arm an alert (1D / 1W / 1M)\n\n"
        "<b>Prices</b>\n"
        "/price — live gold &amp; silver\n\n"
        "<b>Alerts</b>\n"
        "/alert above 2700 — ping when gold reaches $2,700\n"
        "/alert below 2650 — ping when gold falls to $2,650\n"
        "/alert silver above 50 — same for silver\n"
        "/alert up 1% — ping on a 1% rise from now\n"
        "/alert down 0.5% — on a 0.5% drop\n"
        "/alerts — your alerts, live distance, \u2715 delete buttons\n"
        "/delete 3 — remove an alert\n\n"
        "Level alerts give you a heads-up when price comes within 50 pips "
        "of your level, before it's hit. Prices: gold-api.com."
    ))


def cmd_help(chat_id):
    send_html(chat_id, (
        "<b>Commands</b>\n"
        "/add [silver] [1d|1w|1m] — real chart, tap a level to arm it\n"
        "/price — live gold &amp; silver prices\n"
        "/alert above|below &lt;price&gt; [near &lt;pips&gt;] [gold|silver]\n"
        "  /alert above 2700 · /alert silver below 45 · /alert above 2700 near 30\n"
        "/alert up|down &lt;pct&gt;% — e.g. /alert up 1%, /alert down 0.5%\n"
        "/alerts — your alerts, with \u2715 delete buttons\n"
        "/delete &lt;id&gt; — remove an alert\n\n"
        "<b>How alerts work</b>\n"
        "Level alerts warn once within 50 pips ($5 gold, $0.50 silver) of the "
        "level, then fire on the cross. Percentage alerts track the move from "
        "the moment you set them. All alerts are one-shot: they remove "
        "themselves after firing — set a new one any time."
    ))


def cmd_price(chat_id):
    lines = ["Live prices (USD / troy oz)"]
    for symbol in ("XAU", "XAG"):
        price = get_price(symbol)
        name = METAL_NAMES[symbol].capitalize()
        if price is None:
            lines.append(f"{name} ({symbol}): temporarily unavailable")
        else:
            lines.append(f"{name} ({symbol}): {fmt_money(price)}")
    stamp = datetime.now(timezone.utc).strftime("%H:%M:%S")
    lines.append(f"{stamp} UTC · gold-api.com")
    send(chat_id, "\n".join(lines))


def add_level_alert(chat_id, state, symbol, level, direction, near_pips=None):
    """Create a level alert — shared by /alert, /add taps and typed levels."""
    if near_pips is None:
        near_pips = DEFAULT_NEAR_PIPS
    alert = {"id": state["next_id"], "chat_id": chat_id, "kind": "level",
             "symbol": symbol, "direction": direction, "price": level,
             "near_pips": near_pips, "warned": False, "created": time.time()}
    if find_alert(state, alert) is not None:
        send(chat_id, "You already have this alert:\n" + describe(alert, None))
        return None
    state["next_id"] += 1
    state["alerts"].append(alert)
    arrow = "\u2265" if direction == "above" else "\u2264"
    side = "on the rise" if direction == "above" else "on the fall"
    band = near_pips * PIP[symbol]
    send(chat_id, f"Alert #{alert['id']} set — {METAL_NAMES[symbol]} {arrow} "
                  f"{fmt_money(level)}, fires {side}.\n"
                  f"Heads-up once price is within {near_pips:g} pips "
                  f"({fmt_money(band)}), then a ping on the cross.")
    commit_state(state, f"alert #{alert['id']} set")
    return alert


def cmd_alert(chat_id, args, state):
    spec = parse_alert(args)
    if spec is None:
        send(chat_id, USAGE)
        return

    if spec["kind"] == "pct":
        ref = get_price(spec["symbol"])
        if ref is None:
            send(chat_id, "Couldn't fetch the current price — try again in a moment.")
            return
        alert = {"id": state["next_id"], "chat_id": chat_id, "kind": "pct",
                 "symbol": spec["symbol"], "direction": spec["direction"],
                 "ref": ref, "pct": spec["value"], "created": time.time()}
        if find_alert(state, alert) is not None:
            send(chat_id, "You already have this alert:\n" + describe(alert, None))
            return
        state["next_id"] += 1
        state["alerts"].append(alert)
        sign = 1 if alert["direction"] == "up" else -1
        target = ref * (1 + sign * alert["pct"] / 100)
        send(chat_id, f"Alert #{alert['id']} set — {METAL_NAMES[alert['symbol']]} "
                      f"{alert['direction']} {alert['pct']:g}% from {fmt_money(ref)}, "
                      f"fires at {fmt_money(target)}.")
        commit_state(state, f"alert #{alert['id']} set")
        return

    add_level_alert(chat_id, state, spec["symbol"], spec["value"],
                    spec["direction"], spec["near"])


def cmd_add(chat_id, state, symbol="XAU", days=30):
    """Chart with tappable levels: /add is the quickest way to arm one."""
    price = get_price(symbol)
    if price is None:
        send(chat_id, "Couldn't fetch the price — try again in a moment.")
        return
    remember_price(state, symbol, price)
    levels = pick_levels(symbol, price)
    armed = {a["price"] for a in state["alerts"]
             if a["chat_id"] == chat_id and a["symbol"] == symbol
             and a.get("kind", "level") == "level"}
    caption = (f"{METAL_NAMES[symbol].capitalize()} at {fmt_money(price)} — "
               f"{CHART_RANGES[days]} · \u25b2 above the price, \u25bc below; "
               f"tap to arm (\u270e to type one).")
    buttons = level_buttons(symbol, levels, armed, days)
    points = fetch_history(symbol, state, days)
    chart = draw_chart(symbol, price, levels, points, sorted(armed))
    if chart:
        send_photo(chat_id, chart, caption, buttons)
    else:
        send(chat_id, caption + "\n(chart building, levels below)", buttons=buttons)


def button_label(alert):
    """Short text for the delete button under /alerts."""
    name = METAL_NAMES[alert["symbol"]]
    if alert.get("kind") == "pct":
        return (f"\u2715 #{alert['id']} {name} {alert['direction']} "
                f"{alert['pct']:g}%")
    arrow = "\u2265" if alert["direction"] == "above" else "\u2264"
    return f"\u2715 #{alert['id']} {name} {arrow} ${alert['price']:g}"


def alerts_payload(chat_id, state):
    """The /alerts listing text plus one delete button row per alert."""
    mine = [a for a in state["alerts"] if a["chat_id"] == chat_id]
    if not mine:
        return "No alerts yet — try /alert above 2700 or /alert up 1%.", None
    prices = {}
    for a in mine:
        if a["symbol"] not in prices:
            prices[a["symbol"]] = get_price(a["symbol"])
    lines = ["Your alerts:"]
    rows = []
    for a in mine:
        lines.append(describe(a, prices.get(a["symbol"])))
        rows.append([{"text": button_label(a),
                      "callback_data": f"del {a['id']}"}])
    lines.append("Tap \u2715 to delete (or /delete <id>).")
    rows.append([{"text": "\u2715 Delete all", "callback_data": "delall"}])
    return "\n".join(lines), rows


def cmd_alerts(chat_id, state):
    text, rows = alerts_payload(chat_id, state)
    send(chat_id, text, buttons=rows)


def cmd_delete(chat_id, args, state):
    if not args or not args[0].lstrip("-").isdigit():
        send(chat_id, "Usage: /delete <id> — ids are in /alerts")
        return
    alert_id = int(args[0])
    for a in state["alerts"]:
        if a["id"] == alert_id and a["chat_id"] == chat_id:
            state["alerts"].remove(a)
            send(chat_id, "Deleted " + describe(a, None) + ".")
            commit_state(state, f"alert #{alert_id} deleted")
            return
    send(chat_id, f"No alert #{alert_id} of yours — see /alerts")


def handle_callback(query, state):
    """A tap on a button under /alerts or /add."""
    data = query.get("data") or ""
    message = query.get("message") or {}
    chat_id = (message.get("chat") or {}).get("id") \
        or (query.get("from") or {}).get("id")
    if not chat_id:
        return

    def answer(toast=""):
        if query.get("id"):
            tg_call("answerCallbackQuery", callback_query_id=query["id"],
                    text=toast)

    # /add: arm the tapped level, direction from the live price
    if data.startswith("lvl "):
        parts = data.split()
        try:
            symbol, level = parts[1], float(parts[2])
        except (IndexError, ValueError):
            answer()
            return
        price = get_price(symbol)
        if price is None:
            answer("Couldn't fetch the price — try again")
            return
        direction = "above" if level > price else "below"
        alert = add_level_alert(chat_id, state, symbol, level, direction)
        answer(f"Alert #{alert['id']} armed" if alert
               else "Already have this one")
        return

    # /add: the user wants to type a level instead
    if data.startswith("custom "):
        symbol = data.split()[1]
        state["pending"][str(chat_id)] = {"symbol": symbol}
        commit_state(state, "awaiting level input")
        answer()
        send(chat_id, "Send the level — just the number "
                      "(e.g. 3850 or 3850.5).")
        return

    # /add: switch the chart range (1D / 1W / 1M)
    if data.startswith("rng "):
        parts = data.split()
        symbol = parts[1] if len(parts) > 1 else "XAU"
        try:
            days = int(parts[2])
        except (IndexError, ValueError):
            days = 30
        answer()
        cmd_add(chat_id, state, symbol,
                days if days in CHART_RANGES else 30)
        return

    # /add: swap the chart to the other metal, keeping the range
    if data.startswith("chart "):
        parts = data.split()
        symbol = parts[1] if len(parts) > 1 else "XAU"
        try:
            days = int(parts[2])
        except (IndexError, ValueError):
            days = 30
        answer()
        cmd_add(chat_id, state, symbol,
                days if days in CHART_RANGES else 30)
        return

    toast = ""
    changed = False
    if data == "delall":
        mine = [a for a in state["alerts"] if a["chat_id"] == chat_id]
        for a in mine:
            state["alerts"].remove(a)
        if mine:
            toast = f"Deleted {len(mine)} alert(s)"
            changed = True
            commit_state(state, f"all {len(mine)} alerts deleted")
        else:
            toast = "Nothing to delete"
    elif data.startswith("del "):
        try:
            alert_id = int(data[4:])
        except ValueError:
            alert_id = -1
        removed = next((a for a in state["alerts"]
                        if a["id"] == alert_id and a["chat_id"] == chat_id),
                       None)
        if removed:
            state["alerts"].remove(removed)
            toast = f"Deleted #{alert_id}"
            changed = True
            commit_state(state, f"alert #{alert_id} deleted")
        else:
            toast = "Already gone or not yours"
    if query.get("id"):
        tg_call("answerCallbackQuery", callback_query_id=query["id"],
                text=toast)
    if changed and message.get("message_id"):
        text, rows = alerts_payload(chat_id, state)
        tg_call("editMessageText", chat_id=chat_id,
                message_id=message["message_id"], text=text,
                disable_web_page_preview=True,
                reply_markup={"inline_keyboard": rows or []})


def parse_level(text):
    """A bare number the user typed as a level, or None."""
    try:
        value = float(text.replace(",", "").replace("$", ""))
    except ValueError:
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return value


def handle_update(update, state):
    if "callback_query" in update:
        handle_callback(update["callback_query"], state)
        return
    message = update.get("message") or {}
    chat_id = message.get("chat", {}).get("id")
    if not chat_id:
        return
    text = (message.get("text") or "").strip()
    parts = text.split()
    cmd = parts[0].split("@")[0].lower() if parts else ""
    args = parts[1:]

    if cmd.startswith("/"):
        state["pending"].pop(str(chat_id), None)
        if cmd == "/start":
            cmd_start(chat_id)
        elif cmd == "/help":
            cmd_help(chat_id)
        elif cmd == "/price":
            cmd_price(chat_id)
        elif cmd in ("/add", "/chart"):
            symbol, days = "XAU", 30
            for a in args:
                tok = a.lower()
                if tok in METAL_ALIASES:
                    symbol = METAL_ALIASES[tok]
                elif tok in ("1d", "d1", "day"):
                    days = 1
                elif tok in ("1w", "w1", "week"):
                    days = 7
                elif tok in ("1m", "m1", "mo", "month"):
                    days = 30
            cmd_add(chat_id, state, symbol, days)
        elif cmd == "/alert":
            cmd_alert(chat_id, args, state)
        elif cmd in ("/alerts", "/list"):
            cmd_alerts(chat_id, state)
        elif cmd == "/delete":
            cmd_delete(chat_id, args, state)
        elif parts:
            send(chat_id, "Try /price, /add or /help.")
        return

    # a plain number after the \u270e button: arm that level
    pending = state["pending"].pop(str(chat_id), None)
    if pending:
        level = parse_level(text)
        if level is None:
            state["pending"][str(chat_id)] = pending    # keep waiting
            send(chat_id, "Send just the number — e.g. 3850 or 3850.5.")
            return
        symbol = pending.get("symbol", "XAU")
        price = get_price(symbol)
        if price is None:
            send(chat_id, "Couldn't fetch the price — try again in a moment.")
            return
        direction = "above" if level > price else "below"
        add_level_alert(chat_id, state, symbol, level, direction)
        return

    if parts:
        send(chat_id, "Try /price, /add or /help.")


def process_updates(state, updates):
    """Handle a batch of updates; the offset advances even if one fails."""
    for update in updates:
        try:
            handle_update(update, state)
        except Exception:
            log("update handler error:\n" + traceback.format_exc())
        state["offset"] = update["update_id"] + 1
    return bool(updates)


# ------------------------------------------------------------------ engine

def fire(alert, price):
    """Ping once; the caller removes the alert once delivery succeeded."""
    name = METAL_NAMES[alert["symbol"]]
    if alert.get("kind") == "pct":
        change = (price - alert["ref"]) / alert["ref"] * 100
        text = (f"Alert #{alert['id']}: {name} {change:+.2f}% since "
                f"set, now {fmt_money(price)} (from {fmt_money(alert['ref'])}).")
    else:
        text = (f"Alert #{alert['id']}: {name} crossed "
                f"{fmt_money(alert['price'])}, now {fmt_money(price)}.")
    result = send(alert["chat_id"],
                  text + "\nAlert removed — set a new one any time.")
    log(f"alert #{alert['id']} fired at {fmt_money(price)}")
    return result


def check_alerts(state, cache):
    symbols = {a["symbol"] for a in state["alerts"]}
    if not symbols:
        if time.time() - cache.get("XAU", 0) >= HEARTBEAT_INTERVAL:
            price = get_price("XAU")
            if price is not None:
                remember_price(state, "XAU", price)   # keep building history
                log(f"heartbeat: gold at {fmt_money(price)}, no alerts")
            cache["XAU"] = time.time()
        return

    changed = False
    for symbol in symbols:
        if time.time() - cache.get(symbol, 0) < PRICE_INTERVAL:
            continue
        price = get_price(symbol)
        cache[symbol] = time.time()
        if price is None:
            continue
        remember_price(state, symbol, price)
        for a in [a for a in state["alerts"] if a["symbol"] == symbol]:
            if a.get("kind") == "pct":
                change = (price - a["ref"]) / a["ref"] * 100
                hit = change >= a["pct"] if a["direction"] == "up" \
                    else change <= -a["pct"]
                if hit:
                    if fire(a, price):
                        state["alerts"].remove(a)
                        changed = True
                continue
            crossed = price >= a["price"] if a["direction"] == "above" \
                else price <= a["price"]
            if crossed:
                if fire(a, price):
                    state["alerts"].remove(a)
                    changed = True
                continue
            distance = abs(a["price"] - price)
            band = a.get("near_pips", DEFAULT_NEAR_PIPS) * PIP[symbol]
            if distance <= band and not a.get("warned"):
                a["warned"] = True
                send(a["chat_id"], f"Heads-up on #{a['id']}: {METAL_NAMES[symbol]} is "
                                   f"{fmt_money(distance)} from {fmt_money(a['price'])} "
                                   f"— now {fmt_money(price)}.")
                changed = True
            elif distance > band * 1.5 and a.get("warned"):
                a["warned"] = False   # back outside the band, re-arm the warning
                changed = True
    if changed:
        commit_state(state, "alerts updated")


# ------------------------------------------------------------------ main

def get_updates(offset):
    params = {"timeout": POLL_TIMEOUT,
              "allowed_updates": ["message", "callback_query"]}
    if offset:
        params["offset"] = offset
    result = tg_call("getUpdates", **params)
    if result is None:
        time.sleep(3)
        return []
    return result


def request_shutdown(signum, _frame):
    global shutdown_requested
    log(f"signal {signum}, shutting down")
    shutdown_requested = True


def set_my_commands():
    """The '/' command menu in Telegram clients; harmless to repeat."""
    tg_call("setMyCommands", commands=[
        {"command": "add", "description": "Chart — tap a level to arm"},
        {"command": "price", "description": "Live gold & silver prices"},
        {"command": "alerts", "description": "Your alerts"},
        {"command": "alert", "description": "Set an alert — e.g. above 2700"},
        {"command": "delete", "description": "Delete an alert"},
        {"command": "help", "description": "How the bot works"},
    ])


def main():
    if not TELEGRAM_TOKEN:
        sys.exit("TELEGRAM_BOT_TOKEN is not set")
    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    state = load_state()
    log(f"started: {len(state['alerts'])} alert(s), offset {state['offset']}, "
        f"window {RUN_MINUTES:.0f} min")
    set_my_commands()
    try:
        log(f"chart history: {len(fetch_history('XAU', state))} point(s) ready")
    except Exception:
        log("chart history: probe failed")

    started = time.time()
    stop_at = time.monotonic() + RUN_MINUTES * 60
    cache = {}
    last_commit = 0.0
    offset_dirty = False

    while not shutdown_requested and time.monotonic() < stop_at:
        try:
            if process_updates(state, get_updates(state["offset"])):
                offset_dirty = True
            check_alerts(state, cache)
            if offset_dirty and time.time() - last_commit >= COMMIT_COOLDOWN:
                commit_state(state, "offset update")
                offset_dirty = False
                last_commit = time.time()
        except Exception:
            log("loop error:\n" + traceback.format_exc())
            time.sleep(5)

    commit_state(state, "run finished")
    log(f"stopped after {(time.time() - started) / 60:.1f} min")


if __name__ == "__main__":
    main()
