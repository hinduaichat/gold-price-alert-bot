#!/usr/bin/env python3
"""XauAltBot — Telegram gold & silver price alerts.

Standard library only. Alert state lives in state/state.json and is pushed
back to this repository after every change, so the next workflow run
resumes where this one ended. The process runs for RUN_MINUTES and exits;
the workflow starts the next run.
"""

import json
import os
import signal
import subprocess
import sys
import time
import traceback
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


# ------------------------------------------------------------------ state

def default_state():
    return {"offset": 0, "next_id": 1, "alerts": []}


def load_state():
    try:
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default_state()
    state.setdefault("offset", 0)
    state.setdefault("next_id", 1)
    state.setdefault("alerts", [])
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
    send(chat_id, (
        "XauAltBot — gold & silver price alerts, free and always on.\n\n"
        "/price — live prices\n"
        "/alert above 2700 — ping when gold reaches $2,700\n"
        "/alert below 2650 — ping when gold falls to $2,650\n"
        "/alert silver above 50 — same for silver\n"
        "/alert up 1% — ping on a 1% rise from now\n"
        "/alert down 0.5% — ping on a 0.5% drop\n"
        "/alerts — your alerts, live distance, \u2715 delete buttons\n"
        "/delete 3 — remove an alert\n\n"
        "Level alerts give you a heads-up when price comes within 50 pips "
        "of your level, before it's hit. Prices: gold-api.com."
    ))


def cmd_help(chat_id):
    send(chat_id, (
        "Commands:\n"
        "/price — live gold & silver prices\n"
        "/alert above|below <price> [near <pips>] [gold|silver]\n"
        "  /alert above 2700\n"
        "  /alert silver below 45\n"
        "  /alert above 2700 near 30\n"
        "/alert up|down <pct>% — e.g. /alert up 1%, /alert down 0.5%\n"
        "/alerts — your alerts, with \u2715 delete buttons\n"
        "/delete <id> — remove an alert\n\n"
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

    alert = {"id": state["next_id"], "chat_id": chat_id, "kind": "level",
             "symbol": spec["symbol"], "direction": spec["direction"],
             "price": spec["value"], "near_pips": spec["near"],
             "warned": False, "created": time.time()}
    if find_alert(state, alert) is not None:
        send(chat_id, "You already have this alert:\n" + describe(alert, None))
        return
    state["next_id"] += 1
    state["alerts"].append(alert)
    arrow = "\u2265" if alert["direction"] == "above" else "\u2264"
    band = alert["near_pips"] * PIP[alert["symbol"]]
    send(chat_id, f"Alert #{alert['id']} set — {METAL_NAMES[alert['symbol']]} {arrow} "
                  f"{fmt_money(alert['price'])}.\n"
                  f"Heads-up once price is within {alert['near_pips']:g} pips "
                  f"({fmt_money(band)}), then a ping on the cross.")
    commit_state(state, f"alert #{alert['id']} set")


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
    """A tap on a delete button under an /alerts listing."""
    data = query.get("data") or ""
    message = query.get("message") or {}
    chat_id = (message.get("chat") or {}).get("id") \
        or (query.get("from") or {}).get("id")
    if not chat_id:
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


def handle_update(update, state):
    if "callback_query" in update:
        handle_callback(update["callback_query"], state)
        return
    message = update.get("message") or {}
    chat_id = message.get("chat", {}).get("id")
    if not chat_id:
        return
    parts = (message.get("text") or "").strip().split()
    cmd = parts[0].split("@")[0].lower() if parts else ""
    args = parts[1:]

    if cmd == "/start":
        cmd_start(chat_id)
    elif cmd == "/help":
        cmd_help(chat_id)
    elif cmd == "/price":
        cmd_price(chat_id)
    elif cmd == "/alert":
        cmd_alert(chat_id, args, state)
    elif cmd in ("/alerts", "/list"):
        cmd_alerts(chat_id, state)
    elif cmd == "/delete":
        cmd_delete(chat_id, args, state)
    elif parts:
        send(chat_id, "Try /price or /help.")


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


def main():
    if not TELEGRAM_TOKEN:
        sys.exit("TELEGRAM_BOT_TOKEN is not set")
    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    state = load_state()
    log(f"started: {len(state['alerts'])} alert(s), offset {state['offset']}, "
        f"window {RUN_MINUTES:.0f} min")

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
