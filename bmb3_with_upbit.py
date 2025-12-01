#!/usr/bin/env python3
"""
bmb3_with_upbit.py - Combined ENA Trading Panel
Binance, Binance TR, MEXC, Bybit, OKX, Coinbase, Upbit
"""

import websocket
import json
import threading
import time
import queue
import re
import random
import string
import sys
from collections import deque
from colorama import init, Fore, Style

try:
    import requests
except:
    requests = None

init(autoreset=True)

MAX_TAKER_BIN = 10
MAX_TAKER_MXC = 10
MAX_TAKER_BYT = 10
MAX_TAKER_BINTR = 10
MAX_TAKER_OKX = 10
MAX_TAKER_CB = 10
MAX_TAKER_UPBIT = 300
USE_ANSI_CLEAR = True
RENDER_INTERVAL = 0.6
DEBUG = False
WINDOW_SECONDS = 10. 0

_ANSI_RE = re.compile(r'\x1b\[[0-9;]*m')

def visible_len(s):
    return len(_ANSI_RE.sub("", s))

def pad_visible(s, width):
    vis = visible_len(s)
    if vis >= width:
        return _ANSI_RE.sub("", s)[:width]
    return s + (" " * (width - vis))

def safe_float(v):
    try:
        return float(v)
    except:
        return 0.0

def uid(n=6):
    return "".join(random. choice(string.ascii_lowercase + string.digits) for _ in range(n))

conv_rates = {}
conv_lock = threading.Lock()
TR_USDT_RATE = 0.0
TR_USDT_LOCK = threading.Lock()
data_lock = threading.Lock()
_running = True
_needs_redraw = False

def mark_redraw():
    global _needs_redraw
    with data_lock:
        _needs_redraw = True

def compute_totals_window(takers, window_seconds=WINDOW_SECONDS):
    now = time.time()
    total_buy = 0. 0
    total_sell = 0. 0
    for t in takers:
        ts = safe_float(t. get("ts"))
        amt = safe_float(t.get("amount_usdt", t.get("amount", 0. 0)))
        side = t.get("side")
        if ts is None or now - ts > window_seconds or amt <= 0.0:
            continue
        if side == "BUY":
            total_buy += amt
        elif side == "SELL":
            total_sell += amt
    return total_buy, total_sell

def dominance_colored_plain(takers):
    total_buy, total_sell = compute_totals_window(takers)
    if total_buy > total_sell:
        return ("BUY", Fore.GREEN + "BUY" + Style.RESET_ALL)
    elif total_sell > total_buy:
        return ("SELL", Fore.RED + "SELL" + Style.RESET_ALL)
    return ("NEUTRAL", "NEUTRAL")

def latest_taker_short(takers, width=28):
    if not takers:
        return "none". ljust(width)
    t = takers[0]
    amt = safe_float(t.get("amount_usdt", t.get("amount", 0.0)))
    price_display = safe_float(t. get("price_usdt", t.get("price", 0.0)))
    s = "{} | {:.6f} | {:. 1f}". format(t['time'], price_display, amt)
    if len(s) > width:
        s = s[:width-3] + "..."
    return s. ljust(width)

EXCHANGE_NAME_BIN = "BINANCE"
PERP_PAIRS_BIN = ["enausdt", "enausdc"]
SPOT_PAIRS_BIN = ["enausdt", "enausdc", "enabtc", "enabnb", "enatry", "enabrl", "enafdusd"]
PRIORITY_PAIRS_BIN = ["enausdt", "enausdc"]

def build_combined_stream_url_bin(base, pairs):
    streams = ["{}@aggTrade".format(p) for p in pairs]
    return base + "/". join(streams)

perp_stream_bin = build_combined_stream_url_bin("wss://fstream.binance. com/stream? streams=", PERP_PAIRS_BIN)
spot_stream_bin = build_combined_stream_url_bin("wss://stream.binance.com:9443/stream?streams=", SPOT_PAIRS_BIN)

perp_takers_bin = {p: deque(maxlen=MAX_TAKER_BIN) for p in PERP_PAIRS_BIN}
perp_last_price_bin = {p: 0. 0 for p in PERP_PAIRS_BIN}
spot_takers_bin = {p: deque(maxlen=MAX_TAKER_BIN) for p in SPOT_PAIRS_BIN}
spot_last_price_bin = {p: 0.0 for p in SPOT_PAIRS_BIN}
msg_queue_bin = queue.Queue(maxsize=5000)

def pair_quote_bin(pair):
    return pair[3:]. lower() if pair.startswith("ena") else pair. lower()

def fetch_rate_symbol_bin(symbol):
    if requests is None:
        return None
    try:
        r = requests.get("https://api.binance.com/api/v3/ticker/price? symbol={}".format(symbol), timeout=4)
        if r.status_code == 200:
            return safe_float(r. json(). get("price", 0))
    except:
        pass
    return None

def update_conversion_rates_once_bin():
    quotes = set()
    for p in set(PERP_PAIRS_BIN + SPOT_PAIRS_BIN):
        quotes.add(pair_quote_bin(p))
    rates = {}
    if "usdt" in quotes:
        rates["usdt"] = 1.0
    if "usdc" in quotes:
        v = fetch_rate_symbol_bin("USDCUSDT")
        if v and v > 0:
            rates["usdc"] = v
    if "try" in quotes:
        v = fetch_rate_symbol_bin("TRYUSDT")
        if v and v > 0:
            rates["try"] = 1.0 / v
            with TR_USDT_LOCK:
                globals()['TR_USDT_RATE'] = v
        else:
            v2 = fetch_rate_symbol_bin("USDTTRY")
            if v2 and v2 > 0:
                rates["try"] = 1. 0 / v2 if v2 >= 1.0 else v2
                with TR_USDT_LOCK:
                    globals()['TR_USDT_RATE'] = v2 if v2 >= 1.0 else 1.0 / v2
    if "brl" in quotes:
        v = fetch_rate_symbol_bin("BRLUSDT")
        if v and v > 0:
            rates["brl"] = v
        else:
            v2 = fetch_rate_symbol_bin("USDTBRL")
            if v2 and v2 > 0:
                rates["brl"] = v2 if v2 < 1.0 else 1.0 / v2
    for q in list(quotes):
        if q in rates and rates[q] is not None:
            continue
        if q == "usdt":
            continue
        v = fetch_rate_symbol_bin(q. upper() + "USDT")
        if v and v > 0:
            rates[q] = v
    with conv_lock:
        for k, v in rates.items():
            if v is not None:
                conv_rates[k] = v

def conversion_rate_loop_bin():
    update_conversion_rates_once_bin()
    while _running:
        time.sleep(30)
        update_conversion_rates_once_bin()

def update_tr_usdt_rate_loop():
    global TR_USDT_RATE
    if requests is None:
        return
    while _running:
        try:
            r = requests.get("https://api.binance.com/api/v3/ticker/price?symbol=TRYUSDT", timeout=4)
            if r.status_code == 200:
                price = safe_float(r.json().get("price", 0))
                if price > 0:
                    with TR_USDT_LOCK:
                        TR_USDT_RATE = price
        except:
            pass
        time.sleep(15. 0)

def normalize_combined_bin(obj):
    if isinstance(obj, dict) and "stream" in obj and "data" in obj:
        return obj["stream"], obj["data"]
    return None, obj

def process_msg_obj_bin(origin, obj):
    stream, payload = normalize_combined_bin(obj)
    if stream is None:
        return
    try:
        sym, rest = stream.split("@", 1)
    except:
        return
    now = time.time()
    target_is_perp = origin. startswith("perp")
    target_is_spot = origin.startswith("spot")
    if rest.startswith("aggTrade"):
        try:
            price = safe_float(payload.get("p", payload.get("P", 0)))
            qty = safe_float(payload.get("q", payload.get("Q", 0)))
            is_buyer_maker = payload.get("m", False)
        except:
            return
        side = "SELL" if is_buyer_maker else "BUY"
        amount_quote = price * qty
        tm = time.strftime("%H:%M:%S")
        q = pair_quote_bin(sym)
        with conv_lock:
            conv = conv_rates.get(q, 1.0)
        price_usdt = price * conv
        amount_usdt = amount_quote * conv
        entry = {"time": tm, "ts": now, "side": side, "price": price, "price_usdt": price_usdt, "amount": amount_quote, "amount_usdt": amount_usdt, "qty": qty}
        with data_lock:
            if target_is_perp and sym in perp_takers_bin:
                perp_takers_bin[sym].appendleft(entry)
                perp_last_price_bin[sym] = price_usdt
            if target_is_spot and sym in spot_takers_bin:
                spot_takers_bin[sym].appendleft(entry)
                spot_last_price_bin[sym] = price_usdt
        mark_redraw()

def consumer_loop_bin():
    while _running:
        try:
            origin, raw = msg_queue_bin.get(timeout=1. 0)
        except queue.Empty:
            continue
        try:
            obj = json.loads(raw) if isinstance(raw, str) else json.loads(raw. decode('utf-8', 'replace'))
        except:
            continue
        process_msg_obj_bin(origin, obj)

def enqueue_message_bin(origin, raw_text):
    try:
        msg_queue_bin. put_nowait((origin, raw_text))
    except queue.Full:
        try:
            msg_queue_bin.get_nowait()
            msg_queue_bin.put_nowait((origin, raw_text))
        except:
            pass

def make_on_message_bin(origin_label):
    def _on_message(ws, message):
        if isinstance(message, bytes):
            message = message.decode('utf-8', 'replace')
        enqueue_message_bin(origin_label, message)
    return _on_message

def start_ws_thread_bin(url, label):
    ws = websocket.WebSocketApp(url, on_open=lambda ws: None, on_message=make_on_message_bin(label), on_error=lambda ws, e: None, on_close=lambda ws, c, r: None)
    def _run():
        while _running:
            try:
                ws.run_forever(ping_interval=20, ping_timeout=10)
            except:
                time.sleep(2)
    threading.Thread(target=_run, daemon=True).start()

def build_screen_lines_binance():
    col_pair, col_type, col_last, col_buy, col_sell, col_latest, col_dom = 12, 6, 14, 10, 10, 28, 8
    all_pairs = sorted(set(PERP_PAIRS_BIN + SPOT_PAIRS_BIN))
    ordered = [p for p in PRIORITY_PAIRS_BIN if p in all_pairs] + [p for p in all_pairs if p not in PRIORITY_PAIRS_BIN]
    total_buy_usdt, total_sell_usdt = 0. 0, 0. 0
    lines = [Fore. YELLOW + EXCHANGE_NAME_BIN + Style.RESET_ALL]
    header = "{:<{}} {:<{}} {:>{}} {:>{}} {:>{}}  {:<{}} {:<{}}".format("PAIR", col_pair, "TYPE", col_type, "LAST(USDT)", col_last, "BUY", col_buy, "SELL", col_sell, "LATEST_TAKER", col_latest, "DOM", col_dom)
    sep = "-" * len(header)
    lines.extend([header, sep])
    with data_lock:
        for p in ordered:
            if p in PERP_PAIRS_BIN:
                last = perp_last_price_bin.get(p, 0.0)
                takers = perp_takers_bin.get(p, deque())
                buy, sell = compute_totals_window(takers)
                total_buy_usdt += buy
                total_sell_usdt += sell
                dom_plain, dom_col = dominance_colored_plain(takers)
                latest_short = latest_taker_short(takers, col_latest)
                lines.append("{:<{}} {:<{}} {:>{}. 6f} {:>{}. 1f} {:>{}.1f}  {} {}".format(p. upper(), col_pair, "PERP", col_type, last, col_last, buy, col_buy, sell, col_sell, latest_short, pad_visible(dom_col, col_dom)))
            if p in SPOT_PAIRS_BIN:
                last = spot_last_price_bin.get(p, 0. 0)
                takers = spot_takers_bin.get(p, deque())
                buy, sell = compute_totals_window(takers)
                total_buy_usdt += buy
                total_sell_usdt += sell
                dom_plain, dom_col = dominance_colored_plain(takers)
                latest_short = latest_taker_short(takers, col_latest)
                lines.append("{:<{}} {:<{}} {:>{}.6f} {:>{}.1f} {:>{}. 1f}  {} {}".format(p.upper(), col_pair, "SPOT", col_type, last, col_last, buy, col_buy, sell, col_sell, latest_short, pad_visible(dom_col, col_dom)))
    dom_tot = Fore.GREEN + "BUY" + Style.RESET_ALL if total_buy_usdt > total_sell_usdt else (Fore.RED + "SELL" + Style.RESET_ALL if total_sell_usdt > total_buy_usdt else "NEUTRAL")
    lines.extend([sep, "{:<{}} {:<{}} {:>{}} {:>{}. 1f} {:>{}. 1f}  {:<{}} {}".format("TOPLAM", col_pair, "", col_type, "", col_last, total_buy_usdt, col_buy, total_sell_usdt, col_sell, "", col_latest, pad_visible(dom_tot, col_dom)), ""])
    return lines

EXCHANGE_NAME_MXC = "MEXC"
PERP_PAIRS_MXC = ["enausdt", "enausdc"]
SPOT_PAIRS_MXC = ["enausdt", "enausdc"]
perp_takers_mxc = {p: deque(maxlen=MAX_TAKER_MXC) for p in PERP_PAIRS_MXC}
spot_takers_mxc = {p: deque(maxlen=MAX_TAKER_MXC) for p in SPOT_PAIRS_MXC}
perp_last_price_mxc = {p: 0. 0 for p in PERP_PAIRS_MXC}
spot_last_price_mxc = {p: 0.0 for p in SPOT_PAIRS_MXC}

def fetch_mexc_spot_trades(symbol_up):
    if requests is None:
        return None
    for url in ["https://api.mexc.com/api/v3/trades? symbol={}".format(symbol_up), "https://www.mexc.com/open/api/v2/market/trades?symbol={}".format(symbol_up)]:
        try:
            r = requests.get(url, timeout=4)
            if r.status_code == 200:
                j = r.json()
                if isinstance(j, list):
                    return j
                if isinstance(j, dict) and isinstance(j.get("data"), list):
                    return j["data"]
        except:
            pass
    return None

def rest_spot_loop_mxc():
    if requests is None:
        return
    seen = {s. upper(): set() for s in SPOT_PAIRS_MXC}
    while _running:
        for p in SPOT_PAIRS_MXC:
            trades = fetch_mexc_spot_trades(p. upper())
            if not trades:
                continue
            for t in trades[::-1]:
                try:
                    uid_val = "{}:{}:{}".format(t. get('time', ''), t.get('price', ''), t. get('qty', ''))
                except:
                    continue
                if uid_val in seen[p.upper()]:
                    continue
                seen[p. upper()].add(uid_val)
                try:
                    price = safe_float(t.get("price", 0))
                    qty = safe_float(t.get("qty", t.get("size", t.get("volume", 0))))
                    side_raw = t.get("side", t.get("isBuyerMaker", ""))
                    side = "SELL" if side_raw is True or str(side_raw). lower(). startswith("s") else "BUY"
                except:
                    continue
                ent = {"time": time.strftime("%H:%M:%S"), "ts": time.time(), "side": side, "price": price, "qty": qty, "amount": price * qty, "amount_usdt": price * qty}
                with data_lock:
                    spot_takers_mxc[p]. appendleft(ent)
                    spot_last_price_mxc[p] = price
                mark_redraw()
        time.sleep(1. 5)

def rest_perp_loop_mxc():
    if requests is None:
        return
    mapping = {"enausdt": "ENA_USDT", "enausdc": "ENA_USDC"}
    seen = {p: set() for p in PERP_PAIRS_MXC}
    while _running:
        for p in PERP_PAIRS_MXC:
            contract = mapping.get(p)
            if not contract:
                continue
            try:
                r = requests.get("https://contract.mexc.com/api/v1/contract/deals/{}".format(contract), timeout=4)
                if r. status_code != 200:
                    continue
                trades = r.json(). get("data", [])
            except:
                continue
            for t in trades[::-1]:
                try:
                    uid_val = "{}:{}:{}".format(t.get('t', ''), t. get('p', ''), t.get('v', ''))
                except:
                    continue
                if uid_val in seen[p]:
                    continue
                seen[p].add(uid_val)
                try:
                    price = safe_float(t.get("p", 0))
                    qty = safe_float(t.get("v", 0))
                    side = "BUY" if t.get("T") == 1 else "SELL"
                except:
                    continue
                ent = {"time": time.strftime("%H:%M:%S"), "ts": time.time(), "side": side, "price": price, "qty": qty, "amount": price * qty, "amount_usdt": price * qty}
                with data_lock:
                    perp_takers_mxc[p].appendleft(ent)
                    perp_last_price_mxc[p] = price
                mark_redraw()
        time. sleep(1.5)

def build_screen_lines_mexc():
    col_pair, col_type, col_last, col_buy, col_sell, col_latest, col_dom = 12, 8, 14, 10, 10, 28, 8
    total_buy, total_sell = 0.0, 0.0
    lines = [Fore.YELLOW + EXCHANGE_NAME_MXC + Style. RESET_ALL]
    header = "{:<{}} {:<{}} {:>{}} {:>{}} {:>{}}  {:<{}} {:<{}}".format("PAIR", col_pair, "TYPE", col_type, "LAST(USDT)", col_last, "BUY", col_buy, "SELL", col_sell, "LATEST_TAKER", col_latest, "DOM", col_dom)
    lines.extend([header, "-" * len(header)])
    with data_lock:
        for p in PERP_PAIRS_MXC:
            for mtype, tdict, ldict in [("PERP", perp_takers_mxc, perp_last_price_mxc), ("SPOT", spot_takers_mxc, spot_last_price_mxc)]:
                takers = tdict.get(p, deque())
                last = ldict.get(p, 0.0)
                buy, sell = compute_totals_window(takers)
                total_buy += buy
                total_sell += sell
                dom_plain, dom_col = dominance_colored_plain(takers)
                latest_short = latest_taker_short(takers, col_latest)
                lines.append("{:<{}} {:<{}} {:>{}.6f} {:>{}. 1f} {:>{}.1f}  {} {}".format(p.upper(), col_pair, mtype, col_type, last, col_last, buy, col_buy, sell, col_sell, latest_short, pad_visible(dom_col, col_dom)))
    dom_tot = Fore.GREEN + "BUY" + Style. RESET_ALL if total_buy > total_sell else (Fore.RED + "SELL" + Style. RESET_ALL if total_sell > total_buy else "NEUTRAL")
    lines.extend(["-" * len(header), "{:<{}} {:<{}} {:>{}} {:>{}.1f} {:>{}.1f}  {:<{}} {}".format("TOPLAM", col_pair, "", col_type, "", col_last, total_buy, col_buy, total_sell, col_sell, "", col_latest, pad_visible(dom_tot, col_dom)), ""])
    return lines

EXCHANGE_NAME_BINTR = "BINANCE TR"
SPOT_PAIRS_BINTR = ["enatry"]
spot_takers_bintr = {p: deque(maxlen=MAX_TAKER_BINTR) for p in SPOT_PAIRS_BINTR}
spot_last_price_bintr = {p: 0.0 for p in SPOT_PAIRS_BINTR}

def rest_spot_loop_bintr():
    if requests is None:
        return
    seen = {s. upper(): set() for s in SPOT_PAIRS_BINTR}
    while _running:
        for p in SPOT_PAIRS_BINTR:
            try:
                r = requests.get("https://api.binance.me/api/v3/trades?symbol={}".format(p. upper()), timeout=4)
                if r.status_code != 200:
                    continue
                trades = r.json()
            except:
                continue
            with conv_lock:
                conv_try = conv_rates.get("try", None)
            for t in trades[::-1]:
                try:
                    uid_val = "{}:{}:{}". format(t.get('id', ''), t. get('time', ''), t. get('price', ''))
                except:
                    continue
                if uid_val in seen[p.upper()]:
                    continue
                seen[p. upper()].add(uid_val)
                try:
                    price_try = safe_float(t.get("price", 0))
                    qty = safe_float(t.get("qty", 0))
                    side = "SELL" if t. get("isBuyerMaker") else "BUY"
                except:
                    continue
                amount_try = price_try * qty
                if conv_try and conv_try > 0:
                    price_usdt = price_try * conv_try
                    amount_usdt = amount_try * conv_try
                else:
                    with TR_USDT_LOCK:
                        tr = TR_USDT_RATE or 1.0
                    price_usdt = price_try / tr if tr > 0 else 0
                    amount_usdt = amount_try / tr if tr > 0 else 0
                ent = {"time": time.strftime("%H:%M:%S"), "ts": time. time(), "side": side, "price": price_try, "price_usdt": price_usdt, "qty": qty, "amount": amount_try, "amount_usdt": amount_usdt}
                with data_lock:
                    spot_takers_bintr[p]. appendleft(ent)
                    spot_last_price_bintr[p] = price_usdt
                mark_redraw()
        time.sleep(1.5)

def build_screen_lines_binance_tr():
    col_pair, col_type, col_last, col_buy, col_sell, col_latest, col_dom = 12, 8, 14, 12, 12, 28, 8
    total_buy, total_sell = 0.0, 0.0
    lines = [Fore.YELLOW + EXCHANGE_NAME_BINTR + Style. RESET_ALL]
    header = "{:<{}} {:<{}} {:>{}} {:>{}} {:>{}}  {:<{}} {:<{}}".format("PAIR", col_pair, "TYPE", col_type, "LAST(USDT)", col_last, "BUY", col_buy, "SELL", col_sell, "LATEST_TAKER", col_latest, "DOM", col_dom)
    lines.extend([header, "-" * len(header)])
    with data_lock:
        for p in SPOT_PAIRS_BINTR:
            takers = spot_takers_bintr. get(p, deque())
            last = spot_last_price_bintr. get(p, 0.0)
            buy, sell = compute_totals_window(takers)
            total_buy += buy
            total_sell += sell
            dom_plain, dom_col = dominance_colored_plain(takers)
            latest_short = latest_taker_short(takers, col_latest)
            lines.append("{:<{}} {:<{}} {:>{}. 6f} {:>{}.1f} {:>{}.1f}  {} {}".format("ENA/TRY", col_pair, "SPOT", col_type, last, col_last, buy, col_buy, sell, col_sell, latest_short, pad_visible(dom_col, col_dom)))
    dom_tot = Fore. GREEN + "BUY" + Style. RESET_ALL if total_buy > total_sell else (Fore.RED + "SELL" + Style.RESET_ALL if total_sell > total_buy else "NEUTRAL")
    lines.extend(["-" * len(header), "{:<{}} {:<{}} {:>{}} {:>{}. 1f} {:>{}.1f}  {:<{}} {}".format("TOPLAM", col_pair, "", col_type, "", col_last, total_buy, col_buy, total_sell, col_sell, "", col_latest, pad_visible(dom_tot, col_dom)), ""])
    return lines

EXCHANGE_NAME_OKX = "OKX"
OKX_INSTRUMENTS = ["ENA-USDT", "ENA-USDC", "ENA-USDT-SWAP"]
PAIR_KEYS_OKX = {"ENA-USDT": "enausdt_spot", "ENA-USDC": "enausdc_spot", "ENA-USDT-SWAP": "enausdt_perp"}
takers_okx = {k: deque(maxlen=MAX_TAKER_OKX) for k in PAIR_KEYS_OKX. values()}
last_price_okx = {k: 0.0 for k in PAIR_KEYS_OKX.values()}
SIZE_MULTIPLIER_OKX = {}
size_mult_lock = threading.Lock()

def fetch_okx_ticker_last(inst_id):
    if requests is None:
        return None
    try:
        r = requests.get("https://www.okx.com/api/v5/market/ticker?instId={}".format(inst_id), timeout=3)
        if r.status_code == 200:
            data = r.json(). get("data", [])
            if data:
                return safe_float(data[0].get("last"))
    except:
        pass
    return None

def update_okx_size_multipliers():
    if requests is None:
        return
    try:
        r = requests.get("https://www.okx.com/api/v5/public/instruments? instType=SWAP", timeout=6)
        if r.status_code == 200:
            for it in r.json(). get("data", []):
                inst = it.get("instId")
                ctVal = it.get("ctVal")
                if inst and ctVal:
                    try:
                        mult = float(ctVal)
                        last = fetch_okx_ticker_last(inst)
                        if last and last > 0:
                            mult = mult / last
                        with size_mult_lock:
                            SIZE_MULTIPLIER_OKX[inst] = mult
                    except:
                        pass
    except:
        pass

def okx_size_multiplier_loop():
    update_okx_size_multipliers()
    while _running:
        time.sleep(30)
        update_okx_size_multipliers()

def on_message_okx(ws, message):
    try:
        obj = json.loads(message)
    except:
        return
    if "data" not in obj:
        return
    for t in obj. get("data", []):
        try:
            inst = t.get("instId")
            if inst not in PAIR_KEYS_OKX:
                continue
            key = PAIR_KEYS_OKX[inst]
            price = safe_float(t.get("px", 0))
            size = safe_float(t.get("sz", 0))
            with size_mult_lock:
                mult = SIZE_MULTIPLIER_OKX.get(inst, 1.0)
            size *= mult
            side = "BUY" if t.get("side", "").lower() == "buy" else "SELL"
            ts_ms = int(t. get("ts", 0))
            tm = time.strftime("%H:%M:%S", time.localtime(ts_ms / 1000)) if ts_ms > 0 else time.strftime("%H:%M:%S")
            amount_usdt = price * size
        except:
            continue
        ent = {"time": tm, "ts": time.time(), "side": side, "price": price, "qty": size, "amount_usdt": amount_usdt}
        with data_lock:
            takers_okx[key]. appendleft(ent)
            last_price_okx[key] = price
        mark_redraw()

def ws_loop_okx():
    while _running:
        ws = websocket.WebSocketApp("wss://ws. okx.com:8443/ws/v5/public",
            on_open=lambda ws: ws.send(json.dumps({"op": "subscribe", "args": [{"channel": "trades", "instId": i} for i in OKX_INSTRUMENTS]})),
            on_message=on_message_okx, on_error=lambda ws, e: None, on_close=lambda ws, c, r: None)
        try:
            ws. run_forever(ping_interval=20, ping_timeout=10)
        except:
            pass
        time.sleep(2)

def build_screen_lines_okx():
    col_pair, col_type, col_last, col_buy, col_sell, col_latest, col_dom = 12, 8, 14, 10, 10, 28, 8
    ordered = [("ENA-USDT", "SPOT", "enausdt_spot"), ("ENA-USDT-SWAP", "PERP", "enausdt_perp"), ("ENA-USDC", "SPOT", "enausdc_spot")]
    total_buy, total_sell = 0.0, 0.0
    lines = [Fore.YELLOW + EXCHANGE_NAME_OKX + Style.RESET_ALL]
    header = "{:<{}} {:<{}} {:>{}} {:>{}} {:>{}}  {:<{}} {:<{}}".format("PAIR", col_pair, "TYPE", col_type, "LAST(USDT)", col_last, "BUY", col_buy, "SELL", col_sell, "LATEST_TAKER", col_latest, "DOM", col_dom)
    lines. extend([header, "-" * len(header)])
    with data_lock:
        for disp, mtype, key in ordered:
            takers = list(takers_okx.get(key, []))
            last = last_price_okx.get(key, 0.0)
            buy, sell = compute_totals_window(takers)
            total_buy += buy
            total_sell += sell
            dom_plain, dom_col = dominance_colored_plain(takers)
            latest_short = latest_taker_short(takers, col_latest)
            lines.append("{:<{}} {:<{}} {:>{}.6f} {:>{}.1f} {:>{}.1f}  {} {}". format(disp, col_pair, mtype, col_type, last, col_last, buy, col_buy, sell, col_sell, latest_short, pad_visible(dom_col, col_dom)))
    dom_tot = Fore.GREEN + "BUY" + Style. RESET_ALL if total_buy > total_sell else (Fore.RED + "SELL" + Style. RESET_ALL if total_sell > total_buy else "NEUTRAL")
    lines.extend(["-" * len(header), "{:<{}} {:<{}} {:>{}} {:>{}.1f} {:>{}. 1f}  {:<{}} {}". format("TOPLAM", col_pair, "", col_type, "", col_last, total_buy, col_buy, total_sell, col_sell, "", col_latest, pad_visible(dom_tot, col_dom)), ""])
    return lines

EXCHANGE_NAME_BYT = "BYBIT"
PERP_PAIRS_BYT = ["enausdt", "enausdc"]
SPOT_PAIRS_BYT = ["enausdt", "enausdc"]
perp_takers_byt = {p: deque(maxlen=MAX_TAKER_BYT) for p in PERP_PAIRS_BYT}
spot_takers_byt = {p: deque(maxlen=MAX_TAKER_BYT) for p in SPOT_PAIRS_BYT}
perp_last_price_byt = {p: 0.0 for p in PERP_PAIRS_BYT}
spot_last_price_byt = {p: 0.0 for p in SPOT_PAIRS_BYT}

def fetch_bybit_trades(url):
    if requests is None:
        return None
    try:
        r = requests. get(url, timeout=4)
        if r.status_code == 200:
            return r.json(). get("result", {}).get("list", [])
    except:
        pass
    return None

def rest_spot_loop_byt():
    if requests is None:
        return
    seen = {p: set() for p in SPOT_PAIRS_BYT}
    while _running:
        for p in SPOT_PAIRS_BYT:
            trades = fetch_bybit_trades("https://api.bybit. com/v5/market/recent-trade? category=spot&symbol={}".format(p. upper()))
            if not trades:
                continue
            for t in trades[::-1]:
                uid_val = "{}:{}". format(t.get('execId', ''), t.get('time', ''))
                if uid_val in seen[p]:
                    continue
                seen[p]. add(uid_val)
                try:
                    price = safe_float(t.get("price", 0))
                    qty = safe_float(t.get("size", 0))
                    side = "BUY" if str(t.get("side", "")).lower(). startswith("b") else "SELL"
                except:
                    continue
                ent = {"time": time.strftime("%H:%M:%S"), "ts": time. time(), "side": side, "price": price, "qty": qty, "amount": price * qty, "amount_usdt": price * qty}
                with data_lock:
                    spot_takers_byt[p].appendleft(ent)
                    spot_last_price_byt[p] = price
                mark_redraw()
        time.sleep(1. 5)

def rest_perp_loop_byt():
    if requests is None:
        return
    seen = {p: set() for p in PERP_PAIRS_BYT}
    while _running:
        for p in PERP_PAIRS_BYT:
            trades = fetch_bybit_trades("https://api.bybit. com/v5/market/recent-trade?category=linear&symbol={}". format(p.upper()))
            if not trades:
                continue
            for t in trades[::-1]:
                uid_val = "{}:{}". format(t.get('execId', ''), t.get('time', ''))
                if uid_val in seen[p]:
                    continue
                seen[p]. add(uid_val)
                try:
                    price = safe_float(t.get("price", 0))
                    qty = safe_float(t.get("size", 0))
                    side = "BUY" if str(t.get("side", "")).lower().startswith("b") else "SELL"
                except:
                    continue
                ent = {"time": time.strftime("%H:%M:%S"), "ts": time.time(), "side": side, "price": price, "qty": qty, "amount": price * qty, "amount_usdt": price * qty}
                with data_lock:
                    perp_takers_byt[p].appendleft(ent)
                    perp_last_price_byt[p] = price
                mark_redraw()
        time.sleep(1. 5)

def build_screen_lines_bybit():
    col_pair, col_type, col_last, col_buy, col_sell, col_latest, col_dom = 12, 8, 14, 10, 10, 28, 8
    total_buy, total_sell = 0. 0, 0. 0
    lines = [Fore. YELLOW + EXCHANGE_NAME_BYT + Style.RESET_ALL]
    header = "{:<{}} {:<{}} {:>{}} {:>{}} {:>{}}  {:<{}} {:<{}}".format("PAIR", col_pair, "TYPE", col_type, "LAST(USDT)", col_last, "BUY", col_buy, "SELL", col_sell, "LATEST_TAKER", col_latest, "DOM", col_dom)
    lines.extend([header, "-" * len(header)])
    with data_lock:
        for p in PERP_PAIRS_BYT:
            for mtype, tdict, ldict in [("PERP", perp_takers_byt, perp_last_price_byt), ("SPOT", spot_takers_byt, spot_last_price_byt)]:
                takers = tdict.get(p, deque())
                last = ldict.get(p, 0.0)
                buy, sell = compute_totals_window(takers)
                total_buy += buy
                total_sell += sell
                dom_plain, dom_col = dominance_colored_plain(takers)
                latest_short = latest_taker_short(takers, col_latest)
                lines.append("{:<{}} {:<{}} {:>{}.6f} {:>{}.1f} {:>{}.1f}  {} {}". format(p. upper(), col_pair, mtype, col_type, last, col_last, buy, col_buy, sell, col_sell, latest_short, pad_visible(dom_col, col_dom)))
    dom_tot = Fore.GREEN + "BUY" + Style.RESET_ALL if total_buy > total_sell else (Fore.RED + "SELL" + Style.RESET_ALL if total_sell > total_buy else "NEUTRAL")
    lines.extend(["-" * len(header), "{:<{}} {:<{}} {:>{}} {:>{}.1f} {:>{}.1f}  {:<{}} {}".format("TOPLAM", col_pair, "", col_type, "", col_last, total_buy, col_buy, total_sell, col_sell, "", col_latest, pad_visible(dom_tot, col_dom)), ""])
    return lines

EXCHANGE_NAME_CB = "COINBASE"
CB_PRODUCT_ID = "ENA-USD"
cb_takers = deque(maxlen=MAX_TAKER_CB)
cb_last_price = 0.0

def cb_on_message(ws, message):
    global cb_last_price
    try:
        obj = json. loads(message)
    except:
        return
    if obj.get("type") != "match" or obj.get("product_id") != CB_PRODUCT_ID:
        return
    try:
        price = safe_float(obj["price"])
        size = safe_float(obj["size"])
        side = "SELL" if obj. get("side", "").lower() == "buy" else "BUY"
        tm = time.strftime("%H:%M:%S")
    except:
        return
    ent = {"time": tm, "ts": time.time(), "side": side, "price": price, "qty": size, "amount_usdt": price * size}
    with data_lock:
        cb_last_price = price
        cb_takers.appendleft(ent)
    mark_redraw()

def cb_ws_loop():
    while _running:
        ws = websocket.WebSocketApp("wss://ws-feed.exchange.coinbase.com",
            on_open=lambda ws: ws.send(json. dumps({"type": "subscribe", "channels": [{"name": "matches", "product_ids": [CB_PRODUCT_ID]}]})),
            on_message=cb_on_message, on_error=lambda ws, e: None, on_close=lambda ws, c, r: None)
        try:
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except:
            pass
        time.sleep(2)

def build_screen_lines_cb():
    col_pair, col_type, col_last, col_buy, col_sell, col_latest, col_dom = 12, 8, 14, 12, 12, 28, 8
    lines = [Fore. YELLOW + EXCHANGE_NAME_CB + Style.RESET_ALL]
    header = "{:<{}} {:<{}} {:>{}} {:>{}} {:>{}}  {:<{}} {:<{}}".format("PAIR", col_pair, "TYPE", col_type, "LAST(USDT)", col_last, "BUY", col_buy, "SELL", col_sell, "LATEST_TAKER", col_latest, "DOM", col_dom)
    lines.extend([header, "-" * len(header)])
    with data_lock:
        takers = list(cb_takers)
        last = cb_last_price
    buy, sell = compute_totals_window(takers)
    dom_plain, dom_col = dominance_colored_plain(takers)
    latest_short = latest_taker_short(takers, col_latest)
    lines.append("{:<{}} {:<{}} {:>{}.6f} {:>{}. 1f} {:>{}.1f}  {} {}".format(CB_PRODUCT_ID, col_pair, "SPOT", col_type, last, col_last, buy, col_buy, sell, col_sell, latest_short, pad_visible(dom_col, col_dom)))
    dom_tot = Fore.GREEN + "BUY" + Style.RESET_ALL if buy > sell else (Fore.RED + "SELL" + Style. RESET_ALL if sell > buy else "NEUTRAL")
    lines.extend(["-" * len(header), "{:<{}} {:<{}} {:>{}} {:>{}. 1f} {:>{}.1f}  {:<{}} {}".format("TOPLAM", col_pair, "", col_type, "", col_last, buy, col_buy, sell, col_sell, "", col_latest, pad_visible(dom_tot, col_dom)), ""])
    return lines

EXCHANGE_NAME_UPBIT = "UPBIT"
UPBIT_WS_URL = "wss://api.upbit.com/websocket/v1"
upbit_codes = []
upbit_takers = {}
upbit_last_price = {}
conv_rates_upbit = {}
conv_lock_upbit = threading. Lock()

def get_conv_upbit(quote):
    with conv_lock_upbit:
        return conv_rates_upbit.get(quote. lower(), 1.0) if quote else 1.0

def update_upbit_conv_rates(quotes):
    rates = {}
    for q in quotes:
        ql = q.lower()
        if ql == "usdt":
            rates[ql] = 1.0
            continue
        v = fetch_rate_symbol_bin(q. upper() + "USDT")
        if v and v > 0:
            rates[ql] = v
        else:
            try:
                r = requests.get("https://api.coingecko.com/api/v3/simple/price? ids=tether&vs_currencies={}".format(ql), timeout=6)
                if r.status_code == 200:
                    val = r.json(). get("tether", {}).get(ql, 0)
                    if val > 0:
                        rates[ql] = 1.0 / val
            except:
                pass
        rates. setdefault(ql, 1. 0)
    with conv_lock_upbit:
        conv_rates_upbit. update(rates)

def upbit_conv_loop():
    while _running:
        quotes = set(code. split('-')[0]. upper() for code in upbit_codes if '-' in code)
        if quotes:
            update_upbit_conv_rates(quotes)
        time.sleep(30. 0)

def detect_ena_markets_upbit():
    if requests is None:
        return []
    try:
        r = requests. get("https://api.upbit.com/v1/market/all", timeout=6)
        if r.status_code == 200:
            return list(set(it.get("market", "").upper() for it in r.json() if "ENA" in it. get("market", ""). upper()))
    except:
        pass
    return []

def handle_upbit_trade(obj):
    if isinstance(obj, list):
        for o in obj:
            handle_upbit_trade(o)
        return
    if obj.get("type", obj.get("ty", "")). lower() != "trade":
        return
    code = (obj.get("market") or obj.get("code") or "").upper()
    if not code:
        return
    try:
        price = safe_float(obj.get("trade_price") or obj.get("tradePrice") or obj.get("price") or 0)
        qty = safe_float(obj.get("trade_volume") or obj.get("tradeVolume") or obj.get("volume") or 0)
        ask_bid = (obj.get("ask_bid") or obj.get("side") or "").upper()
        side = "SELL" if ask_bid in ("ASK", "SELL") else "BUY"
    except:
        return
    quote = code.split('-')[0] if '-' in code else "USDT"
    conv = get_conv_upbit(quote)
    price_usdt = price * conv
    amount_usdt = price * qty * conv
    ent = {"time": time.strftime("%H:%M:%S"), "ts": time.time(), "side": side, "price": price, "price_usdt": price_usdt, "qty": qty, "amount": price * qty, "amount_usdt": amount_usdt}
    with data_lock:
        if code not in upbit_takers:
            upbit_takers[code] = deque(maxlen=MAX_TAKER_UPBIT)
            upbit_last_price[code] = 0.0
        upbit_takers[code].appendleft(ent)
        upbit_last_price[code] = price_usdt
    mark_redraw()

def upbit_ws_loop():
    while _running:
        if not upbit_codes:
            time. sleep(2)
            continue
        ws = websocket.WebSocketApp(UPBIT_WS_URL,
            on_open=lambda ws: ws. send(json.dumps([{"ticket": "upbit-" + uid(6)}, {"type": "trade", "codes": upbit_codes}])),
            on_message=lambda ws, msg: handle_upbit_trade(json.loads(msg) if isinstance(msg, str) else json.loads(msg. decode('utf-8', 'replace'))),
            on_error=lambda ws, e: None, on_close=lambda ws, c, r: None)
        try:
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except:
            pass
        time.sleep(2)

def build_screen_lines_upbit():
    col_pair, col_type, col_last, col_buy, col_sell, col_latest, col_dom = 12, 8, 14, 12, 12, 28, 8
    total_buy, total_sell = 0. 0, 0. 0
    lines = [Fore. YELLOW + EXCHANGE_NAME_UPBIT + " (KRW->USDT)" + Style.RESET_ALL]
    header = "{:<{}} {:<{}} {:>{}} {:>{}} {:>{}}  {:<{}} {:<{}}".format("PAIR", col_pair, "TYPE", col_type, "LAST(USDT)", col_last, "BUY", col_buy, "SELL", col_sell, "LATEST_TAKER", col_latest, "DOM", col_dom)
    lines.extend([header, "-" * len(header)])
    with data_lock:
        for code in upbit_codes:
            takers = list(upbit_takers.get(code, []))
            last = upbit_last_price.get(code, 0.0)
            buy, sell = compute_totals_window(takers)
            total_buy += buy
            total_sell += sell
            dom_plain, dom_col = dominance_colored_plain(takers)
            latest_short = latest_taker_short(takers, col_latest)
            lines. append("{:<{}} {:<{}} {:>{}.6f} {:>{}.1f} {:>{}.1f}  {} {}".format(code, col_pair, "SPOT", col_type, last, col_last, buy, col_buy, sell, col_sell, latest_short, pad_visible(dom_col, col_dom)))
    dom_tot = Fore. GREEN + "BUY" + Style. RESET_ALL if total_buy > total_sell else (Fore.RED + "SELL" + Style.RESET_ALL if total_sell > total_buy else "NEUTRAL")
    lines.extend(["-" * len(header), "{:<{}} {:<{}} {:>{}} {:>{}. 1f} {:>{}.1f}  {:<{}} {}".format("TOPLAM", col_pair, "", col_type, "", col_last, total_buy, col_buy, total_sell, col_sell, "", col_latest, pad_visible(dom_tot, col_dom)), ""])
    return lines

def render_loop():
    global _needs_redraw
    try:
        sys.stdout.write("\033[? 25l")
        sys.stdout. flush()
    except:
        pass
    try:
        while _running:
            if _needs_redraw:
                all_lines = build_screen_lines_binance() + build_screen_lines_binance_tr() + build_screen_lines_mexc() + build_screen_lines_bybit() + build_screen_lines_okx() + build_screen_lines_cb() + build_screen_lines_upbit()
                out = "\033[H\033[J" + "\n".join(all_lines) + "\n" if USE_ANSI_CLEAR else "\n".join(all_lines) + "\n"
                print(out, end="", flush=True)
                with data_lock:
                    _needs_redraw = False
            time.sleep(RENDER_INTERVAL)
    finally:
        try:
            sys.stdout.write("\033[?25h")
            sys.stdout. flush()
        except:
            pass

if __name__ == "__main__":
    websocket.enableTrace(False)
    print("Detecting Upbit ENA markets...")
    upbit_codes = detect_ena_markets_upbit()
    if upbit_codes:
        print("Found: {}".format(upbit_codes))
        for code in upbit_codes:
            upbit_takers[code] = deque(maxlen=MAX_TAKER_UPBIT)
            upbit_last_price[code] = 0.0
    else:
        print("No Upbit ENA markets found.")
    
    if requests:
        threading.Thread(target=conversion_rate_loop_bin, daemon=True). start()
        threading.Thread(target=update_tr_usdt_rate_loop, daemon=True). start()
        threading.Thread(target=okx_size_multiplier_loop, daemon=True).start()
        if upbit_codes:
            threading. Thread(target=upbit_conv_loop, daemon=True). start()
    
    threading.Thread(target=consumer_loop_bin, daemon=True).start()
    start_ws_thread_bin(perp_stream_bin, "perp_combined")
    start_ws_thread_bin(spot_stream_bin, "spot_combined")
    threading.Thread(target=rest_spot_loop_mxc, daemon=True).start()
    threading.Thread(target=rest_perp_loop_mxc, daemon=True).start()
    threading.Thread(target=rest_spot_loop_byt, daemon=True).start()
    threading.Thread(target=rest_perp_loop_byt, daemon=True). start()
    threading.Thread(target=rest_spot_loop_bintr, daemon=True). start()
    threading.Thread(target=ws_loop_okx, daemon=True).start()
    threading.Thread(target=cb_ws_loop, daemon=True).start()
    threading. Thread(target=upbit_ws_loop, daemon=True). start()
    threading.Thread(target=render_loop, daemon=True).start()
    
    print("Starting...  Press Ctrl+C to exit.")
    time.sleep(1)
    try:
        while True:
            time. sleep(1)
    except KeyboardInterrupt:
        _running = False
        print("\nExiting...")
