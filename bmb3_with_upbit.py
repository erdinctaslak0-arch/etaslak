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
WINDOW_SECONDS = 10.0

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
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(n))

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
    total_buy = 0.0
    total_sell = 0.0
    for t in takers:
        ts = safe_float(t.get("ts"))
        amt = safe_float(t.get("amount_usdt", t.get("amount", 0.0)))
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
        return "none".ljust(width)
    t = takers[0]
    amt = safe_float(t.get("amount_usdt", t.get("amount", 0.0)))
    price_display = safe_float(t.get("price_usdt", t.get("price", 0.0)))
    s = f"{t['time']} | {price_display:.6f} | {amt:.1f}"
    if len(s) > width:
        s = s[:width-3] + "..."
    return s.ljust(width)

EXCHANGE_NAME_BIN = "BINANCE"
PERP_PAIRS_BIN = ["enausdt", "enausdc"]
SPOT_PAIRS_BIN = ["enausdt", "enausdc", "enabtc", "enabnb", "enatry", "enabrl", "enafdusd"]
PRIORITY_PAIRS_BIN = ["enausdt", "enausdc"]

def build_combined_stream_url_bin(base, pairs):
    streams = [f"{p}@aggTrade" for p in pairs]
    return base + "/".join(streams)

perp_stream_bin = build_combined_stream_url_bin("wss://fstream.binance.com/stream?streams=", PERP_PAIRS_BIN)
spot_stream_bin = build_combined_stream_url_bin("wss://stream.binance.com:9443/stream?streams=", SPOT_PAIRS_BIN)

perp_takers_bin = {p: deque(maxlen=MAX_TAKER_BIN) for p in PERP_PAIRS_BIN}
perp_last_price_bin = {p: 0.0 for p in PERP_PAIRS_BIN}
spot_takers_bin = {p: deque(maxlen=MAX_TAKER_BIN) for p in SPOT_PAIRS_BIN}
spot_last_price_bin = {p: 0.0 for p in SPOT_PAIRS_BIN}
msg_queue_bin = queue.Queue(maxsize=5000)

def pair_quote_bin(pair):
    return pair[3:].lower() if pair.startswith("ena") else pair.lower()

def fetch_rate_symbol_bin(symbol):
    if requests is None:
        return None
    try:
        r = requests.get(f"https://api.binance.com/api/v3/ticker/price?symbol={symbol}", timeout=4)
        if r.status_code == 200:
            return safe_float(r.json().get("price", 0))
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
                rates["try"] = 1.0 / v2 if v2 >= 1.0 else v2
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
        v = fetch_rate_symbol_bin(q.upper() + "USDT")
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
        time.sleep(15.0)

...

# (rest of your code)

if __name__ == "__main__":
    websocket.enableTrace(False)
    print("Detecting Upbit ENA markets...")
    upbit_codes = detect_ena_markets_upbit()
    if upbit_codes:
        print(f"Found: {upbit_codes}")
        for code in upbit_codes:
            upbit_takers[code] = deque(maxlen=MAX_TAKER_UPBIT)
            upbit_last_price[code] = 0.0
    else:
        print("No Upbit ENA markets found.")
    
    if requests:
        threading.Thread(target=conversion_rate_loop_bin, daemon=True).start()
        threading.Thread(target=update_tr_usdt_rate_loop, daemon=True).start()
        threading.Thread(target=okx_size_multiplier_loop, daemon=True).start()
        if upbit_codes:
            threading.Thread(target=upbit_conv_loop, daemon=True).start()
    
    threading.Thread(target=consumer_loop_bin, daemon=True).start()
    start_ws_thread_bin(perp_stream_bin, "perp_combined")
    start_ws_thread_bin(spot_stream_bin, "spot_combined")
    threading.Thread(target=rest_spot_loop_mxc, daemon=True).start()
    threading.Thread(target=rest_perp_loop_mxc, daemon=True).start()
    threading.Thread(target=rest_spot_loop_byt, daemon=True).start()
    threading.Thread(target=rest_perp_loop_byt, daemon=True).start()
    threading.Thread(target=rest_spot_loop_bintr, daemon=True).start()
    threading.Thread(target=ws_loop_okx, daemon=True).start()
    threading.Thread(target=cb_ws_loop, daemon=True).start()
    threading.Thread(target=upbit_ws_loop, daemon=True).start()
    threading.Thread(target=render_loop, daemon=True).start()
    
    print("Starting... Press Ctrl+C to exit.")
    time.sleep(1)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        _running = False
        print("\nExiting...")