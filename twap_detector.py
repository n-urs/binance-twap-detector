#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Binance TWAP Detector  (Stage 2: Mode A + B-fast / B-short / B-long FFT detectors)

Mode A (strict):  same-side, near-same-quantity (configurable size tolerance %),
                  equally-spaced runs (median-anchored interval).
Mode B-fast:      30 s window, 50 ms bucket, FFT pass every 2 s, SNR >= 10.
                  Detects sub-second TWAPs (0.2 .. 10 Hz). No persistence.
Mode B-short:     5 min window, 200 ms bucket, FFT pass every 5 s, SNR >= 8.
                  0.05 .. 5 Hz (clipped to Nyquist by rfft). No persistence.
Mode B-long:      30 min window, 200 ms bucket, FFT pass every 30 s, SNR >= 4.
                  Same band as B-short. Tracks peak persistence -- promotes to
                  'confirmed' after >= min_persistence detections; 'lost' after 2
                  consecutive misses; dropped after 5 consecutive misses.

Modes C and D are placeholder tabs in this stage (Stages 3 & 4).

Other Stage-1 features kept: dedup historical/live boundary, gap-fill on WS
reconnect, Pause/Resume, 50k feed, "show flagged only" filter, multi-mode flags.

Requires: PyQt6, requests, numpy, websocket-client (and optionally python-dotenv).
    pip install PyQt6 requests numpy websocket-client python-dotenv
"""

import os
import sys
import time
import json
import bisect
import logging
import traceback
from collections import defaultdict, deque
from decimal import Decimal, getcontext
from typing import Optional, List, Dict, Tuple, Callable, Set
from datetime import datetime, timezone

import requests
import numpy as np
from PyQt6 import QtCore, QtWidgets, QtGui
from PyQt6.QtCore import Qt

try:
    import websocket  # websocket-client
except ImportError:
    websocket = None

getcontext().prec = 40

try:
    SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
except NameError:
    SCRIPT_DIR = os.getcwd()
LOG_FILE = os.path.join(SCRIPT_DIR, "twap_log.txt")
ENV_PATH = os.path.join(SCRIPT_DIR, "config.env")

try:
    from dotenv import load_dotenv
    load_dotenv(ENV_PATH)
except Exception:
    pass

API_KEY = os.getenv("BINANCE_API_KEY", "").strip()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("twap")

SPOT_AGG_REST = "https://api.binance.com/api/v3/aggTrades"
FUT_AGG_REST = "https://fapi.binance.com/fapi/v1/aggTrades"
SPOT_WS_BASE = "wss://stream.binance.com:9443/ws"
FUT_WS_BASE = "wss://fstream.binance.com/ws"

REST_MAX_RETRIES_PER_PAGE = 10
GAP_FILL_CAP = 5000

# Note on aggTrade smearing: Binance pushes aggTrade events ~every 100 ms
# server-side, so periods below ~200 ms get smeared and become hard to detect
# cleanly. B-fast nominally goes down to 100 ms (10 Hz) but expect noisy
# results in the 100..200 ms range.

HEADERS = {
    "User-Agent": "Mozilla/5.0 TWAPDetector/1.0",
    "Accept": "*/*",
    "Connection": "keep-alive",
}
if API_KEY:
    HEADERS["X-MBX-APIKEY"] = API_KEY


# ---------- helpers ----------

def normalize_symbol(s: str) -> str:
    return s.upper().replace("/", "").replace("-", "").replace(" ", "").strip()


def canon_qty(q: str) -> str:
    """Canonical qty string so '1.0' and '1' match."""
    try:
        s = format(Decimal(q).normalize(), "f")
        if "." in s:
            s = s.rstrip("0").rstrip(".")
        return s if s else "0"
    except Exception:
        return str(q)


def is_round_qty(qty_canon: str) -> bool:
    """Round if integer or canonical decimal ends in .25 / .5 / .75."""
    if "." not in qty_canon:
        return True
    _int_part, frac = qty_canon.split(".", 1)
    if len(frac) == 0:
        return True
    if len(frac) > 2:
        return False
    return frac in ("5", "25", "75")


def fmt_ts(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def fmt_full_ts(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _median_int(xs: List[int]) -> int:
    n = len(xs)
    if n == 0:
        return 0
    s = sorted(xs)
    if n % 2 == 1:
        return s[n // 2]
    return (s[n // 2 - 1] + s[n // 2]) // 2


# ---------- FFT helpers (used by B-fast / B-short / B-long) ----------

def bucket_signed_volume(dq: deque, t_start_ms: int, t_end_ms: int,
                         bucket_ms: int, min_qty: float = 0.0) -> np.ndarray:
    """
    Return a numpy array of summed signed volume per `bucket_ms` window,
    drawn from the slice of `dq` with t_start_ms <= ts < t_end_ms.

    Entries with abs(signed_qty) < min_qty are skipped inline so each
    detector can filter out dust trades without precomputed deques.

    `dq` entries are (ts_ms, signed_qty, is_buyer_maker). Iterating the deque
    in reverse and breaking when ts < t_start lets this run in O(window) on
    a much larger deque without copying the whole thing.
    """
    span = t_end_ms - t_start_ms
    if span <= 0 or bucket_ms <= 0:
        return np.zeros(0, dtype=float)
    n_buckets = max(1, span // bucket_ms)
    arr = np.zeros(n_buckets, dtype=float)
    for entry in reversed(dq):
        ts = entry[0]
        if ts >= t_end_ms:
            continue
        if ts < t_start_ms:
            break
        sgn_qty = entry[1]
        if min_qty > 0.0 and abs(sgn_qty) < min_qty:
            continue
        b = (ts - t_start_ms) // bucket_ms
        if 0 <= b < n_buckets:
            arr[b] += sgn_qty
    return arr


EDGE_REJECT_PCT = 0.05  # reject FFT peaks within 5 % of either band edge


def find_fft_peaks(arr: np.ndarray, bucket_s: float, freq_lo: float,
                   freq_hi: float, snr_thresh: float,
                   edge_reject_pct: float = EDGE_REJECT_PCT) -> List[dict]:
    """
    rfft on `arr - mean`. Return in-band local maxima whose power exceeds
    snr_thresh * median(in-band-power-excluding-DC). 5 Hz upper bound is
    silently clipped to the rfft Nyquist limit (1/(2*bucket_s)).

    Peaks within `edge_reject_pct` of either freq_lo or freq_hi are dropped:
    these are commonly aggregation/quantization artifacts (Binance's ~100 ms
    aggTrade aggregation produces spectral peaks at multiples of that
    cadence, which would otherwise appear right at the configured band
    boundaries).
    """
    n = arr.size
    if n < 8:
        return []
    centered = arr - arr.mean()
    fft_vals = np.fft.rfft(centered)
    power = (fft_vals.real ** 2) + (fft_vals.imag ** 2)
    freqs = np.fft.rfftfreq(n, d=bucket_s)
    if power.size < 3:
        return []
    valid = (freqs >= freq_lo) & (freqs <= freq_hi)
    valid[0] = False  # always exclude DC
    if not np.any(valid):
        return []
    in_band = power[valid]
    med = float(np.median(in_band)) if in_band.size else 0.0
    if med <= 0:
        med = 1e-12
    threshold = snr_thresh * med
    edge_lo = freq_lo * (1.0 + edge_reject_pct)
    edge_hi = freq_hi * (1.0 - edge_reject_pct)
    peaks: List[dict] = []
    last_p = power.size - 1
    valid_idxs = np.where(valid)[0]
    for i in valid_idxs:
        f = float(freqs[i])
        if f < edge_lo or f > edge_hi:
            continue  # band-edge artifact filter
        p = float(power[i])
        if p <= threshold:
            continue
        if i > 0 and power[i - 1] > p:
            continue
        if i < last_p and power[i + 1] > p:
            continue
        peaks.append({
            "freq_hz": f,
            "power": p,
            "snr": p / med,
        })
    return peaks


# ---------- Mode A detector ----------

class TWAPDetector:
    """
    Bucket trades by (representative_qty, side). On each new trade, walk back
    in its bucket; accept older gaps within +/- tol_ms of the median of gaps
    already in the run. Report runs of length >= min_run.

    With size_tol_pct > 0, a new trade joins an existing bucket whose
    representative qty is within +/- size_tol_pct % of the new qty.
    """

    def __init__(self):
        self.buckets: Dict[Tuple[str, str], List[Tuple[int, int]]] = defaultdict(list)
        self._bucket_rep_qty: Dict[Tuple[str, str], float] = {}
        self.last_reported_len: Dict[Tuple[Tuple[str, str], int], int] = {}
        self.min_qty = 0.0
        self.min_run = 3
        self.tol_ms = 1000
        self.size_tol_pct = 0.0  # 0..10
        # Reject runs whose median inter-trade interval is below this floor.
        # Filters single-order sweeps, maker burst-fills, and aggTrade
        # artifacts that aren't real TWAPs. 0 disables the gate.
        self.min_interval_ms = 500

    def reset(self):
        self.buckets.clear()
        self._bucket_rep_qty.clear()
        self.last_reported_len.clear()

    def _resolve_bucket_key(self, qty_canon: str, qty_float: float, side: str
                             ) -> Tuple[str, str]:
        if self.size_tol_pct <= 0.0:
            key = (qty_canon, side)
            if key not in self._bucket_rep_qty:
                self._bucket_rep_qty[key] = qty_float
            return key
        tol = self.size_tol_pct / 100.0
        # O(N_buckets) scan -- acceptable for typical use; revisit if hot.
        for (q_str, s), rep_q in self._bucket_rep_qty.items():
            if s != side or rep_q <= 0:
                continue
            if abs(qty_float - rep_q) / rep_q <= tol:
                return (q_str, s)
        new_key = (qty_canon, side)
        self._bucket_rep_qty[new_key] = qty_float
        return new_key

    def add_trade(self, idx: int, ts_ms: int, qty_canon: str, side: str,
                  qty_float: float) -> Optional[dict]:
        if qty_float < self.min_qty:
            return None
        key = self._resolve_bucket_key(qty_canon, qty_float, side)
        bucket = self.buckets[key]
        bucket.append((ts_ms, idx))
        n = len(bucket)
        if n < self.min_run:
            return None
        delta_first = bucket[-1][0] - bucket[-2][0]
        if delta_first <= 0:
            return None
        # Short-circuit on impossible runs before the walk-back loop.
        if self.min_interval_ms > 0 and delta_first < self.min_interval_ms:
            return None
        run = [bucket[-2], bucket[-1]]
        gaps = [delta_first]
        i = n - 3
        while i >= 0:
            d = bucket[i + 1][0] - bucket[i][0]
            ref = _median_int(gaps)
            if abs(d - ref) <= self.tol_ms:
                run.insert(0, bucket[i])
                gaps.insert(0, d)
                i -= 1
            else:
                break
        run_len = len(run)
        if run_len < self.min_run:
            return None
        first_ts = run[0][0]
        rep_key = (key, first_ts)
        prev_len = self.last_reported_len.get(rep_key, 0)
        if run_len <= prev_len:
            return None
        median_gap = _median_int(gaps)
        # Final gate -- a long run that walked back through small drift can
        # still end up with a median below the floor.
        if self.min_interval_ms > 0 and median_gap < self.min_interval_ms:
            return None
        self.last_reported_len[rep_key] = run_len
        return {
            "qty": key[0],
            "side": side,
            "interval_ms": median_gap,
            "count": run_len,
            "indices": [r[1] for r in run],
            "times": [r[0] for r in run],
            "first_ts": first_ts,
            "last_ts": run[-1][0],
            "rep_key": rep_key,
        }


# ---------- REST fetchers ----------

def _get_with_retries(session: requests.Session, url: str, params: dict,
                      should_stop: Callable[[], bool],
                      max_retries: int = REST_MAX_RETRIES_PER_PAGE
                      ) -> Optional[list]:
    retries = 0
    while retries < max_retries:
        if should_stop():
            return None
        try:
            r = session.get(url, params=params, timeout=25)
            if r.status_code in (429, 418):
                log.warning("REST %s -- sleep 20s (retry %d/%d)",
                            r.status_code, retries + 1, max_retries)
                time.sleep(20)
                retries += 1
                continue
            r.raise_for_status()
            return r.json() or []
        except Exception as e:
            log.warning("REST error: %s -- sleep 5s (retry %d/%d)",
                        e, retries + 1, max_retries)
            time.sleep(5)
            retries += 1
    log.warning("REST exhausted retries for %s params=%s", url, params)
    return None


def fetch_last_n_agg(base_url: str, symbol: str, n: int,
                     should_stop: Callable[[], bool],
                     on_progress: Callable[[int, int], None]
                     ) -> Tuple[List[dict], bool]:
    if n <= 0:
        return [], True
    s = requests.Session()
    s.headers.update(HEADERS)
    rows: List[dict] = []
    page = _get_with_retries(s, base_url,
                             {"symbol": symbol, "limit": min(1000, n)},
                             should_stop)
    if page is None:
        return rows, False
    rows = list(page)
    if not rows:
        return rows, True
    on_progress(len(rows), n)
    while len(rows) < n and not should_stop():
        first_id = int(rows[0]["a"])
        if first_id <= 0:
            break
        want = min(1000, n - len(rows))
        from_id = max(first_id - want, 0)
        page = _get_with_retries(s, base_url,
                                 {"symbol": symbol, "fromId": from_id, "limit": want},
                                 should_stop)
        if page is None:
            return rows, False
        if not page:
            break
        new_rows = [t for t in page if int(t["a"]) < first_id]
        if not new_rows:
            break
        rows = new_rows + rows
        on_progress(len(rows), n)
        if from_id == 0:
            break
        time.sleep(0.05)
    if len(rows) > n:
        rows = rows[-n:]
    rows.sort(key=lambda r: int(r["a"]))
    return rows, True


def fetch_gap_aggs(base_url: str, symbol: str, from_id: int,
                   should_stop: Callable[[], bool],
                   max_trades: int = GAP_FILL_CAP) -> List[dict]:
    s = requests.Session()
    s.headers.update(HEADERS)
    peek = _get_with_retries(s, base_url, {"symbol": symbol, "limit": 1}, should_stop)
    if peek:
        try:
            latest_id = int(peek[-1]["a"])
            gap_size = max(0, latest_id - from_id + 1)
            if gap_size > max_trades:
                log.warning("Gap of %d trades exceeds cap of %d; skipping backfill.",
                            gap_size, max_trades)
                return []
        except Exception:
            pass
    rows: List[dict] = []
    cur = from_id
    while len(rows) < max_trades and not should_stop():
        want = min(1000, max_trades - len(rows))
        page = _get_with_retries(s, base_url,
                                 {"symbol": symbol, "fromId": cur, "limit": want},
                                 should_stop)
        if page is None:
            log.warning("Gap fetch exhausted retries at fromId=%s.", cur)
            break
        if not page:
            break
        rows.extend(page)
        last_id = max(int(r["a"]) for r in page)
        if last_id < cur:
            break
        cur = last_id + 1
        time.sleep(0.05)
    if len(rows) > max_trades:
        rows = rows[:max_trades]
    rows.sort(key=lambda r: int(r["a"]))
    return rows


# ---------- worker thread (network I/O) ----------

class TwapWorker(QtCore.QThread):
    progress = QtCore.pyqtSignal(str)
    historical_progress = QtCore.pyqtSignal(int, int)
    historical_done = QtCore.pyqtSignal(list)
    gap_filled = QtCore.pyqtSignal(list)
    live_trade = QtCore.pyqtSignal(dict)
    started_live = QtCore.pyqtSignal()
    ws_status = QtCore.pyqtSignal(str)
    failed = QtCore.pyqtSignal(str)

    def __init__(self, symbol: str, market: str, n: int,
                 gap_fill_from_id: Optional[int] = None):
        super().__init__()
        self.symbol = symbol
        self.market = market
        self.n = n
        self.gap_fill_from_id = gap_fill_from_id
        self._stop = False
        self._ws = None
        self._worker_last_id = 0

    def request_stop(self):
        self._stop = True
        try:
            if self._ws is not None:
                self._ws.close()
        except Exception:
            pass

    def should_stop(self) -> bool:
        return self._stop

    def run(self):
        try:
            base_rest = SPOT_AGG_REST if self.market == "spot" else FUT_AGG_REST
            if self.gap_fill_from_id is not None:
                self._worker_last_id = max(0, self.gap_fill_from_id - 1)
                self.progress.emit(
                    f"Resuming {self.symbol} ({self.market}); will gap-fill from "
                    f"id {self.gap_fill_from_id}..."
                )
            else:
                self.progress.emit(
                    f"Fetching last {self.n} aggTrades for {self.symbol} ({self.market})..."
                )
                rows, ok = fetch_last_n_agg(base_rest, self.symbol, self.n,
                                            self.should_stop,
                                            self.historical_progress.emit)
                if self._stop:
                    self.progress.emit("Stopped before live."); return
                if not ok:
                    self.failed.emit("Historical fetch exhausted retries; aborting.")
                    return
                self.progress.emit(f"Fetched {len(rows)} historical trades.")
                self.historical_done.emit(rows)
                if rows:
                    self._worker_last_id = max(int(r["a"]) for r in rows)

            if websocket is None:
                self.failed.emit(
                    "websocket-client not installed. Run: pip install websocket-client"
                )
                return

            stream = f"{self.symbol.lower()}@aggTrade"
            ws_url = f"{(SPOT_WS_BASE if self.market == 'spot' else FUT_WS_BASE)}/{stream}"

            while not self._stop:
                if self._worker_last_id > 0 and not self._stop:
                    try:
                        gap_rows = fetch_gap_aggs(base_rest, self.symbol,
                                                  self._worker_last_id + 1,
                                                  self.should_stop,
                                                  max_trades=GAP_FILL_CAP)
                        if gap_rows:
                            self.progress.emit(f"Gap-filled {len(gap_rows)} trades.")
                            self.gap_filled.emit(gap_rows)
                            self._worker_last_id = max(int(r["a"]) for r in gap_rows)
                    except Exception as e:
                        log.warning("Pre-connect gap fetch failed: %s", e)
                if self._stop:
                    break
                try:
                    self.progress.emit(f"Connecting WS: {ws_url}")
                    self._connect_ws(ws_url)
                    if self._stop:
                        break
                    self.ws_status.emit("WS disconnected. Reconnecting in 5s...")
                except Exception as e:
                    log.warning("WS error: %s", e)
                    self.ws_status.emit(f"WS error: {e}. Reconnecting in 5s...")
                if not self._stop:
                    time.sleep(5)
            self.progress.emit("Stopped.")
        except Exception as e:
            log.error("Worker error: %s\n%s", e, traceback.format_exc())
            self.failed.emit(str(e))

    def _connect_ws(self, ws_url: str):
        worker_self = self

        def on_open(ws):
            worker_self.started_live.emit()

        def on_message(ws, message):
            if worker_self._stop:
                ws.close(); return
            try:
                msg = json.loads(message)
            except Exception:
                return
            if msg.get("e") != "aggTrade":
                return
            try:
                aid = int(msg.get("a", -1))
            except Exception:
                aid = -1
            if aid > worker_self._worker_last_id:
                worker_self._worker_last_id = aid
            worker_self.live_trade.emit(msg)

        def on_error(ws, err):
            log.warning("WS on_error: %s", err)

        def on_close(ws, status, msg):
            log.info("WS closed: %s %s", status, msg)

        # websocket-client default ping behavior is correct for both spot/futures.
        self._ws = websocket.WebSocketApp(
            ws_url,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        self._ws.run_forever()
        self._ws = None


# ---------- BModeAnalyzer (runs in dedicated QThread) ----------

class BModeAnalyzer(QtCore.QObject):
    """
    Owns the rolling deques and the QTimers that drive B-fast / B-short /
    B-long passes. Lives in a dedicated QThread (moved there before its
    timers are created in `start_timers`).

    Trade ingestion is done via `ingest_trades(list)` -- pushes (ts, signed_qty,
    is_buyer_maker) tuples into both deques and prunes by max age.

    Detection events are emitted on `detection_b_*` signals to be picked up by
    MainWindow on the UI thread (QueuedConnection).
    """

    detection_b_fast = QtCore.pyqtSignal(dict)
    detection_b_short = QtCore.pyqtSignal(dict)
    detection_b_long = QtCore.pyqtSignal(dict)
    detection_c = QtCore.pyqtSignal(dict)
    detection_d = QtCore.pyqtSignal(dict)
    log_msg = QtCore.pyqtSignal(str)

    DEQUE_50MS_WINDOW_S = 120     # 2 minutes (longest B-fast window is 120 s)
    DEQUE_200MS_WINDOW_S = 3600   # 60 minutes (longest B-long window is 60 min)
    DEQUE_D_WINDOW_S = 3600       # 60 minutes (round-trade-only deque for Mode D)
    DEDUP_RECENT_MS = 30_000      # B-fast/B-short dedup horizon
    DEDUP_FREQ_PCT = 0.10         # B-fast/B-short overlap tolerance
    PERSIST_FREQ_PCT = 0.05       # B-long peak match tolerance
    PERSIST_LOST_AFTER = 2        # consecutive misses to mark 'lost'
    PERSIST_DROP_AFTER = 5        # consecutive misses to drop entirely
    MAX_B_LONG_EMIT_PER_PASS = 3  # only top-N SNR peaks generate UI events

    def __init__(self):
        super().__init__()
        self.deque_50ms: deque = deque()
        self.deque_200ms: deque = deque()
        self._next_det_id = 1
        self._timers: Dict[str, QtCore.QTimer] = {}

        # Default params (live-adjustable via update_b_*_params).
        # Tuned for monitoring institutional sell TWAPs on ETHUSDT-like pairs:
        # B-long is the primary detector (0.005-0.5 Hz, period 2-200s).
        self.b_fast = {
            "enabled": True,
            "window_s": 30, "bucket_ms": 50, "pass_interval_s": 2.0,
            "snr_thresh": 12.0, "freq_lo_hz": 0.5, "freq_hi_hz": 5.0,
            "min_qty": 0.5, "edge_reject_pct": 0.05,
        }
        self.b_short = {
            "enabled": True,
            "window_s": 300, "bucket_ms": 200, "pass_interval_s": 5.0,
            "snr_thresh": 10.0, "freq_lo_hz": 0.05, "freq_hi_hz": 1.0,
            "min_qty": 0.5, "edge_reject_pct": 0.05,
        }
        self.b_long = {
            "enabled": True,
            "window_s": 1800, "bucket_ms": 200, "pass_interval_s": 30.0,
            "snr_thresh": 6.0, "freq_lo_hz": 0.005, "freq_hi_hz": 0.2,
            "min_persistence": 15, "min_qty": 0.5,
            # B-long's freq_hi IS the target frequency (0.2 Hz = 5 s period,
            # the institutional TWAP profile we're hunting), not a throwaway
            # band limit. Disable edge rejection so a real 0.2 Hz peak fires
            # inclusively; the band filter (freqs <= 0.2) already rejects
            # anything faster. B-fast/B-short keep edge rejection because their
            # freq_hi is a limit where aggregation artifacts cluster.
            "edge_reject_pct": 0.0,
        }
        self.c = {
            "enabled": True,
            "window_s": 300,            # 5 min
            "pass_interval_s": 10.0,
            "baseline_s": 3600,         # 60 min, capped at deque_200ms size
            "cvd_pct_per_min": 0.5,     # 0.5 % of hourly vol per minute
            "z_thresh": -1.5,           # fire when window mean size << baseline mean
            "min_qty": 0.5,
        }
        self.d = {
            "enabled": True,
            "window_s": 600,            # 10 min
            "pass_interval_s": 10.0,
            "min_round_count": 100,
            "side_concentration": 0.80,
            "min_same_size_count": 40,
            "min_qty": 0.5,
            # Reject bursts whose median inter-trade interval (within the
            # dominant-size + dominant-side trades) is below this. 0 disables.
            "min_interval_ms": 500,
        }

        # Dedup state for B-fast / B-short (rolling, recent-only).
        # Each entry: {det_id, freq_hz, first_ts, last_seen_ts}
        self.b_fast_recent: List[dict] = []
        self.b_short_recent: List[dict] = []
        # Persistence state for B-long.
        # Each entry: {det_id, freq_hz, first_seen_ts, last_seen_ts,
        #              persistence_count, miss_count, status, side, snr}
        self.b_long_peaks: List[dict] = []
        # Dedup state for Mode C: at most one active row per dominant side.
        self.c_recent: List[dict] = []
        # Mode D state.
        # Parallel deque of round-qty trades only: (ts, qty_canon, side, qty_f).
        # Spec keeps the main deques as 3-tuples; Mode D needs qty_canon, so
        # we maintain a separate structure keyed off the precomputed t["is_round"].
        self.deque_d: deque = deque()
        self.d_recent: List[dict] = []

    # ---- lifecycle ----

    @QtCore.pyqtSlot()
    def start_timers(self):
        """Called once after moveToThread, on the worker thread."""
        for name in ("b_fast", "b_short", "b_long", "c", "d"):
            self._reset_timer(name)

    def _reset_timer(self, name: str):
        old = self._timers.pop(name, None)
        if old is not None:
            old.stop()
            old.deleteLater()
        params = getattr(self, name)
        if not params.get("enabled", True):
            return
        t = QtCore.QTimer()
        t.setInterval(int(max(0.1, float(params["pass_interval_s"])) * 1000))
        if name == "b_fast":
            t.timeout.connect(self._run_b_fast)
        elif name == "b_short":
            t.timeout.connect(self._run_b_short)
        elif name == "b_long":
            t.timeout.connect(self._run_b_long)
        elif name == "c":
            t.timeout.connect(self._run_mode_c)
        elif name == "d":
            t.timeout.connect(self._run_mode_d)
        t.start()
        self._timers[name] = t

    @QtCore.pyqtSlot()
    def reset_all(self):
        """Full wipe (used on Stop / Start)."""
        self.deque_50ms.clear()
        self.deque_200ms.clear()
        self.deque_d.clear()
        self.b_fast_recent.clear()
        self.b_short_recent.clear()
        self.b_long_peaks.clear()
        self.c_recent.clear()
        self.d_recent.clear()

    @QtCore.pyqtSlot()
    def clear_detections(self):
        """Clear detection trackers but keep deques (used on UI Clear)."""
        self.b_fast_recent.clear()
        self.b_short_recent.clear()
        self.b_long_peaks.clear()
        self.c_recent.clear()
        self.d_recent.clear()

    # ---- ingestion ----

    @QtCore.pyqtSlot(list)
    def ingest_trades(self, trades: list):
        if not trades:
            return
        # Reuse the latest ts as cutoff anchor so a backfill batch doesn't
        # accidentally evict everything we already have.
        for t in trades:
            try:
                ts = int(t["ts"])
                qty_f = float(t["qty_f"])
                side = t["side"]
                is_m = bool(t.get("is_buyer_maker", side == "SELL"))
            except Exception:
                continue
            sgn = qty_f if side == "BUY" else -qty_f
            entry = (ts, sgn, is_m)
            self.deque_50ms.append(entry)
            self.deque_200ms.append(entry)
            if t.get("is_round", False):
                self.deque_d.append((ts, t.get("qty_canon", ""), side, qty_f))
        # Prune once at the end of the batch.
        if self.deque_50ms or self.deque_200ms or self.deque_d:
            anchor = max(
                self.deque_50ms[-1][0] if self.deque_50ms else 0,
                self.deque_200ms[-1][0] if self.deque_200ms else 0,
                self.deque_d[-1][0] if self.deque_d else 0,
                int(time.time() * 1000),
            )
            cutoff_50 = anchor - self.DEQUE_50MS_WINDOW_S * 1000
            while self.deque_50ms and self.deque_50ms[0][0] < cutoff_50:
                self.deque_50ms.popleft()
            cutoff_200 = anchor - self.DEQUE_200MS_WINDOW_S * 1000
            while self.deque_200ms and self.deque_200ms[0][0] < cutoff_200:
                self.deque_200ms.popleft()
            cutoff_d = anchor - self.DEQUE_D_WINDOW_S * 1000
            while self.deque_d and self.deque_d[0][0] < cutoff_d:
                self.deque_d.popleft()

    # ---- param updates ----

    @QtCore.pyqtSlot(dict)
    def update_b_fast_params(self, p: dict):
        old_iv = self.b_fast["pass_interval_s"]
        old_en = self.b_fast["enabled"]
        self.b_fast.update(p)
        if (self.b_fast["pass_interval_s"] != old_iv) or (self.b_fast["enabled"] != old_en):
            self._reset_timer("b_fast")

    @QtCore.pyqtSlot(dict)
    def update_b_short_params(self, p: dict):
        old_iv = self.b_short["pass_interval_s"]
        old_en = self.b_short["enabled"]
        self.b_short.update(p)
        if (self.b_short["pass_interval_s"] != old_iv) or (self.b_short["enabled"] != old_en):
            self._reset_timer("b_short")

    @QtCore.pyqtSlot(dict)
    def update_b_long_params(self, p: dict):
        old_iv = self.b_long["pass_interval_s"]
        old_en = self.b_long["enabled"]
        self.b_long.update(p)
        if (self.b_long["pass_interval_s"] != old_iv) or (self.b_long["enabled"] != old_en):
            self._reset_timer("b_long")

    @QtCore.pyqtSlot(dict)
    def update_c_params(self, p: dict):
        old_iv = self.c["pass_interval_s"]
        old_en = self.c["enabled"]
        self.c.update(p)
        if (self.c["pass_interval_s"] != old_iv) or (self.c["enabled"] != old_en):
            self._reset_timer("c")

    @QtCore.pyqtSlot(dict)
    def update_d_params(self, p: dict):
        old_iv = self.d["pass_interval_s"]
        old_en = self.d["enabled"]
        self.d.update(p)
        if (self.d["pass_interval_s"] != old_iv) or (self.d["enabled"] != old_en):
            self._reset_timer("d")

    # ---- pass implementations ----

    def _alloc_id(self) -> int:
        v = self._next_det_id
        self._next_det_id += 1
        return v

    def _b_pass_window(self, dq: deque, window_s: int) -> Tuple[int, int]:
        if not dq:
            return 0, 0
        # Anchor the window on the most recent trade rather than wall time so
        # passes during very quiet markets still operate on the data we have.
        t_end = max(dq[-1][0], int(time.time() * 1000))
        t_start = t_end - window_s * 1000
        return t_start, t_end

    @staticmethod
    def _enough_data(dq: deque, window_s: int) -> bool:
        """Require at least 50 % of the window's worth of time-span in the deque
        before running an FFT pass. Without this, B-long would happily run a
        30-minute FFT on 6 seconds of data on startup."""
        if len(dq) < 8:
            return False
        span_ms = dq[-1][0] - dq[0][0]
        return span_ms >= window_s * 500  # 0.5 * 1000

    SIDE_IMBALANCE_THRESHOLD = 0.3

    @classmethod
    def _side_clear_enough(cls, arr: np.ndarray) -> bool:
        """Refuse to attribute a side to a periodicity when net flow is too
        balanced. imbalance = |sum(signed)| / sum(|signed|). Below 0.3 the
        per-trade BUY/SELL labels would flip arbitrarily on tiny noise."""
        total_abs = float(np.sum(np.abs(arr)))
        if total_abs <= 1e-12:
            return False
        imbalance = abs(float(arr.sum())) / total_abs
        return imbalance >= cls.SIDE_IMBALANCE_THRESHOLD

    def _run_b_fast(self):
        if not self.b_fast.get("enabled", True):
            return
        dq = self.deque_50ms
        p = self.b_fast
        if not self._enough_data(dq, p["window_s"]):
            return
        t_start, t_end = self._b_pass_window(dq, p["window_s"])
        if t_end <= t_start:
            return
        arr = bucket_signed_volume(dq, t_start, t_end, p["bucket_ms"],
                                   min_qty=float(p.get("min_qty", 0.0)))
        if arr.size < 16:
            return
        if not self._side_clear_enough(arr):
            return
        peaks = find_fft_peaks(arr, p["bucket_ms"] / 1000.0,
                               p["freq_lo_hz"], p["freq_hi_hz"], p["snr_thresh"],
                               edge_reject_pct=p.get("edge_reject_pct", EDGE_REJECT_PCT))
        if not peaks:
            return
        side = "BUY" if float(arr.sum()) >= 0 else "SELL"
        self._emit_b_fast_or_short(peaks, side, t_start, t_end,
                                   recent=self.b_fast_recent,
                                   sig=self.detection_b_fast)

    def _run_b_short(self):
        if not self.b_short.get("enabled", True):
            return
        dq = self.deque_200ms
        p = self.b_short
        if not self._enough_data(dq, p["window_s"]):
            return
        t_start, t_end = self._b_pass_window(dq, p["window_s"])
        if t_end <= t_start:
            return
        arr = bucket_signed_volume(dq, t_start, t_end, p["bucket_ms"],
                                   min_qty=float(p.get("min_qty", 0.0)))
        if arr.size < 16:
            return
        if not self._side_clear_enough(arr):
            return
        peaks = find_fft_peaks(arr, p["bucket_ms"] / 1000.0,
                               p["freq_lo_hz"], p["freq_hi_hz"], p["snr_thresh"],
                               edge_reject_pct=p.get("edge_reject_pct", EDGE_REJECT_PCT))
        if not peaks:
            return
        side = "BUY" if float(arr.sum()) >= 0 else "SELL"
        self._emit_b_fast_or_short(peaks, side, t_start, t_end,
                                   recent=self.b_short_recent,
                                   sig=self.detection_b_short)

    def _emit_b_fast_or_short(self, peaks: List[dict], side: str,
                               t_start: int, t_end: int,
                               recent: List[dict], sig: QtCore.pyqtSignal):
        # Prune dedup horizon.
        cutoff = t_end - self.DEDUP_RECENT_MS
        recent[:] = [d for d in recent if d["last_seen_ts"] >= cutoff]
        for pk in peaks:
            f = pk["freq_hz"]
            if f <= 0:
                continue
            match = None
            for d in recent:
                if d["freq_hz"] <= 0:
                    continue
                if abs(f - d["freq_hz"]) / d["freq_hz"] <= self.DEDUP_FREQ_PCT:
                    match = d
                    break
            if match is not None:
                match["last_seen_ts"] = t_end
                match["freq_hz"] = f  # tighten to latest
                det_id = match["det_id"]
                first_ts = match["first_ts"]
                is_update = True
            else:
                det_id = self._alloc_id()
                first_ts = t_end
                recent.append({
                    "det_id": det_id, "freq_hz": f,
                    "first_ts": first_ts, "last_seen_ts": t_end,
                })
                is_update = False
            sig.emit({
                "det_id": det_id,
                "is_update": is_update,
                "freq_hz": f,
                "period_s": (1.0 / f) if f > 0 else 0.0,
                "side": side,
                "snr": pk["snr"],
                "first_ts": first_ts,
                "last_ts": t_end,
                "window_first_ts": t_start,
                "window_last_ts": t_end,
            })

    def _run_b_long(self):
        if not self.b_long.get("enabled", True):
            return
        dq = self.deque_200ms
        p = self.b_long
        if not self._enough_data(dq, p["window_s"]):
            return
        t_start, t_end = self._b_pass_window(dq, p["window_s"])
        if t_end <= t_start:
            return
        arr = bucket_signed_volume(dq, t_start, t_end, p["bucket_ms"],
                                   min_qty=float(p.get("min_qty", 0.0)))
        if arr.size < 32:
            return
        if not self._side_clear_enough(arr):
            # Skip the entire pass on balanced flow -- no tracker updates,
            # no emits. Tracked peaks neither gain persistence nor accrue
            # misses; treat the pass as if it never happened.
            return
        peaks = find_fft_peaks(arr, p["bucket_ms"] / 1000.0,
                               p["freq_lo_hz"], p["freq_hi_hz"], p["snr_thresh"],
                               edge_reject_pct=p.get("edge_reject_pct", EDGE_REJECT_PCT))
        side = "BUY" if float(arr.sum()) >= 0 else "SELL"
        min_persist = int(p.get("min_persistence", 10))

        # Phase 1: match each detected peak to a tracked entry, or create one.
        # `fresh_this_pass` covers BOTH matched-existing AND newly-added entries
        # so neither is mistakenly counted as a miss in phase 3 (this also
        # fixes a latent bug where freshly-created peaks immediately got
        # miss_count=1 because they were not in matched_existing).
        fresh_this_pass: Set[int] = set()
        emit_candidates: List[dict] = []  # peaks active this pass, ranked next
        for pk in peaks:
            f = pk["freq_hz"]
            if f <= 0:
                continue
            best_idx = None
            best_diff = None
            for i, ex in enumerate(self.b_long_peaks):
                if i in fresh_this_pass or ex["freq_hz"] <= 0:
                    continue
                rel = abs(f - ex["freq_hz"]) / ex["freq_hz"]
                if rel <= self.PERSIST_FREQ_PCT and (best_diff is None or rel < best_diff):
                    best_idx = i
                    best_diff = rel
            if best_idx is not None:
                ex = self.b_long_peaks[best_idx]
                ex["persistence_count"] += 1
                ex["miss_count"] = 0
                ex["last_seen_ts"] = t_end
                ex["freq_hz"] = f
                ex["snr"] = pk["snr"]
                ex["side"] = side
                ex["status"] = self._b_long_status(ex, min_persist)
                ex["window_first_ts"] = t_start
                ex["window_last_ts"] = t_end
                fresh_this_pass.add(best_idx)
                emit_candidates.append(ex)
            else:
                det_id = self._alloc_id()
                ex = {
                    "det_id": det_id,
                    "freq_hz": f,
                    "first_seen_ts": t_end,
                    "last_seen_ts": t_end,
                    "persistence_count": 1,
                    "miss_count": 0,
                    "status": "candidate",
                    "snr": pk["snr"],
                    "side": side,
                    "window_first_ts": t_start,
                    "window_last_ts": t_end,
                    "ever_emitted": False,
                }
                ex["status"] = self._b_long_status(ex, min_persist)
                self.b_long_peaks.append(ex)
                fresh_this_pass.add(len(self.b_long_peaks) - 1)
                emit_candidates.append(ex)

        # Phase 2: cap UI emissions to the top-N peaks by SNR. Lower-rank
        # peaks remain tracked for persistence purposes but stay invisible
        # to the UI unless they survive into the top-N on a future pass.
        emit_candidates.sort(key=lambda e: e["snr"], reverse=True)
        for ex in emit_candidates[:self.MAX_B_LONG_EMIT_PER_PASS]:
            ex["ever_emitted"] = True
            self.detection_b_long.emit(self._b_long_payload(ex))

        # Phase 3: miss tracking. Status transitions only emit if the peak
        # has previously been shown to the UI -- otherwise a miss-only first
        # appearance would create a ghost 'lost' row.
        survivors: List[dict] = []
        for i, ex in enumerate(self.b_long_peaks):
            if i in fresh_this_pass:
                survivors.append(ex)
                continue
            ex["miss_count"] += 1
            old_status = ex["status"]
            ex["status"] = self._b_long_status(ex, min_persist)
            if ex["status"] != old_status and ex.get("ever_emitted", False):
                self.detection_b_long.emit(self._b_long_payload(ex))
            if ex["miss_count"] < self.PERSIST_DROP_AFTER:
                survivors.append(ex)
            # else: drop entirely. UI keeps the row in 'lost' state from the
            # last update; we just stop sending updates for it.
        self.b_long_peaks = survivors

    def _b_long_status(self, ex: dict, min_persist: int) -> str:
        if ex["miss_count"] >= self.PERSIST_LOST_AFTER:
            return "lost"
        if ex["persistence_count"] >= min_persist:
            return "confirmed"
        return "candidate"

    def _b_long_payload(self, ex: dict) -> dict:
        return {
            "det_id": ex["det_id"],
            "freq_hz": ex["freq_hz"],
            "period_s": (1.0 / ex["freq_hz"]) if ex["freq_hz"] > 0 else 0.0,
            "side": ex["side"],
            "snr": ex["snr"],
            "persistence_count": ex["persistence_count"],
            "miss_count": ex["miss_count"],
            "status": ex["status"],
            "first_seen_ts": ex["first_seen_ts"],
            "last_seen_ts": ex["last_seen_ts"],
            "window_first_ts": ex["window_first_ts"],
            "window_last_ts": ex["window_last_ts"],
        }

    # ---- Mode C: sustained flow clustering ----

    def _run_mode_c(self):
        """
        Pass logic:
          1. Slice last `window_s` and last `baseline_s` from deque_200ms.
          2. CVD slope = polyfit(t_rel, cumsum(signed_qty), 1)[0]  -- token/s.
          3. trade-size z = (mean(|qty| in window) - mean(|qty| in baseline))
                            / std(|qty| in baseline).
          4. CVD threshold = (cvd_pct_per_min/100) * sum(|qty| in baseline) / 60s.
          5. Fire when |slope| > threshold AND z < z_thresh.
          6. Passive fill ratio (see PASSIVE_FILL note below) reported.
          7. Dedup: same dominant side, last seen within 30 s -> update.

        PASSIVE_FILL interpretation -- DEVIATES FROM SPEC AS LITERALLY WRITTEN:
        Binance records trades by aggressor: BUY iff buyer was the taker (m=False).
        So every trade we labelled "BUY" already has m=False; the literal-spec
        ratio is always 100% and meaningless. The useful interpretation for
        detecting native-Binance-TWAP flow is the OPPOSITE: count trades where
        the *dominant side acted as MAKER* -- i.e. for BUY-dominant CVD, count
        m=True trades (which by aggressor convention we tagged "SELL"). That
        captures passive limit fills behind the directional flow. Document and
        reverse if you want the literal definition.
        """
        if not self.c.get("enabled", True):
            return
        dq = self.deque_200ms
        if len(dq) < 32:
            return
        p = self.c
        t_end = max(dq[-1][0], int(time.time() * 1000))
        window_s = int(p["window_s"])
        baseline_s = int(p["baseline_s"])
        t_start = t_end - window_s * 1000
        baseline_start = t_end - baseline_s * 1000
        if t_end <= t_start or t_end <= baseline_start:
            return

        min_qty = float(p.get("min_qty", 0.0))
        # Single backwards pass through the deque -- collect baseline (always)
        # plus mark which entries fall inside the window. Inline min_qty
        # filter avoids precomputing a second deque.
        ts_w: List[int] = []
        sgn_w: List[float] = []
        ts_b: List[int] = []
        sgn_b: List[float] = []
        for entry in reversed(dq):
            ts = entry[0]
            if ts >= t_end:
                continue
            if ts < baseline_start:
                break
            sgn = entry[1]
            if min_qty > 0.0 and abs(sgn) < min_qty:
                continue
            ts_b.append(ts)
            sgn_b.append(sgn)
            if ts >= t_start:
                ts_w.append(ts)
                sgn_w.append(sgn)
        if len(ts_w) < 10 or len(ts_b) < 10:
            return
        ts_w.reverse(); sgn_w.reverse()  # chronological for cumsum
        # ts_b order doesn't matter for stats, leave reverse-chrono.

        sgn_w_arr = np.asarray(sgn_w, dtype=float)
        ts_w_arr = np.asarray(ts_w, dtype=float)
        qty_w_abs = np.abs(sgn_w_arr)
        sgn_b_arr = np.asarray(sgn_b, dtype=float)
        qty_b_abs = np.abs(sgn_b_arr)

        # CVD slope via polyfit on relative seconds (avoid 1.7e9 numerical issues).
        t_rel_s = (ts_w_arr - t_start) / 1000.0
        cumsum = np.cumsum(sgn_w_arr)
        try:
            slope, _ = np.polyfit(t_rel_s, cumsum, 1)
        except Exception as e:
            log.warning("Mode C polyfit failed: %s", e)
            return
        slope = float(slope)

        total_signed = float(sgn_w_arr.sum())
        side = "BUY" if total_signed >= 0 else "SELL"

        mean_window = float(qty_w_abs.mean())
        mean_baseline = float(qty_b_abs.mean())
        std_baseline = float(qty_b_abs.std(ddof=1)) if qty_b_abs.size > 1 else 0.0
        z = ((mean_window - mean_baseline) / std_baseline) if std_baseline > 0 else 0.0

        hourly_volume = float(qty_b_abs.sum())  # |qty| over baseline
        cvd_threshold = (float(p["cvd_pct_per_min"]) / 100.0) * hourly_volume / 60.0
        z_thresh = float(p["z_thresh"])

        if abs(slope) <= cvd_threshold:
            return
        if z >= z_thresh:
            return

        # Passive fill ratio (see PASSIVE_FILL note above).
        if side == "BUY":
            passive_count = int(np.sum(sgn_w_arr < 0))   # m=True trades
        else:
            passive_count = int(np.sum(sgn_w_arr > 0))   # m=False trades
        passive_ratio = passive_count / float(sgn_w_arr.size)

        # Dedup by dominant side within 30 s.
        cutoff = t_end - 30_000
        self.c_recent[:] = [d for d in self.c_recent if d["last_seen_ts"] >= cutoff]
        match = None
        for d in self.c_recent:
            if d["side"] == side:
                match = d
                break
        if match is not None:
            det_id = match["det_id"]
            first_ts = match["first_ts"]
            match["last_seen_ts"] = t_end
            is_update = True
        else:
            det_id = self._alloc_id()
            first_ts = t_end
            self.c_recent.append({
                "det_id": det_id, "side": side,
                "first_ts": first_ts, "last_seen_ts": t_end,
            })
            is_update = False

        self.detection_c.emit({
            "det_id": det_id,
            "is_update": is_update,
            "side": side,
            "cvd_slope": slope,
            "cvd_threshold": cvd_threshold,
            "mean_size_window": mean_window,
            "mean_size_baseline": mean_baseline,
            "z_score": z,
            "total_signed_vol": total_signed,
            "passive_ratio": passive_ratio,
            "first_ts": first_ts,
            "last_ts": t_end,
            "window_first_ts": t_start,
            "window_last_ts": t_end,
        })

    # ---- Mode D: round-number burst clustering ----

    def _run_mode_d(self):
        """
        Pass logic over the last `window_s` of round-qty trades:
          - Count round trades by qty_canon and by side.
          - Fire when round_total >= min_round_count
                 AND max(side_counts) / round_total >= side_concentration
                 AND most-frequent qty_canon count >= min_same_size_count.
          - Total in-window trade count comes from deque_200ms (denominator
            for "fraction of all trades that were this round size").
          - Dedup by (dominant_size, dominant_side) within 30 s.
        """
        if not self.d.get("enabled", True):
            return
        if not self.deque_d:
            return
        p = self.d
        window_s = int(p["window_s"])
        t_end = max(self.deque_d[-1][0], int(time.time() * 1000))
        t_start = t_end - window_s * 1000
        if t_end <= t_start:
            return

        min_qty = float(p.get("min_qty", 0.0))
        size_counts: Dict[str, int] = {}
        side_counts = {"BUY": 0, "SELL": 0}
        round_total = 0
        for entry in reversed(self.deque_d):
            ts, qty_canon, side, qty_f = entry
            if ts >= t_end:
                continue
            if ts < t_start:
                break
            if min_qty > 0.0 and qty_f < min_qty:
                continue
            round_total += 1
            size_counts[qty_canon] = size_counts.get(qty_canon, 0) + 1
            if side in side_counts:
                side_counts[side] += 1

        min_round_count = int(p["min_round_count"])
        if round_total < min_round_count:
            return

        dom_buy = side_counts["BUY"]
        dom_sell = side_counts["SELL"]
        dominant_side_count = max(dom_buy, dom_sell)
        side_conc = dominant_side_count / round_total
        if side_conc < float(p["side_concentration"]):
            return
        dominant_side = "BUY" if dom_buy >= dom_sell else "SELL"

        if not size_counts:
            return
        dominant_size, dominant_size_count = max(
            size_counts.items(), key=lambda kv: kv[1])
        if dominant_size_count < int(p["min_same_size_count"]):
            return

        # Median inter-trade interval among the dominant-size + dominant-side
        # trades. Filters out single-order sweeps that produce many round-qty
        # fills within the same millisecond.
        dominant_ts: List[int] = []
        for entry in reversed(self.deque_d):
            ts, qc, s, qf = entry
            if ts >= t_end:
                continue
            if ts < t_start:
                break
            if min_qty > 0.0 and qf < min_qty:
                continue
            if qc == dominant_size and s == dominant_side:
                dominant_ts.append(ts)
        dominant_ts.sort()
        if len(dominant_ts) < 2:
            median_interval_ms = 0
        else:
            gaps = [dominant_ts[i + 1] - dominant_ts[i]
                    for i in range(len(dominant_ts) - 1)]
            median_interval_ms = _median_int(gaps)
        min_iv = int(p.get("min_interval_ms", 0))
        if min_iv > 0 and (len(dominant_ts) < 2 or median_interval_ms < min_iv):
            return

        # Total in-window trades from deque_200ms (denominator). Apply the
        # same min_qty filter so the "fraction of all trades" stays consistent
        # with the round-only numerator.
        total_trades = 0
        for entry in reversed(self.deque_200ms):
            ts = entry[0]
            if ts >= t_end:
                continue
            if ts < t_start:
                break
            if min_qty > 0.0 and abs(entry[1]) < min_qty:
                continue
            total_trades += 1
        fraction = (dominant_size_count / total_trades) if total_trades > 0 else 0.0

        # Dedup by (dominant_size, dominant_side) within 30 s.
        cutoff = t_end - 30_000
        self.d_recent[:] = [d for d in self.d_recent if d["last_seen_ts"] >= cutoff]
        match = None
        for d in self.d_recent:
            if d["size"] == dominant_size and d["side"] == dominant_side:
                match = d
                break
        if match is not None:
            det_id = match["det_id"]
            first_ts = match["first_ts"]
            match["last_seen_ts"] = t_end
            is_update = True
        else:
            det_id = self._alloc_id()
            first_ts = t_end
            self.d_recent.append({
                "det_id": det_id, "size": dominant_size, "side": dominant_side,
                "first_ts": first_ts, "last_seen_ts": t_end,
            })
            is_update = False

        self.detection_d.emit({
            "det_id": det_id,
            "is_update": is_update,
            "side": dominant_side,
            "size": dominant_size,
            "size_count": dominant_size_count,
            "round_total": round_total,
            "total_trades": total_trades,
            "fraction": fraction,
            "side_concentration": side_conc,
            "median_interval_ms": median_interval_ms,
            "first_ts": first_ts,
            "last_ts": t_end,
            "window_first_ts": t_start,
            "window_last_ts": t_end,
        })


# ---------- trades model ----------

class TradesModel(QtCore.QAbstractTableModel):
    HEADERS = ["#", "Time (UTC)", "Side", "Price", "Qty", "Notional (USDT)", "Flags"]

    BUY_FG = QtGui.QColor("#1e8e3e")
    SELL_FG = QtGui.QColor("#c5221f")
    BUY_FG_FLAGGED = QtGui.QColor("#0a5a1f")
    SELL_FG_FLAGGED = QtGui.QColor("#8a1715")
    DARK_FG = QtGui.QColor("#101010")
    BUY_BG = QtGui.QColor(220, 255, 200)
    SELL_BG = QtGui.QColor(255, 220, 220)
    # Distinct gold/amber bg for trades flagged by a B-long detection that has
    # been promoted to 'confirmed'. Confirmation is the whole point of B-long
    # persistence tracking; the UI should make it visible at a glance.
    CONFIRMED_BG = QtGui.QColor(255, 232, 130)

    def __init__(self, max_rows: int = 50000):
        super().__init__()
        self.max_rows = max_rows
        self.rows: List[dict] = []
        self.idx_to_row: Dict[int, int] = {}

    def rowCount(self, parent=QtCore.QModelIndex()):
        return 0 if parent.isValid() else len(self.rows)

    def columnCount(self, parent=QtCore.QModelIndex()):
        return len(self.HEADERS)

    def headerData(self, sec, orient, role=Qt.ItemDataRole.DisplayRole):
        if role == Qt.ItemDataRole.DisplayRole and orient == Qt.Orientation.Horizontal:
            return self.HEADERS[sec]
        return None

    @staticmethod
    def _flags_text(t: dict) -> str:
        flags = t.get("mode_flags") or {}
        if not flags:
            return ""
        # Stable order: A first, then alphabetical.
        names = sorted(flags.keys(), key=lambda k: (0 if k == "A" else 1, k))
        parts = []
        for m in names:
            text = (flags[m] or {}).get("text", "")
            parts.append(f"{m}: {text}" if text else m)
        return " | ".join(parts)

    def data(self, idx, role=Qt.ItemDataRole.DisplayRole):
        if not idx.isValid():
            return None
        r, c = idx.row(), idx.column()
        if not (0 <= r < len(self.rows)):
            return None
        t = self.rows[r]
        flagged = bool(t.get("mode_flags"))
        if role == Qt.ItemDataRole.DisplayRole:
            if c == 0: return str(t["idx"])
            if c == 1: return fmt_ts(t["ts"])
            if c == 2: return t["side"]
            if c == 3: return t["price"]
            if c == 4: return t["qty"]
            if c == 5:
                try:
                    val = Decimal(t["price"]) * Decimal(t["qty"])
                    s = format(val, "f")
                    if "." in s:
                        s = s.rstrip("0").rstrip(".")
                    return s if s else "0"
                except Exception:
                    return ""
            if c == 6:
                return self._flags_text(t)
        elif role == Qt.ItemDataRole.BackgroundRole:
            if flagged:
                # Confirmed B-long takes visual priority -- it's the
                # primary detection event the user is monitoring for.
                blong = (t.get("mode_flags") or {}).get("B-long")
                if blong and blong.get("status") == "confirmed":
                    return QtGui.QBrush(self.CONFIRMED_BG)
                return QtGui.QBrush(self.BUY_BG if t["side"] == "BUY" else self.SELL_BG)
        elif role == Qt.ItemDataRole.ForegroundRole:
            if c == 2:
                if flagged:
                    return QtGui.QBrush(self.BUY_FG_FLAGGED if t["side"] == "BUY"
                                         else self.SELL_FG_FLAGGED)
                return QtGui.QBrush(self.BUY_FG if t["side"] == "BUY" else self.SELL_FG)
            if flagged:
                return QtGui.QBrush(self.DARK_FG)
        elif role == Qt.ItemDataRole.ToolTipRole:
            if flagged:
                return self._flags_text(t)
        return None

    def add_trades(self, trades: List[dict]):
        if not trades:
            return
        new_rows = list(reversed(trades))
        n = len(new_rows)
        self.beginInsertRows(QtCore.QModelIndex(), 0, n - 1)
        self.rows = new_rows + self.rows
        self.endInsertRows()
        if len(self.rows) > self.max_rows:
            start = self.max_rows
            end = len(self.rows) - 1
            self.beginRemoveRows(QtCore.QModelIndex(), start, end)
            del self.rows[self.max_rows:]
            self.endRemoveRows()
        self.idx_to_row = {t["idx"]: i for i, t in enumerate(self.rows)}

    def set_rows(self, trades_chronological: List[dict]):
        self.beginResetModel()
        display = trades_chronological[-self.max_rows:]
        self.rows = list(reversed(display))
        self.idx_to_row = {t["idx"]: i for i, t in enumerate(self.rows)}
        self.endResetModel()

    def update_flags_for_indices(self, indices: List[int]):
        for idx in indices:
            r = self.idx_to_row.get(idx)
            if r is not None and 0 <= r < len(self.rows):
                top = self.index(r, 0)
                bot = self.index(r, self.columnCount() - 1)
                self.dataChanged.emit(top, bot)

    def refresh_all(self):
        if self.rows:
            top = self.index(0, 0)
            bot = self.index(len(self.rows) - 1, self.columnCount() - 1)
            self.dataChanged.emit(top, bot)


class FlaggedFilterProxy(QtCore.QSortFilterProxyModel):
    def __init__(self):
        super().__init__()
        self._flagged_only = False

    def set_flagged_only(self, on: bool):
        if on != self._flagged_only:
            self._flagged_only = on
            self.invalidateFilter()

    def filterAcceptsRow(self, source_row, source_parent):
        if not self._flagged_only:
            return True
        model: TradesModel = self.sourceModel()
        if model is None:
            return True
        if 0 <= source_row < len(model.rows):
            return bool(model.rows[source_row].get("mode_flags"))
        return True


# ---------- Collapsible groupbox ----------

class CollapsibleBox(QtWidgets.QWidget):
    """Lightweight toggle-button + content-area, mimicking a collapsible groupbox."""

    def __init__(self, title: str = "", expanded: bool = True, parent=None):
        super().__init__(parent)
        self.toggle_btn = QtWidgets.QToolButton(text=title, checkable=True, checked=expanded)
        self.toggle_btn.setStyleSheet(
            "QToolButton { border: none; font-weight: bold; padding: 4px; }"
        )
        self.toggle_btn.setToolButtonStyle(Qt.ToolButtonStyle.ToolButtonTextBesideIcon)
        self.toggle_btn.setArrowType(
            Qt.ArrowType.DownArrow if expanded else Qt.ArrowType.RightArrow
        )
        self.toggle_btn.toggled.connect(self._on_toggle)
        self.content = QtWidgets.QFrame()
        self.content.setFrameShape(QtWidgets.QFrame.Shape.StyledPanel)
        self.content.setVisible(expanded)
        outer = QtWidgets.QVBoxLayout(self)
        outer.setContentsMargins(2, 2, 2, 2)
        outer.setSpacing(0)
        outer.addWidget(self.toggle_btn)
        outer.addWidget(self.content)

    def setContentLayout(self, layout: QtWidgets.QLayout):
        old = self.content.layout()
        if old is not None:
            QtWidgets.QWidget().setLayout(old)  # detach
        self.content.setLayout(layout)

    def _on_toggle(self, checked: bool):
        self.content.setVisible(checked)
        self.toggle_btn.setArrowType(
            Qt.ArrowType.DownArrow if checked else Qt.ArrowType.RightArrow
        )


# ---------- main window ----------

class MainWindow(QtWidgets.QMainWindow):
    MAX_FEED_ROWS = 50000
    MAX_DETECTION_ROWS = 1000
    MAX_B_DETECTION_ROWS = 500

    # Cross-thread signals to the analyzer.
    sig_analyzer_ingest = QtCore.pyqtSignal(list)
    sig_analyzer_reset_all = QtCore.pyqtSignal()
    sig_analyzer_clear_dets = QtCore.pyqtSignal()
    sig_analyzer_b_fast_params = QtCore.pyqtSignal(dict)
    sig_analyzer_b_short_params = QtCore.pyqtSignal(dict)
    sig_analyzer_b_long_params = QtCore.pyqtSignal(dict)
    sig_analyzer_c_params = QtCore.pyqtSignal(dict)
    sig_analyzer_d_params = QtCore.pyqtSignal(dict)

    def __init__(self):
        super().__init__()
        self.setWindowTitle("Binance TWAP Detector")
        self.resize(1700, 980)

        self.detector = TWAPDetector()
        self.worker: Optional[TwapWorker] = None
        self.paused: bool = False

        self.trades: Dict[int, dict] = {}
        # (ts_ms, idx) sorted by ts; populated alongside self.trades on ingest.
        # Used by _mark_trades_in_range for O(log N) window slicing instead of
        # the previous O(N) linear scan of self.trades.keys().
        self.trades_ts_sorted: List[Tuple[int, int]] = []
        self.next_idx = 0
        self.seen_agg_ids: Set[int] = set()
        self.last_seen_agg_id: int = 0

        # Coalesced feed-flag refresh: each detection emit accumulates
        # touched trade indices into _pending_flag_refresh and (re)arms a
        # single-shot 250 ms timer. The timer fires once per burst,
        # collapsing 10+ B-long emits-per-pass into a single redraw.
        self._pending_flag_refresh: Set[int] = set()
        self._refresh_flush_timer = QtCore.QTimer(self)
        self._refresh_flush_timer.setInterval(250)
        self._refresh_flush_timer.setSingleShot(True)
        self._refresh_flush_timer.timeout.connect(self._flush_pending_refresh)

        # ---- analyzer thread (always running) ----
        self.analyzer_thread = QtCore.QThread(self)
        self.analyzer_thread.setObjectName("BModeAnalyzer")
        self.analyzer = BModeAnalyzer()
        self.analyzer.moveToThread(self.analyzer_thread)
        self.analyzer_thread.started.connect(self.analyzer.start_timers)
        self.analyzer_thread.start()

        # Wire MainWindow -> analyzer (queued).
        self.sig_analyzer_ingest.connect(
            self.analyzer.ingest_trades, Qt.ConnectionType.QueuedConnection)
        self.sig_analyzer_reset_all.connect(
            self.analyzer.reset_all, Qt.ConnectionType.QueuedConnection)
        self.sig_analyzer_clear_dets.connect(
            self.analyzer.clear_detections, Qt.ConnectionType.QueuedConnection)
        self.sig_analyzer_b_fast_params.connect(
            self.analyzer.update_b_fast_params, Qt.ConnectionType.QueuedConnection)
        self.sig_analyzer_b_short_params.connect(
            self.analyzer.update_b_short_params, Qt.ConnectionType.QueuedConnection)
        self.sig_analyzer_b_long_params.connect(
            self.analyzer.update_b_long_params, Qt.ConnectionType.QueuedConnection)
        self.sig_analyzer_c_params.connect(
            self.analyzer.update_c_params, Qt.ConnectionType.QueuedConnection)
        self.sig_analyzer_d_params.connect(
            self.analyzer.update_d_params, Qt.ConnectionType.QueuedConnection)

        # Wire analyzer -> MainWindow (queued).
        self.analyzer.detection_b_fast.connect(
            self._on_det_b_fast, Qt.ConnectionType.QueuedConnection)
        self.analyzer.detection_b_short.connect(
            self._on_det_b_short, Qt.ConnectionType.QueuedConnection)
        self.analyzer.detection_b_long.connect(
            self._on_det_b_long, Qt.ConnectionType.QueuedConnection)
        self.analyzer.detection_c.connect(
            self._on_det_c, Qt.ConnectionType.QueuedConnection)
        self.analyzer.detection_d.connect(
            self._on_det_d, Qt.ConnectionType.QueuedConnection)

        # ---- common controls ----
        self.input_symbol = QtWidgets.QLineEdit("ETHUSDT")
        self.combo_market = QtWidgets.QComboBox()
        self.combo_market.addItems(["spot", "futures"])
        self.combo_market.setCurrentText("spot")
        self.input_n = QtWidgets.QSpinBox()
        self.input_n.setRange(0, 100000)
        self.input_n.setValue(5000)
        self.input_n.setSingleStep(1000)

        # Mode A widgets (created here so we can refer to them in apply).
        self.input_min_qty = QtWidgets.QDoubleSpinBox()
        self.input_min_qty.setDecimals(8); self.input_min_qty.setRange(0.0, 1e12)
        self.input_min_qty.setValue(0.0); self.input_min_qty.setSingleStep(0.1)
        self.input_min_run = QtWidgets.QSpinBox()
        self.input_min_run.setRange(2, 100); self.input_min_run.setValue(3)
        self.input_tol = QtWidgets.QSpinBox()
        self.input_tol.setRange(0, 60_000); self.input_tol.setValue(1000)
        self.input_tol.setSuffix(" ms"); self.input_tol.setSingleStep(100)
        self.input_size_tol = QtWidgets.QDoubleSpinBox()
        self.input_size_tol.setDecimals(2); self.input_size_tol.setRange(0.0, 10.0)
        self.input_size_tol.setValue(0.0); self.input_size_tol.setSingleStep(0.1)
        self.input_size_tol.setSuffix(" %")
        self.input_min_interval = QtWidgets.QSpinBox()
        self.input_min_interval.setRange(0, 600_000)
        self.input_min_interval.setValue(500)
        self.input_min_interval.setSingleStep(100)
        self.input_min_interval.setSuffix(" ms")
        self.input_min_interval.setToolTip(
            "Reject runs whose median inter-trade interval is below this. "
            "Filters out single-order sweeps, maker burst-fills, and aggTrade "
            "artifacts that aren't real TWAPs. Changing this value clears "
            "existing Mode A detections."
        )

        # B-mode widgets.
        (self.bf_enabled, self.bf_window, self.bf_bucket, self.bf_pass,
         self.bf_snr, self.bf_lo, self.bf_hi, self.bf_min_qty
         ) = self._make_bfast_widgets()
        (self.bs_enabled, self.bs_window, self.bs_bucket, self.bs_pass,
         self.bs_snr, self.bs_lo, self.bs_hi, self.bs_min_qty
         ) = self._make_bshort_widgets()
        (self.bl_enabled, self.bl_window, self.bl_bucket, self.bl_pass,
         self.bl_snr, self.bl_lo, self.bl_hi, self.bl_persist, self.bl_min_qty
         ) = self._make_blong_widgets()
        (self.c_enabled, self.c_window, self.c_pass, self.c_baseline,
         self.c_cvd, self.c_z, self.c_min_qty
         ) = self._make_modec_widgets()
        (self.d_enabled, self.d_window, self.d_pass, self.d_min_round,
         self.d_side_conc, self.d_min_same, self.d_min_qty, self.d_min_interval
         ) = self._make_moded_widgets()

        # Buttons.
        self.btn_start = QtWidgets.QPushButton("Start")
        self.btn_pause = QtWidgets.QPushButton("Pause")
        self.btn_stop = QtWidgets.QPushButton("Stop")
        self.btn_apply = QtWidgets.QPushButton("Re-scan (Mode A)")
        self.btn_clear = QtWidgets.QPushButton("Clear")
        self.btn_pause.setEnabled(False)
        self.btn_stop.setEnabled(False)

        self.chk_flagged_only = QtWidgets.QCheckBox("Show flagged only")

        self.status_lbl = QtWidgets.QLabel("Idle.")
        self.status_lbl.setWordWrap(True)
        self.status_lbl.setMinimumWidth(360)
        self.live_indicator = QtWidgets.QLabel("● OFF")
        self.live_indicator.setStyleSheet("color: gray; font-weight: bold;")
        self.stats_lbl = QtWidgets.QLabel("trades=0  A=0  Bf=0  Bs=0  Bl=0")

        # ---- feed model + view ----
        self.feed_model = TradesModel(self.MAX_FEED_ROWS)
        self.feed_proxy = FlaggedFilterProxy()
        self.feed_proxy.setSourceModel(self.feed_model)
        self.feed_view = QtWidgets.QTableView()
        self.feed_view.setModel(self.feed_proxy)
        self.feed_view.setEditTriggers(QtWidgets.QAbstractItemView.EditTrigger.NoEditTriggers)
        self.feed_view.setSelectionBehavior(QtWidgets.QAbstractItemView.SelectionBehavior.SelectRows)
        self.feed_view.verticalHeader().setVisible(False)
        fh = self.feed_view.horizontalHeader()
        fh.setSectionResizeMode(QtWidgets.QHeaderView.ResizeMode.ResizeToContents)
        fh.setStretchLastSection(True)

        # ---- detection tables ----
        self.det_tbl_a = self._make_det_table_a()
        self.det_row_by_key: Dict[tuple, int] = {}
        self.det_count_a = 0

        self.det_tbl_bf = self._make_det_table_bshort_or_fast(prefix="B-fast")
        self.det_tbl_bs = self._make_det_table_bshort_or_fast(prefix="B-short")
        self.det_tbl_bl = self._make_det_table_blong()
        self.det_row_bf: Dict[int, int] = {}  # det_id -> row
        self.det_row_bs: Dict[int, int] = {}
        self.det_row_bl: Dict[int, int] = {}
        self.det_row_c: Dict[int, int] = {}
        self.det_row_d: Dict[int, int] = {}
        self.det_count_bf = 0
        self.det_count_bs = 0
        self.det_count_bl = 0
        self.det_count_c = 0
        self.det_count_d = 0

        # Stage-3/4 placeholder tabs (empty tables with appropriate columns).
        self.det_tbl_c = QtWidgets.QTableWidget(0, 8)
        self.det_tbl_c.setHorizontalHeaderLabels(
            ["First (UTC)", "Last (UTC)", "Side", "CVD slope", "Mean size",
             "Size z", "Total signed vol", "Passive %"]
        )
        self._style_table(self.det_tbl_c)
        self.det_tbl_d = QtWidgets.QTableWidget(0, 8)
        self.det_tbl_d.setHorizontalHeaderLabels(
            ["First (UTC)", "Last (UTC)", "Side", "Interval", "Round size",
             "Count of size", "Round / total", "Total round"]
        )
        self._style_table(self.det_tbl_d)

        # Tabs.
        self.det_tabs = QtWidgets.QTabWidget()
        self.det_tabs.addTab(self._wrap(self.det_tbl_a), "Mode A (strict)")
        self.det_tabs.addTab(self._wrap(self.det_tbl_bf), "B-fast")
        self.det_tabs.addTab(self._wrap(self.det_tbl_bs), "B-short")
        self.det_tabs.addTab(self._wrap(self.det_tbl_bl), "B-long")
        self.det_tabs.addTab(self._wrap(self.det_tbl_c), "C — sustained flow")
        self.det_tabs.addTab(self._wrap(self.det_tbl_d), "D — round-number bursts")

        # ---- left panel layout ----
        left_inner = QtWidgets.QWidget()
        left_l = QtWidgets.QVBoxLayout(left_inner)
        left_l.setContentsMargins(4, 4, 4, 4)

        common_box = self._build_common_box()
        left_l.addWidget(common_box)
        left_l.addWidget(self._build_mode_a_box())
        left_l.addWidget(self._build_bfast_box())
        left_l.addWidget(self._build_bshort_box())
        left_l.addWidget(self._build_blong_box())
        left_l.addWidget(self._build_modeC_box())
        left_l.addWidget(self._build_modeD_box())

        btns_row1 = QtWidgets.QHBoxLayout()
        btns_row1.addWidget(self.btn_start)
        btns_row1.addWidget(self.btn_pause)
        btns_row1.addWidget(self.btn_stop)
        btn_box1 = QtWidgets.QWidget(); btn_box1.setLayout(btns_row1)
        left_l.addWidget(btn_box1)

        btns_row2 = QtWidgets.QHBoxLayout()
        btns_row2.addWidget(self.btn_apply)
        btns_row2.addWidget(self.btn_clear)
        btn_box2 = QtWidgets.QWidget(); btn_box2.setLayout(btns_row2)
        left_l.addWidget(btn_box2)

        left_l.addWidget(self.chk_flagged_only)

        status_form = QtWidgets.QFormLayout()
        status_form.addRow("Status:", self.status_lbl)
        status_form.addRow("Live:", self.live_indicator)
        status_form.addRow("", self.stats_lbl)
        status_w = QtWidgets.QWidget(); status_w.setLayout(status_form)
        left_l.addWidget(status_w)
        left_l.addStretch(1)

        scroll = QtWidgets.QScrollArea()
        scroll.setWidget(left_inner)
        scroll.setWidgetResizable(True)
        scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        scroll.setMinimumWidth(360)

        # ---- right panel ----
        splitter = QtWidgets.QSplitter(Qt.Orientation.Vertical)
        feed_box = QtWidgets.QGroupBox("Trade feed (newest first)")
        fl = QtWidgets.QVBoxLayout(feed_box)
        fl.addWidget(self.feed_view)
        det_outer = QtWidgets.QGroupBox("Detections")
        dl = QtWidgets.QVBoxLayout(det_outer)
        dl.addWidget(self.det_tabs)
        splitter.addWidget(feed_box)
        splitter.addWidget(det_outer)
        splitter.setStretchFactor(0, 3)
        splitter.setStretchFactor(1, 2)

        h = QtWidgets.QHBoxLayout()
        h.addWidget(scroll, 0)
        h.addWidget(splitter, 1)
        central = QtWidgets.QWidget(); central.setLayout(h)
        self.setCentralWidget(central)

        # ---- signals ----
        self.btn_start.clicked.connect(self.on_start)
        self.btn_pause.clicked.connect(self.on_pause_resume)
        self.btn_stop.clicked.connect(self.on_stop)
        self.btn_apply.clicked.connect(self.on_rescan)
        self.btn_clear.clicked.connect(self.on_clear)
        self.chk_flagged_only.toggled.connect(self.feed_proxy.set_flagged_only)

        self._rescan_timer = QtCore.QTimer(self)
        self._rescan_timer.setInterval(400)
        self._rescan_timer.setSingleShot(True)
        self._rescan_timer.timeout.connect(self.on_rescan)
        for w in (self.input_min_qty, self.input_min_run, self.input_tol,
                  self.input_size_tol, self.input_min_interval):
            w.valueChanged.connect(lambda *_: self._rescan_timer.start())

        # B-mode param changes apply immediately to the analyzer.
        for w in (self.bf_enabled,):
            w.toggled.connect(lambda *_: self._push_bfast_params())
        for w in (self.bf_window, self.bf_bucket, self.bf_pass, self.bf_snr,
                  self.bf_lo, self.bf_hi, self.bf_min_qty):
            w.valueChanged.connect(lambda *_: self._push_bfast_params())
        for w in (self.bs_enabled,):
            w.toggled.connect(lambda *_: self._push_bshort_params())
        for w in (self.bs_window, self.bs_bucket, self.bs_pass, self.bs_snr,
                  self.bs_lo, self.bs_hi, self.bs_min_qty):
            w.valueChanged.connect(lambda *_: self._push_bshort_params())
        for w in (self.bl_enabled,):
            w.toggled.connect(lambda *_: self._push_blong_params())
        for w in (self.bl_window, self.bl_bucket, self.bl_pass, self.bl_snr,
                  self.bl_lo, self.bl_hi, self.bl_persist, self.bl_min_qty):
            w.valueChanged.connect(lambda *_: self._push_blong_params())
        for w in (self.c_enabled,):
            w.toggled.connect(lambda *_: self._push_modec_params())
        for w in (self.c_window, self.c_pass, self.c_baseline, self.c_cvd,
                  self.c_z, self.c_min_qty):
            w.valueChanged.connect(lambda *_: self._push_modec_params())
        for w in (self.d_enabled,):
            w.toggled.connect(lambda *_: self._push_moded_params())
        for w in (self.d_window, self.d_pass, self.d_min_round,
                  self.d_side_conc, self.d_min_same, self.d_min_qty,
                  self.d_min_interval):
            w.valueChanged.connect(lambda *_: self._push_moded_params())

        self._apply_detector_params()
        # Push initial B/C/D params so analyzer respects UI defaults from the start.
        self._push_bfast_params()
        self._push_bshort_params()
        self._push_blong_params()
        self._push_modec_params()
        self._push_moded_params()

    # ---- table builders ----

    @staticmethod
    def _style_table(tbl: QtWidgets.QTableWidget):
        h = tbl.horizontalHeader()
        h.setSectionResizeMode(QtWidgets.QHeaderView.ResizeMode.ResizeToContents)
        h.setStretchLastSection(True)
        tbl.verticalHeader().setVisible(False)
        tbl.setEditTriggers(QtWidgets.QAbstractItemView.EditTrigger.NoEditTriggers)
        tbl.setSelectionBehavior(QtWidgets.QAbstractItemView.SelectionBehavior.SelectRows)

    @staticmethod
    def _wrap(widget: QtWidgets.QWidget) -> QtWidgets.QWidget:
        w = QtWidgets.QWidget()
        l = QtWidgets.QVBoxLayout(w)
        l.setContentsMargins(0, 0, 0, 0)
        l.addWidget(widget)
        return w

    def _make_det_table_a(self) -> QtWidgets.QTableWidget:
        tbl = QtWidgets.QTableWidget(0, 6)
        tbl.setHorizontalHeaderLabels(
            ["First seen (UTC)", "Side", "Qty", "Interval", "Count", "Last seen"]
        )
        self._style_table(tbl)
        return tbl

    def _make_det_table_bshort_or_fast(self, prefix: str) -> QtWidgets.QTableWidget:
        tbl = QtWidgets.QTableWidget(0, 6)
        tbl.setHorizontalHeaderLabels(
            ["First (UTC)", "Last (UTC)", "Side", "Period (s)", "Freq (Hz)", "SNR"]
        )
        self._style_table(tbl)
        return tbl

    def _make_det_table_blong(self) -> QtWidgets.QTableWidget:
        tbl = QtWidgets.QTableWidget(0, 8)
        tbl.setHorizontalHeaderLabels(
            ["First seen", "Last seen", "Side", "Period (s)",
             "Freq (Hz)", "SNR", "Persist", "Status"]
        )
        self._style_table(tbl)
        return tbl

    # ---- B-mode widget factories ----

    @staticmethod
    def _make_min_qty_widget() -> QtWidgets.QDoubleSpinBox:
        mq = QtWidgets.QDoubleSpinBox()
        mq.setDecimals(8); mq.setRange(0.0, 1e12)
        mq.setValue(0.5); mq.setSingleStep(0.1)
        return mq

    def _make_bfast_widgets(self):
        en = QtWidgets.QCheckBox("Enabled"); en.setChecked(True)
        win = QtWidgets.QSpinBox(); win.setRange(15, 120); win.setValue(30); win.setSuffix(" s")
        buc = QtWidgets.QSpinBox(); buc.setRange(25, 200); buc.setValue(50); buc.setSuffix(" ms")
        ps = QtWidgets.QDoubleSpinBox(); ps.setDecimals(1); ps.setRange(0.5, 60.0)
        ps.setValue(2.0); ps.setSingleStep(0.5); ps.setSuffix(" s")
        snr = QtWidgets.QDoubleSpinBox(); snr.setDecimals(1); snr.setRange(1.0, 100.0)
        snr.setValue(12.0); snr.setSingleStep(0.5)
        lo = QtWidgets.QDoubleSpinBox(); lo.setDecimals(3); lo.setRange(0.001, 50.0)
        lo.setValue(0.5); lo.setSingleStep(0.05); lo.setSuffix(" Hz")
        hi = QtWidgets.QDoubleSpinBox(); hi.setDecimals(3); hi.setRange(0.01, 50.0)
        hi.setValue(5.0); hi.setSingleStep(0.5); hi.setSuffix(" Hz")
        mq = self._make_min_qty_widget()
        return en, win, buc, ps, snr, lo, hi, mq

    def _make_bshort_widgets(self):
        en = QtWidgets.QCheckBox("Enabled"); en.setChecked(True)
        win = QtWidgets.QSpinBox(); win.setRange(1, 30); win.setValue(5); win.setSuffix(" min")
        buc = QtWidgets.QSpinBox(); buc.setRange(100, 1000); buc.setValue(200); buc.setSuffix(" ms")
        ps = QtWidgets.QDoubleSpinBox(); ps.setDecimals(1); ps.setRange(1.0, 120.0)
        ps.setValue(5.0); ps.setSingleStep(1.0); ps.setSuffix(" s")
        snr = QtWidgets.QDoubleSpinBox(); snr.setDecimals(1); snr.setRange(1.0, 100.0)
        snr.setValue(10.0); snr.setSingleStep(0.5)
        lo = QtWidgets.QDoubleSpinBox(); lo.setDecimals(4); lo.setRange(0.001, 25.0)
        lo.setValue(0.05); lo.setSingleStep(0.01); lo.setSuffix(" Hz")
        hi = QtWidgets.QDoubleSpinBox(); hi.setDecimals(3); hi.setRange(0.01, 25.0)
        hi.setValue(1.0); hi.setSingleStep(0.5); hi.setSuffix(" Hz")
        mq = self._make_min_qty_widget()
        return en, win, buc, ps, snr, lo, hi, mq

    def _make_blong_widgets(self):
        en = QtWidgets.QCheckBox("Enabled"); en.setChecked(True)
        win = QtWidgets.QSpinBox(); win.setRange(10, 60); win.setValue(30); win.setSuffix(" min")
        buc = QtWidgets.QSpinBox(); buc.setRange(100, 1000); buc.setValue(200); buc.setSuffix(" ms")
        ps = QtWidgets.QDoubleSpinBox(); ps.setDecimals(1); ps.setRange(5.0, 600.0)
        ps.setValue(30.0); ps.setSingleStep(5.0); ps.setSuffix(" s")
        snr = QtWidgets.QDoubleSpinBox(); snr.setDecimals(1); snr.setRange(1.0, 100.0)
        snr.setValue(6.0); snr.setSingleStep(0.5)
        lo = QtWidgets.QDoubleSpinBox(); lo.setDecimals(4); lo.setRange(0.001, 25.0)
        lo.setValue(0.005); lo.setSingleStep(0.005); lo.setSuffix(" Hz")
        hi = QtWidgets.QDoubleSpinBox(); hi.setDecimals(3); hi.setRange(0.01, 25.0)
        hi.setValue(0.2); hi.setSingleStep(0.1); hi.setSuffix(" Hz")
        persist = QtWidgets.QSpinBox(); persist.setRange(2, 200); persist.setValue(15)
        mq = self._make_min_qty_widget()
        return en, win, buc, ps, snr, lo, hi, persist, mq

    def _make_modec_widgets(self):
        en = QtWidgets.QCheckBox("Enabled"); en.setChecked(True)
        win = QtWidgets.QSpinBox(); win.setRange(1, 30); win.setValue(5); win.setSuffix(" min")
        ps = QtWidgets.QDoubleSpinBox(); ps.setDecimals(1); ps.setRange(1.0, 120.0)
        ps.setValue(10.0); ps.setSingleStep(1.0); ps.setSuffix(" s")
        # Baseline capped at deque_200ms size (60 min).
        bl = QtWidgets.QSpinBox(); bl.setRange(10, 60); bl.setValue(60); bl.setSuffix(" min")
        cvd = QtWidgets.QDoubleSpinBox(); cvd.setDecimals(3); cvd.setRange(0.001, 100.0)
        cvd.setValue(0.5); cvd.setSingleStep(0.05); cvd.setSuffix(" %/min")
        z = QtWidgets.QDoubleSpinBox(); z.setDecimals(2); z.setRange(-10.0, 10.0)
        z.setValue(-1.5); z.setSingleStep(0.1)
        mq = self._make_min_qty_widget()
        return en, win, ps, bl, cvd, z, mq

    def _make_moded_widgets(self):
        en = QtWidgets.QCheckBox("Enabled"); en.setChecked(True)
        # Window capped at deque_d size (60 min).
        win = QtWidgets.QSpinBox(); win.setRange(1, 60); win.setValue(10); win.setSuffix(" min")
        ps = QtWidgets.QDoubleSpinBox(); ps.setDecimals(1); ps.setRange(1.0, 120.0)
        ps.setValue(10.0); ps.setSingleStep(1.0); ps.setSuffix(" s")
        mr = QtWidgets.QSpinBox(); mr.setRange(3, 100000); mr.setValue(100)
        mr.setSingleStep(10)
        sc = QtWidgets.QDoubleSpinBox(); sc.setDecimals(2); sc.setRange(0.50, 1.00)
        sc.setValue(0.80); sc.setSingleStep(0.05); sc.setSuffix(" frac")
        ms = QtWidgets.QSpinBox(); ms.setRange(2, 100000); ms.setValue(40)
        ms.setSingleStep(5)
        mq = self._make_min_qty_widget()
        mi = QtWidgets.QSpinBox()
        mi.setRange(0, 600_000); mi.setValue(500); mi.setSingleStep(100)
        mi.setSuffix(" ms")
        mi.setToolTip(
            "Reject bursts whose median inter-trade interval (within the "
            "dominant-size + dominant-side trades) is below this. Filters "
            "out single-order sweeps reported as multiple round-qty fills."
        )
        return en, win, ps, mr, sc, ms, mq, mi

    # ---- box builders ----

    def _build_common_box(self) -> CollapsibleBox:
        f = QtWidgets.QFormLayout()
        f.addRow("Symbol:", self.input_symbol)
        f.addRow("Market:", self.combo_market)
        f.addRow("Historical N (≤1e5):", self.input_n)
        box = CollapsibleBox("Source", expanded=True)
        box.setContentLayout(f)
        return box

    def _build_mode_a_box(self) -> CollapsibleBox:
        f = QtWidgets.QFormLayout()
        f.addRow("Min qty (token):", self.input_min_qty)
        f.addRow("Min run length:", self.input_min_run)
        f.addRow("Time tolerance:", self.input_tol)
        f.addRow("Min interval:", self.input_min_interval)
        f.addRow("Size tolerance:", self.input_size_tol)
        box = CollapsibleBox("Mode A — strict equally-spaced", expanded=True)
        box.setContentLayout(f)
        return box

    @staticmethod
    def _make_desc_label(text: str) -> QtWidgets.QLabel:
        lbl = QtWidgets.QLabel(text)
        lbl.setWordWrap(True)
        lbl.setStyleSheet("font-style: italic; color: #777; padding: 2px 0 6px 0;")
        return lbl

    def _build_bfast_box(self) -> CollapsibleBox:
        f = QtWidgets.QFormLayout()
        f.addRow(self._make_desc_label(
            "Sub-second / HFT-paced TWAPs (period 0.2 s – 2 s)."))
        f.addRow(self.bf_enabled)
        f.addRow("Window:", self.bf_window)
        f.addRow("Bucket:", self.bf_bucket)
        f.addRow("Pass interval:", self.bf_pass)
        f.addRow("SNR threshold:", self.bf_snr)
        f.addRow("Freq low:", self.bf_lo)
        f.addRow("Freq high:", self.bf_hi)
        f.addRow("Min qty (token):", self.bf_min_qty)
        box = CollapsibleBox("Mode B-fast — sub-second TWAPs (FFT)", expanded=False)
        box.setContentLayout(f)
        return box

    def _build_bshort_box(self) -> CollapsibleBox:
        f = QtWidgets.QFormLayout()
        f.addRow(self._make_desc_label(
            "Medium TWAPs (period 1 s – 20 s) — fast retail bots."))
        f.addRow(self.bs_enabled)
        f.addRow("Window:", self.bs_window)
        f.addRow("Bucket:", self.bs_bucket)
        f.addRow("Pass interval:", self.bs_pass)
        f.addRow("SNR threshold:", self.bs_snr)
        f.addRow("Freq low:", self.bs_lo)
        f.addRow("Freq high:", self.bs_hi)
        f.addRow("Min qty (token):", self.bs_min_qty)
        box = CollapsibleBox("Mode B-short — medium-period TWAPs (FFT)", expanded=False)
        box.setContentLayout(f)
        return box

    def _build_blong_box(self) -> CollapsibleBox:
        f = QtWidgets.QFormLayout()
        f.addRow(self._make_desc_label(
            "Slow institutional TWAPs (period 2 s – 200 s) — multi-hour to multi-day "
            "execution. Primary detector for large whale activity."))
        f.addRow(self.bl_enabled)
        f.addRow("Window:", self.bl_window)
        f.addRow("Bucket:", self.bl_bucket)
        f.addRow("Pass interval:", self.bl_pass)
        f.addRow("SNR threshold:", self.bl_snr)
        f.addRow("Freq low:", self.bl_lo)
        f.addRow("Freq high:", self.bl_hi)
        f.addRow("Min persistence:", self.bl_persist)
        f.addRow("Min qty (token):", self.bl_min_qty)
        box = CollapsibleBox("Mode B-long — slow institutional TWAPs (FFT + persistence)",
                             expanded=False)
        box.setContentLayout(f)
        return box

    def _build_modeC_box(self) -> CollapsibleBox:
        f = QtWidgets.QFormLayout()
        f.addRow(self._make_desc_label(
            "Sustained one-sided pressure not necessarily periodic "
            "(large flow, small slices)."))
        f.addRow(self.c_enabled)
        f.addRow("Window:", self.c_window)
        f.addRow("Pass interval:", self.c_pass)
        f.addRow("Size baseline:", self.c_baseline)
        f.addRow("CVD threshold:", self.c_cvd)
        f.addRow("Size z threshold:", self.c_z)
        f.addRow("Min qty (token):", self.c_min_qty)
        box = CollapsibleBox("Mode C — sustained flow clustering", expanded=False)
        box.setContentLayout(f)
        return box

    def _build_modeD_box(self) -> CollapsibleBox:
        f = QtWidgets.QFormLayout()
        f.addRow(self._make_desc_label(
            "Round-number sizes — hand-rolled or third-party algos."))
        f.addRow(self.d_enabled)
        f.addRow("Window:", self.d_window)
        f.addRow("Pass interval:", self.d_pass)
        f.addRow("Min round count:", self.d_min_round)
        f.addRow("Side concentration:", self.d_side_conc)
        f.addRow("Min same-size count:", self.d_min_same)
        f.addRow("Min qty (token):", self.d_min_qty)
        f.addRow("Min interval:", self.d_min_interval)
        box = CollapsibleBox("Mode D — round-number bursts", expanded=False)
        box.setContentLayout(f)
        return box

    # ---- params ----

    def _apply_detector_params(self):
        self.detector.min_qty = float(self.input_min_qty.value())
        self.detector.min_run = int(self.input_min_run.value())
        self.detector.tol_ms = int(self.input_tol.value())
        self.detector.size_tol_pct = float(self.input_size_tol.value())
        self.detector.min_interval_ms = int(self.input_min_interval.value())

    def _push_bfast_params(self):
        p = {
            "enabled": self.bf_enabled.isChecked(),
            "window_s": int(self.bf_window.value()),
            "bucket_ms": int(self.bf_bucket.value()),
            "pass_interval_s": float(self.bf_pass.value()),
            "snr_thresh": float(self.bf_snr.value()),
            "freq_lo_hz": float(self.bf_lo.value()),
            "freq_hi_hz": float(self.bf_hi.value()),
            "min_qty": float(self.bf_min_qty.value()),
        }
        self.sig_analyzer_b_fast_params.emit(p)

    def _push_bshort_params(self):
        p = {
            "enabled": self.bs_enabled.isChecked(),
            "window_s": int(self.bs_window.value()) * 60,
            "bucket_ms": int(self.bs_bucket.value()),
            "pass_interval_s": float(self.bs_pass.value()),
            "snr_thresh": float(self.bs_snr.value()),
            "freq_lo_hz": float(self.bs_lo.value()),
            "freq_hi_hz": float(self.bs_hi.value()),
            "min_qty": float(self.bs_min_qty.value()),
        }
        self.sig_analyzer_b_short_params.emit(p)

    def _push_blong_params(self):
        p = {
            "enabled": self.bl_enabled.isChecked(),
            "window_s": int(self.bl_window.value()) * 60,
            "bucket_ms": int(self.bl_bucket.value()),
            "pass_interval_s": float(self.bl_pass.value()),
            "snr_thresh": float(self.bl_snr.value()),
            "freq_lo_hz": float(self.bl_lo.value()),
            "freq_hi_hz": float(self.bl_hi.value()),
            "min_persistence": int(self.bl_persist.value()),
            "min_qty": float(self.bl_min_qty.value()),
        }
        self.sig_analyzer_b_long_params.emit(p)

    def _push_modec_params(self):
        p = {
            "enabled": self.c_enabled.isChecked(),
            "window_s": int(self.c_window.value()) * 60,
            "pass_interval_s": float(self.c_pass.value()),
            "baseline_s": int(self.c_baseline.value()) * 60,
            "cvd_pct_per_min": float(self.c_cvd.value()),
            "z_thresh": float(self.c_z.value()),
            "min_qty": float(self.c_min_qty.value()),
        }
        self.sig_analyzer_c_params.emit(p)

    def _push_moded_params(self):
        p = {
            "enabled": self.d_enabled.isChecked(),
            "window_s": int(self.d_window.value()) * 60,
            "pass_interval_s": float(self.d_pass.value()),
            "min_round_count": int(self.d_min_round.value()),
            "side_concentration": float(self.d_side_conc.value()),
            "min_same_size_count": int(self.d_min_same.value()),
            "min_qty": float(self.d_min_qty.value()),
            "min_interval_ms": int(self.d_min_interval.value()),
        }
        self.sig_analyzer_d_params.emit(p)

    # ---- start / stop / pause / resume ----

    def on_start(self):
        symbol = normalize_symbol(self.input_symbol.text())
        if not symbol:
            self.status_lbl.setText("Enter a symbol like BTCUSDT")
            return
        market = self.combo_market.currentText()
        n = int(self.input_n.value())
        # full reset
        self.detector.reset()
        self.trades.clear()
        self.trades_ts_sorted.clear()
        self.next_idx = 0
        self.seen_agg_ids.clear()
        self.last_seen_agg_id = 0
        self._pending_flag_refresh.clear()
        self._refresh_flush_timer.stop()
        self.feed_model.set_rows([])
        self._reset_all_det_tables()
        self._update_stats()
        self._apply_detector_params()
        self.paused = False
        # Reset analyzer state and re-push current params (in case user
        # changed them while idle).
        self.sig_analyzer_reset_all.emit()
        self._push_bfast_params()
        self._push_bshort_params()
        self._push_blong_params()
        self._push_modec_params()
        self._push_moded_params()

        self._spawn_worker(symbol, market, n, gap_fill_from_id=None)
        self._set_running_buttons()
        self.live_indicator.setText("● connecting")
        self.live_indicator.setStyleSheet("color: orange; font-weight: bold;")

    def on_pause_resume(self):
        if self.paused:
            self._do_resume()
        else:
            self._do_pause()

    def _do_pause(self):
        if self.worker is None:
            return
        self.status_lbl.setText("Pausing (closing WS, keeping state)...")
        self.worker.request_stop()
        self.worker.wait(5000)
        self.worker = None
        self.paused = True
        self.btn_pause.setText("Resume")
        self.btn_start.setEnabled(False)
        self.btn_pause.setEnabled(True)
        self.btn_stop.setEnabled(True)
        self.live_indicator.setText("● PAUSED")
        self.live_indicator.setStyleSheet("color: #b58900; font-weight: bold;")

    def _do_resume(self):
        symbol = normalize_symbol(self.input_symbol.text())
        market = self.combo_market.currentText()
        gap_from = max(1, self.last_seen_agg_id + 1)
        self.paused = False
        self._spawn_worker(symbol, market, n=0, gap_fill_from_id=gap_from)
        self.btn_pause.setText("Pause")
        self._set_running_buttons()
        self.live_indicator.setText("● connecting")
        self.live_indicator.setStyleSheet("color: orange; font-weight: bold;")

    def _spawn_worker(self, symbol: str, market: str, n: int,
                      gap_fill_from_id: Optional[int]):
        self.worker = TwapWorker(symbol, market, n, gap_fill_from_id=gap_fill_from_id)
        self.worker.progress.connect(self._on_progress, Qt.ConnectionType.QueuedConnection)
        self.worker.historical_progress.connect(self._on_hist_progress, Qt.ConnectionType.QueuedConnection)
        self.worker.historical_done.connect(self._on_historical_done, Qt.ConnectionType.QueuedConnection)
        self.worker.gap_filled.connect(self._on_gap_filled, Qt.ConnectionType.QueuedConnection)
        self.worker.live_trade.connect(self._on_live_trade, Qt.ConnectionType.QueuedConnection)
        self.worker.started_live.connect(self._on_started_live, Qt.ConnectionType.QueuedConnection)
        self.worker.ws_status.connect(self._on_progress, Qt.ConnectionType.QueuedConnection)
        self.worker.failed.connect(self._on_failed, Qt.ConnectionType.QueuedConnection)
        self.worker.start()

    def _set_running_buttons(self):
        self.btn_start.setEnabled(False)
        self.btn_pause.setEnabled(True)
        self.btn_stop.setEnabled(True)

    def on_stop(self):
        if self.worker is not None:
            self.status_lbl.setText("Stopping...")
            self.worker.request_stop()
            self.worker.wait(5000)
            self.worker = None
        self.paused = False
        self.btn_pause.setText("Pause")
        self.btn_start.setEnabled(True)
        self.btn_pause.setEnabled(False)
        self.btn_stop.setEnabled(False)
        self.live_indicator.setText("● OFF")
        self.live_indicator.setStyleSheet("color: gray; font-weight: bold;")

    def on_clear(self):
        # Clear all flag entries and all detection tables. Keep trades and deques.
        for t in self.trades.values():
            t["mode_flags"] = None
        self.feed_model.set_rows(list(self.trades.values()))
        self._reset_all_det_tables()
        self.sig_analyzer_clear_dets.emit()
        self._update_stats()

    def _reset_all_det_tables(self):
        self.det_tbl_a.setRowCount(0)
        self.det_row_by_key.clear()
        self.det_count_a = 0
        self.det_tbl_bf.setRowCount(0)
        self.det_row_bf.clear()
        self.det_count_bf = 0
        self.det_tbl_bs.setRowCount(0)
        self.det_row_bs.clear()
        self.det_count_bs = 0
        self.det_tbl_bl.setRowCount(0)
        self.det_row_bl.clear()
        self.det_count_bl = 0
        self.det_tbl_c.setRowCount(0)
        self.det_row_c.clear()
        self.det_count_c = 0
        self.det_tbl_d.setRowCount(0)
        self.det_row_d.clear()
        self.det_count_d = 0

    def on_rescan(self):
        # Mode A only: replay through detector A with current params, leave
        # B/C/D detections and analyzer state alone.
        self._apply_detector_params()
        if not self.trades:
            return
        self.detector.reset()
        for t in self.trades.values():
            flags = t.get("mode_flags")
            if flags:
                flags.pop("A", None)
                if not flags:
                    t["mode_flags"] = None
        self.det_tbl_a.setRowCount(0)
        self.det_row_by_key.clear()
        self.det_count_a = 0
        for i in sorted(self.trades.keys()):
            t = self.trades[i]
            det = self.detector.add_trade(t["idx"], t["ts"], t["qty_canon"],
                                          t["side"], t["qty_f"])
            if det:
                self._apply_detection_a(det)
        self.feed_model.refresh_all()
        self._update_stats()

    # ---- ingestion ----

    def _make_trade(self, raw: dict) -> dict:
        ts = int(raw["T"])
        p = str(raw["p"])
        q = str(raw["q"])
        m = bool(raw["m"])
        side = "SELL" if m else "BUY"
        qty_canon = canon_qty(q)
        try:
            qty_f = float(Decimal(q))
        except Exception:
            qty_f = 0.0
        idx = self.next_idx
        self.next_idx += 1
        return {
            "idx": idx,
            "ts": ts,
            "price": p,
            "qty": q,
            "qty_canon": qty_canon,
            "qty_f": qty_f,
            "is_round": is_round_qty(qty_canon),
            "side": side,
            "is_buyer_maker": m,
            "agg_id": int(raw.get("a", -1)),
            "mode_flags": None,
        }

    def _accept_raw(self, raw: dict) -> Optional[dict]:
        try:
            aid = int(raw.get("a", -1))
        except Exception:
            aid = -1
        if aid != -1 and aid in self.seen_agg_ids:
            return None
        t = self._make_trade(raw)
        if aid != -1:
            self.seen_agg_ids.add(aid)
            if aid > self.last_seen_agg_id:
                self.last_seen_agg_id = aid
        return t

    def _ingest_batch(self, raw_rows: List[dict]) -> List[dict]:
        new_trades: List[dict] = []
        for raw in raw_rows:
            t = self._accept_raw(raw)
            if t is None:
                continue
            self.trades[t["idx"]] = t
            # Trades arrive in ts-monotonic order in practice (REST sorted by
            # aggId, WS in order, gap-fill before resume) so insort is O(1)
            # at the tail.
            bisect.insort_right(self.trades_ts_sorted, (t["ts"], t["idx"]))
            new_trades.append(t)
        if new_trades:
            # Forward to analyzer thread (queued).
            self.sig_analyzer_ingest.emit(new_trades)
        return new_trades

    def _on_historical_done(self, raw_rows: list):
        new_trades = self._ingest_batch(raw_rows)
        self.feed_model.set_rows(list(self.trades.values()))
        for t in new_trades:
            det = self.detector.add_trade(t["idx"], t["ts"], t["qty_canon"],
                                          t["side"], t["qty_f"])
            if det:
                self._apply_detection_a(det)
        self._update_stats()
        self.status_lbl.setText(
            f"Loaded {len(new_trades)} historical trades. Awaiting live..."
        )

    def _on_gap_filled(self, raw_rows: list):
        new_trades = self._ingest_batch(raw_rows)
        if new_trades:
            self.feed_model.add_trades(new_trades)
        for t in new_trades:
            det = self.detector.add_trade(t["idx"], t["ts"], t["qty_canon"],
                                          t["side"], t["qty_f"])
            if det:
                self._apply_detection_a(det)
        self._update_stats()
        if new_trades:
            self.status_lbl.setText(f"Gap-filled {len(new_trades)} trades.")

    def _on_live_trade(self, raw: dict):
        t = self._accept_raw(raw)
        if t is None:
            return
        self.trades[t["idx"]] = t
        bisect.insort_right(self.trades_ts_sorted, (t["ts"], t["idx"]))
        self.feed_model.add_trades([t])
        self.sig_analyzer_ingest.emit([t])
        det = self.detector.add_trade(t["idx"], t["ts"], t["qty_canon"],
                                      t["side"], t["qty_f"])
        if det:
            self._apply_detection_a(det)
        self._update_stats()

    # ---- helpers for marking trades in a time window ----

    # Threshold beyond which we refresh the whole feed instead of per-index;
    # avoids 18k+ dataChanged emissions on a single B-long pass.
    BULK_REFRESH_THRESHOLD = 1000

    def _mark_trades_in_range(self, mode_name: str, info_text: str,
                               first_ts: int, last_ts: int,
                               meta: Optional[Dict[str, object]] = None,
                               side: str = "BOTH"
                               ) -> List[int]:
        """Tag every trade with first_ts <= ts <= last_ts whose side matches
        `side` ("BUY", "SELL", or "BOTH"). O(log N) range lookup via
        self.trades_ts_sorted, then O(window) marking. `meta` merges extra
        fields (e.g. {'status': 'confirmed'}) into the flag dict so the
        model can render them. Returns the list of indices whose flag
        actually changed."""
        touched: List[int] = []
        if not self.trades_ts_sorted:
            return touched
        # (ts, -1) < (ts, any_real_idx); (ts, maxsize) > (ts, any_real_idx).
        lo = bisect.bisect_left(self.trades_ts_sorted, (first_ts, -1))
        hi = bisect.bisect_right(self.trades_ts_sorted, (last_ts, sys.maxsize))
        side_filter = side != "BOTH"
        for ts, idx in self.trades_ts_sorted[lo:hi]:
            t = self.trades.get(idx)
            if t is None:
                continue
            if side_filter and t["side"] != side:
                continue
            flags = t.get("mode_flags") or {}
            existing = flags.get(mode_name)
            # Same-text + same-meta re-mark is a no-op. Status is encoded into
            # info_text already (e.g. "...(confirmed)"), so text equality
            # implies meta equality in practice.
            if existing is not None and existing.get("text") == info_text:
                continue
            new_flag: Dict[str, object] = {"text": info_text}
            if meta:
                new_flag.update(meta)
            flags[mode_name] = new_flag
            t["mode_flags"] = flags
            touched.append(idx)
        return touched

    def _refresh_touched(self, touched: List[int]):
        """Coalesce flag-row redraws. Burst emissions (e.g. multiple B-long
        peaks per pass) accumulate into _pending_flag_refresh and a single
        250 ms timer flushes them with one model update."""
        if not touched:
            return
        self._pending_flag_refresh.update(touched)
        if not self._refresh_flush_timer.isActive():
            self._refresh_flush_timer.start()

    def _flush_pending_refresh(self):
        if not self._pending_flag_refresh:
            return
        indices = self._pending_flag_refresh
        self._pending_flag_refresh = set()
        if len(indices) > self.BULK_REFRESH_THRESHOLD:
            self.feed_model.refresh_all()
        else:
            self.feed_model.update_flags_for_indices(list(indices))

    # ---- detection display ----

    def _apply_detection_a(self, det: dict):
        text = f"TWAP×{det['count']} @ {det['interval_ms']/1000:.2f}s"
        for idx in det["indices"]:
            t = self.trades.get(idx)
            if t is None:
                continue
            flags = t.get("mode_flags") or {}
            flags["A"] = {"text": text, "key": det["rep_key"]}
            t["mode_flags"] = flags
        self.feed_model.update_flags_for_indices(det["indices"])

        rep_key = det["rep_key"]
        if rep_key in self.det_row_by_key:
            old_r = self.det_row_by_key[rep_key]
            self.det_tbl_a.removeRow(old_r)
            del self.det_row_by_key[rep_key]
            self.det_row_by_key = {
                k: (rr - 1 if rr > old_r else rr)
                for k, rr in self.det_row_by_key.items()
            }
        else:
            self.det_count_a += 1

        r = 0
        self.det_tbl_a.insertRow(r)
        self.det_row_by_key = {k: (rr + 1) for k, rr in self.det_row_by_key.items()}
        self.det_row_by_key[rep_key] = r

        side_color = TradesModel.BUY_FG if det["side"] == "BUY" else TradesModel.SELL_FG
        items = [
            QtWidgets.QTableWidgetItem(fmt_full_ts(det["first_ts"])),
            QtWidgets.QTableWidgetItem(det["side"]),
            QtWidgets.QTableWidgetItem(det["qty"]),
            QtWidgets.QTableWidgetItem(f"{det['interval_ms']/1000:.2f}s"),
            QtWidgets.QTableWidgetItem(str(det["count"])),
            QtWidgets.QTableWidgetItem(fmt_full_ts(det["last_ts"])),
        ]
        items[1].setForeground(QtGui.QBrush(side_color))
        for i, it in enumerate(items):
            self.det_tbl_a.setItem(r, i, it)

        while self.det_tbl_a.rowCount() > self.MAX_DETECTION_ROWS:
            last = self.det_tbl_a.rowCount() - 1
            for k, rr in list(self.det_row_by_key.items()):
                if rr == last:
                    del self.det_row_by_key[k]
                    break
            self.det_tbl_a.removeRow(last)

    def _on_det_b_fast(self, det: dict):
        self._apply_detection_b("B-fast", det, self.det_tbl_bf, self.det_row_bf)

    def _on_det_b_short(self, det: dict):
        self._apply_detection_b("B-short", det, self.det_tbl_bs, self.det_row_bs)

    def _apply_detection_b(self, mode_name: str, det: dict,
                           tbl: QtWidgets.QTableWidget,
                           row_index: Dict[int, int]):
        det_id = det["det_id"]
        f_hz = det["freq_hz"]
        period_s = det["period_s"]
        side = det["side"]
        snr = det["snr"]
        first_ts = det["first_ts"]
        last_ts = det["last_ts"]
        info = f"{side} {period_s:.2f}s @ SNR {snr:.1f}"

        # B-short tightens the marking range to the last ~20 cycles; B-fast
        # uses a 30 s window so the full window is fine.
        if mode_name == "B-short":
            period_ms = max(int(period_s * 1000), 1)
            mark_first_ts = max(det["window_first_ts"],
                                det["window_last_ts"] - 20 * period_ms)
        else:
            mark_first_ts = det["window_first_ts"]
        touched = self._mark_trades_in_range(
            mode_name, info, mark_first_ts, det["window_last_ts"],
            side=side)
        self._refresh_touched(touched)

        # Move-or-insert at row 0.
        if det_id in row_index:
            old_r = row_index[det_id]
            tbl.removeRow(old_r)
            del row_index[det_id]
            for k in list(row_index.keys()):
                if row_index[k] > old_r:
                    row_index[k] -= 1
        else:
            if mode_name == "B-fast":
                self.det_count_bf += 1
            elif mode_name == "B-short":
                self.det_count_bs += 1
        r = 0
        tbl.insertRow(r)
        for k in list(row_index.keys()):
            row_index[k] += 1
        row_index[det_id] = r

        side_color = TradesModel.BUY_FG if side == "BUY" else TradesModel.SELL_FG
        items = [
            QtWidgets.QTableWidgetItem(fmt_full_ts(first_ts)),
            QtWidgets.QTableWidgetItem(fmt_full_ts(last_ts)),
            QtWidgets.QTableWidgetItem(side),
            QtWidgets.QTableWidgetItem(f"{period_s:.3f}"),
            QtWidgets.QTableWidgetItem(f"{f_hz:.4f}"),
            QtWidgets.QTableWidgetItem(f"{snr:.2f}"),
        ]
        items[2].setForeground(QtGui.QBrush(side_color))
        for i, it in enumerate(items):
            tbl.setItem(r, i, it)

        while tbl.rowCount() > self.MAX_B_DETECTION_ROWS:
            last = tbl.rowCount() - 1
            for k, rr in list(row_index.items()):
                if rr == last:
                    del row_index[k]
                    break
            tbl.removeRow(last)
        self._update_stats()

    def _on_det_b_long(self, det: dict):
        det_id = det["det_id"]
        f_hz = det["freq_hz"]
        period_s = det["period_s"]
        side = det["side"]
        snr = det["snr"]
        first_seen = det["first_seen_ts"]
        last_seen = det["last_seen_ts"]
        persist = det["persistence_count"]
        status = det["status"]
        info = f"{side} {period_s:.2f}s @ SNR {snr:.1f} ({status})"

        # Only mark trades in window if status is candidate or confirmed
        # (a 'lost' update doesn't extend the flagged-trade footprint).
        if status in ("candidate", "confirmed"):
            # Mark only the last ~20 cycles of the FFT window. Older trades
            # contributed to the spectrum but aren't visually relevant on the
            # live feed, and a 30-min B-long window flagging every SELL would
            # be too aggressive even with the side filter.
            period_ms = max(int(period_s * 1000), 1)
            mark_first_ts = max(det["window_first_ts"],
                                det["window_last_ts"] - 20 * period_ms)
            touched = self._mark_trades_in_range(
                "B-long", info, mark_first_ts, det["window_last_ts"],
                meta={"status": status}, side=side)
            self._refresh_touched(touched)

        if det_id in self.det_row_bl:
            r = self.det_row_bl[det_id]
        else:
            r = 0
            self.det_tbl_bl.insertRow(r)
            for k in list(self.det_row_bl.keys()):
                self.det_row_bl[k] += 1
            self.det_row_bl[det_id] = r
            self.det_count_bl += 1

        side_color = TradesModel.BUY_FG if side == "BUY" else TradesModel.SELL_FG
        status_color = {
            "confirmed": QtGui.QColor("#0a5a1f"),
            "candidate": QtGui.QColor("#b58900"),
            "lost": QtGui.QColor("#777777"),
        }.get(status, QtGui.QColor("#101010"))

        items = [
            QtWidgets.QTableWidgetItem(fmt_full_ts(first_seen)),
            QtWidgets.QTableWidgetItem(fmt_full_ts(last_seen)),
            QtWidgets.QTableWidgetItem(side),
            QtWidgets.QTableWidgetItem(f"{period_s:.2f}"),
            QtWidgets.QTableWidgetItem(f"{f_hz:.4f}"),
            QtWidgets.QTableWidgetItem(f"{snr:.2f}"),
            QtWidgets.QTableWidgetItem(str(persist)),
            QtWidgets.QTableWidgetItem(status),
        ]
        items[2].setForeground(QtGui.QBrush(side_color))
        items[7].setForeground(QtGui.QBrush(status_color))
        for i, it in enumerate(items):
            self.det_tbl_bl.setItem(r, i, it)

        while self.det_tbl_bl.rowCount() > self.MAX_B_DETECTION_ROWS:
            last = self.det_tbl_bl.rowCount() - 1
            for k, rr in list(self.det_row_bl.items()):
                if rr == last:
                    del self.det_row_bl[k]
                    break
            self.det_tbl_bl.removeRow(last)
        self._update_stats()

    def _on_det_c(self, det: dict):
        side = det["side"]
        info = (
            f"{side} CVD {det['cvd_slope']:+.4g}/s  mean {det['mean_size_window']:.4g}  "
            f"z={det['z_score']:.2f}  passive {det['passive_ratio']*100:.0f}%"
        )
        # Mode C is about sustained directional flow; mark the full window.
        touched = self._mark_trades_in_range(
            "C", info, det["window_first_ts"], det["window_last_ts"],
            side=side)
        self._refresh_touched(touched)

        det_id = det["det_id"]
        if det_id in self.det_row_c:
            old_r = self.det_row_c[det_id]
            self.det_tbl_c.removeRow(old_r)
            del self.det_row_c[det_id]
            for k in list(self.det_row_c.keys()):
                if self.det_row_c[k] > old_r:
                    self.det_row_c[k] -= 1
        else:
            self.det_count_c += 1

        r = 0
        self.det_tbl_c.insertRow(r)
        for k in list(self.det_row_c.keys()):
            self.det_row_c[k] += 1
        self.det_row_c[det_id] = r

        side_color = TradesModel.BUY_FG if side == "BUY" else TradesModel.SELL_FG
        items = [
            QtWidgets.QTableWidgetItem(fmt_full_ts(det["first_ts"])),
            QtWidgets.QTableWidgetItem(fmt_full_ts(det["last_ts"])),
            QtWidgets.QTableWidgetItem(side),
            QtWidgets.QTableWidgetItem(f"{det['cvd_slope']:+.4g}/s"),
            QtWidgets.QTableWidgetItem(f"{det['mean_size_window']:.4g}"),
            QtWidgets.QTableWidgetItem(f"{det['z_score']:.2f}"),
            QtWidgets.QTableWidgetItem(f"{det['total_signed_vol']:+.4g}"),
            QtWidgets.QTableWidgetItem(f"{det['passive_ratio']*100:.1f}%"),
        ]
        items[2].setForeground(QtGui.QBrush(side_color))
        for i, it in enumerate(items):
            self.det_tbl_c.setItem(r, i, it)

        while self.det_tbl_c.rowCount() > self.MAX_B_DETECTION_ROWS:
            last = self.det_tbl_c.rowCount() - 1
            for k, rr in list(self.det_row_c.items()):
                if rr == last:
                    del self.det_row_c[k]
                    break
            self.det_tbl_c.removeRow(last)
        self._update_stats()

    def _on_det_d(self, det: dict):
        side = det["side"]
        info = (
            f"{side} size {det['size']} ×{det['size_count']}  "
            f"({det['fraction']*100:.1f}% of trades, {det['round_total']} round)"
        )
        # Round-number burst is concentrated in the 10-min window; mark the
        # full window with side filter.
        touched = self._mark_trades_in_range(
            "D", info, det["window_first_ts"], det["window_last_ts"],
            side=side)
        self._refresh_touched(touched)

        det_id = det["det_id"]
        if det_id in self.det_row_d:
            old_r = self.det_row_d[det_id]
            self.det_tbl_d.removeRow(old_r)
            del self.det_row_d[det_id]
            for k in list(self.det_row_d.keys()):
                if self.det_row_d[k] > old_r:
                    self.det_row_d[k] -= 1
        else:
            self.det_count_d += 1

        r = 0
        self.det_tbl_d.insertRow(r)
        for k in list(self.det_row_d.keys()):
            self.det_row_d[k] += 1
        self.det_row_d[det_id] = r

        side_color = TradesModel.BUY_FG if side == "BUY" else TradesModel.SELL_FG
        # det_tbl_d columns:
        # ["First (UTC)", "Last (UTC)", "Side", "Interval", "Round size",
        #  "Count of size", "Round / total", "Total round"]
        median_iv_ms = int(det.get("median_interval_ms", 0))
        interval_str = f"{median_iv_ms/1000:.2f}s" if median_iv_ms > 0 else "—"
        items = [
            QtWidgets.QTableWidgetItem(fmt_full_ts(det["first_ts"])),
            QtWidgets.QTableWidgetItem(fmt_full_ts(det["last_ts"])),
            QtWidgets.QTableWidgetItem(side),
            QtWidgets.QTableWidgetItem(interval_str),
            QtWidgets.QTableWidgetItem(str(det["size"])),
            QtWidgets.QTableWidgetItem(str(det["size_count"])),
            QtWidgets.QTableWidgetItem(f"{det['fraction']*100:.2f}%"),
            QtWidgets.QTableWidgetItem(str(det["round_total"])),
        ]
        items[2].setForeground(QtGui.QBrush(side_color))
        for i, it in enumerate(items):
            self.det_tbl_d.setItem(r, i, it)

        while self.det_tbl_d.rowCount() > self.MAX_B_DETECTION_ROWS:
            last = self.det_tbl_d.rowCount() - 1
            for k, rr in list(self.det_row_d.items()):
                if rr == last:
                    del self.det_row_d[k]
                    break
            self.det_tbl_d.removeRow(last)
        self._update_stats()

    # ---- progress / status ----

    def _on_progress(self, msg: str):
        self.status_lbl.setText(msg)

    def _on_hist_progress(self, got: int, target: int):
        self.status_lbl.setText(f"Historical: {got}/{target}")

    def _on_started_live(self):
        self.live_indicator.setText("● LIVE")
        self.live_indicator.setStyleSheet("color: limegreen; font-weight: bold;")

    def _on_failed(self, msg: str):
        self.status_lbl.setText(f"Error: {msg}")
        self.live_indicator.setText("● ERR")
        self.live_indicator.setStyleSheet("color: red; font-weight: bold;")
        self.paused = False
        self.btn_pause.setText("Pause")
        self.btn_start.setEnabled(True)
        self.btn_pause.setEnabled(False)
        self.btn_stop.setEnabled(False)

    def _update_stats(self):
        self.stats_lbl.setText(
            f"trades={len(self.trades)}  A={self.det_count_a}  "
            f"Bf={self.det_count_bf}  Bs={self.det_count_bs}  "
            f"Bl={self.det_count_bl}  C={self.det_count_c}  "
            f"D={self.det_count_d}"
        )

    def closeEvent(self, ev):
        try:
            if self.worker is not None:
                self.worker.request_stop()
                self.worker.wait(3000)
        except Exception:
            pass
        try:
            self.analyzer_thread.quit()
            self.analyzer_thread.wait(3000)
        except Exception:
            pass
        super().closeEvent(ev)


def main():
    app = QtWidgets.QApplication(sys.argv)
    w = MainWindow()
    w.show()
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
