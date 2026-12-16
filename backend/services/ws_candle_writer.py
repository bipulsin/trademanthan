"""Single batched, de-duplicating DB writer for WS 1m candles and order-flow rows.

All live-feed persistence (``upstox_ws_intraday_1m``, ``upstox_ws_orderflow_1m``,
``upstox_ws_orderflow_latest``) is submitted here instead of being written
synchronously from the feed thread:

* ``submit`` never performs DB I/O; it only touches an in-memory pending map, so
  callers may hold ``_CACHE_LOCK`` / the builder lock.
* A row whose content fingerprint equals the last written (or already pending)
  version is counted as *unchanged* and never written or committed.
* Pending rows are coalesced by primary key, so concurrent submitters for the
  same bar produce at most one write per batch.
* One process-wide writer thread drains the map in batches (one transaction and
  one COMMIT per batch).

Incident 2026-12-16: 182 PARTIAL bars were re-upserted with one COMMIT each on
every tick (~270 upserts/s, ~950 commits/s after market close) while the feed
held ``_CACHE_LOCK``.
"""
from __future__ import annotations

import collections
import logging
import threading
import time
from typing import Any, Callable, Deque, Dict, Hashable, List, Optional, Tuple

logger = logging.getLogger(__name__)

KIND_WS_1M = "ws_1m"
KIND_ORDERFLOW_1M = "orderflow_1m"
KIND_ORDERFLOW_LATEST = "orderflow_latest"
KINDS: Tuple[str, ...] = (KIND_WS_1M, KIND_ORDERFLOW_1M, KIND_ORDERFLOW_LATEST)

# kind -> callable(rows: List[Dict]) that writes all rows of that kind on the given DB session.
BatchWriteFn = Callable[[Any, str, List[Dict[str, Any]]], None]
SessionFactory = Callable[[], Any]

_RATE_WINDOW_SEC = 60.0
_MAX_RETRIES = 3
_ALERT_REPEAT_SEC = 300.0


class _Pending:
    __slots__ = ("kind", "params", "fp", "enq_mono", "retries")

    def __init__(self, kind: str, params: Dict[str, Any], fp: Hashable, enq_mono: float) -> None:
        self.kind = kind
        self.params = params
        self.fp = fp
        self.enq_mono = enq_mono
        self.retries = 0


def fingerprint(params: Dict[str, Any]) -> Tuple[Tuple[str, Any], ...]:
    """Stable content fingerprint (floats rounded to avoid repr noise)."""
    items = []
    for k in sorted(params):
        v = params[k]
        if isinstance(v, float):
            v = round(v, 8)
        items.append((k, v))
    return tuple(items)


class WsCandleWriter:
    """Process-wide coalescing writer. Thread-safe; see module docstring."""

    def __init__(
        self,
        *,
        session_factory: Optional[SessionFactory] = None,
        batch_write_fn: Optional[BatchWriteFn] = None,
        max_batch: int = 500,
        flush_interval_sec: float = 0.25,
        max_pending: int = 50_000,
        fp_retention_sec: float = 6 * 3600.0,
        mono_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._pending: "collections.OrderedDict[Tuple[str, Hashable], _Pending]" = collections.OrderedDict()
        self._last_fp: Dict[Tuple[str, Hashable], Tuple[Hashable, float]] = {}
        self._session_factory = session_factory
        self._batch_write_fn = batch_write_fn
        self._max_batch = max(1, int(max_batch))
        self._flush_interval = max(0.01, float(flush_interval_sec))
        self._max_pending = max(1, int(max_pending))
        self._fp_retention = float(fp_retention_sec)
        self._mono = mono_fn
        self._thread: Optional[threading.Thread] = None
        self._write_mutex = threading.Lock()  # one batch in flight per process
        self._periodic: List[Tuple[str, Callable[[], None], float]] = []
        self._periodic_last: Dict[str, float] = {}
        self._last_fp_prune = 0.0
        self._alert_last: Dict[str, float] = {}
        self.active_alerts: Dict[str, Dict[str, Any]] = {}
        self._rows_window: Deque[Tuple[float, int]] = collections.deque()
        self._commits_window: Deque[Tuple[float, int]] = collections.deque()
        self.counters: Dict[str, int] = {
            "submitted": 0,
            "changed": 0,
            "unchanged_skipped": 0,
            "coalesced": 0,
            "rows_written": 0,
            "batches": 0,
            "commits": 0,
            "write_errors": 0,
            "retried": 0,
            "dropped_backpressure": 0,
            "dropped_failed": 0,
            "duplicate_writer_start_blocked": 0,
            "writer_starts": 0,
        }
        self.by_kind: Dict[str, Dict[str, int]] = {
            k: {"submitted": 0, "changed": 0, "unchanged_skipped": 0, "rows_written": 0} for k in KINDS
        }
        self.last_batch: Dict[str, Any] = {}

    # ------------------------------------------------------------------ submit
    def submit(self, kind: str, key: Hashable, params: Dict[str, Any]) -> bool:
        """Queue ``params`` for ``(kind, key)``. Returns True if it will be written."""
        fp = fingerprint(params)
        k = (kind, key)
        now = self._mono()
        with self._lock:
            self.counters["submitted"] += 1
            bk = self.by_kind.setdefault(kind, {"submitted": 0, "changed": 0, "unchanged_skipped": 0, "rows_written": 0})
            bk["submitted"] += 1
            pend = self._pending.get(k)
            if pend is not None:
                if pend.fp == fp:
                    self.counters["unchanged_skipped"] += 1
                    bk["unchanged_skipped"] += 1
                    return False
                pend.params = params
                pend.fp = fp
                pend.retries = 0
                self.counters["coalesced"] += 1
                self.counters["changed"] += 1
                bk["changed"] += 1
                return True
            last = self._last_fp.get(k)
            if last is not None and last[0] == fp:
                self.counters["unchanged_skipped"] += 1
                bk["unchanged_skipped"] += 1
                return False
            if len(self._pending) >= self._max_pending:
                # Never silently: counted, alerted and logged. Oldest row is dropped
                # (newest content for a key always wins on the next submit).
                old_k, _old = self._pending.popitem(last=False)
                self.counters["dropped_backpressure"] += 1
                self._raise_alert_locked(
                    "backlog_overflow",
                    f"pending>{self._max_pending}; dropped oldest {old_k[0]} row",
                )
            self._pending[k] = _Pending(kind, params, fp, now)
            self.counters["changed"] += 1
            bk["changed"] += 1
            n = len(self._pending)
        if n >= self._max_batch:
            self._wake.set()
        return True

    # ------------------------------------------------------------------ drain
    def _take_batch(self) -> List[Tuple[Tuple[str, Hashable], _Pending]]:
        with self._lock:
            out = []
            while self._pending and len(out) < self._max_batch:
                out.append(self._pending.popitem(last=False))
            return out

    def flush_now(self, *, max_batches: int = 1_000_000) -> int:
        """Drain pending rows synchronously (tests / shutdown). Returns rows written."""
        total = 0
        for _ in range(max_batches):
            n = self._write_one_batch()
            if n <= 0:
                break
            total += n
        return total

    def _write_one_batch(self) -> int:
        with self._write_mutex:
            batch = self._take_batch()
            if not batch:
                return 0
            by_kind: Dict[str, List[Tuple[Tuple[str, Hashable], _Pending]]] = {}
            for k, p in batch:
                by_kind.setdefault(p.kind, []).append((k, p))
            t0 = time.perf_counter()
            ok = False
            err: Optional[str] = None
            db = None
            try:
                if self._session_factory is None or self._batch_write_fn is None:
                    raise RuntimeError("ws_candle_writer not configured")
                db = self._session_factory()
                for kind in KINDS:
                    items = by_kind.get(kind)
                    if items:
                        self._batch_write_fn(db, kind, [p.params for _, p in items])
                for kind, items in by_kind.items():
                    if kind not in KINDS:
                        self._batch_write_fn(db, kind, [p.params for _, p in items])
                db.commit()
                ok = True
            except Exception as exc:  # pragma: no cover - exercised via tests with failing fn
                err = f"{type(exc).__name__}: {exc}"
                try:
                    if db is not None:
                        db.rollback()
                except Exception:
                    pass
            finally:
                try:
                    if db is not None:
                        db.close()
                except Exception:
                    pass
            dur_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            now = self._mono()
            with self._lock:
                self.counters["batches"] += 1
                if ok:
                    self.counters["commits"] += 1
                    self.counters["rows_written"] += len(batch)
                    for k, p in batch:
                        self._last_fp[k] = (p.fp, now)
                        self.by_kind.setdefault(p.kind, {}).setdefault("rows_written", 0)
                        self.by_kind[p.kind]["rows_written"] += 1
                    self._rows_window.append((now, len(batch)))
                    self._commits_window.append((now, 1))
                else:
                    self.counters["write_errors"] += 1
                    for k, p in batch:
                        if k in self._pending:
                            continue  # newer content already queued
                        p.retries += 1
                        if p.retries > _MAX_RETRIES:
                            self.counters["dropped_failed"] += 1
                            continue
                        self.counters["retried"] += 1
                        self._pending[k] = p
                        self._pending.move_to_end(k, last=False)
                    self._raise_alert_locked("write_errors", err or "batch write failed")
                self.last_batch = {
                    "ok": ok,
                    "rows": len(batch),
                    "duration_ms": dur_ms,
                    "error": err,
                    "kinds": {k: len(v) for k, v in by_kind.items()},
                }
            if not ok:
                logger.error("ws_candle_writer batch failed rows=%s err=%s", len(batch), err)
                time.sleep(min(2.0, self._flush_interval * 4))
            return len(batch) if ok else 0

    # ------------------------------------------------------------------ thread
    def add_periodic(self, name: str, fn: Callable[[], None], interval_sec: float) -> None:
        with self._lock:
            self._periodic = [p for p in self._periodic if p[0] != name]
            self._periodic.append((name, fn, float(interval_sec)))

    def _run_periodic(self) -> None:
        now = self._mono()
        for name, fn, iv in list(self._periodic):
            if now - self._periodic_last.get(name, 0.0) < iv:
                continue
            self._periodic_last[name] = now
            try:
                fn()
            except Exception:
                logger.exception("ws_candle_writer periodic %s failed", name)

    def _prune_fp(self) -> None:
        now = self._mono()
        if now - self._last_fp_prune < 60.0:
            return
        self._last_fp_prune = now
        cutoff = now - self._fp_retention
        with self._lock:
            stale = [k for k, (_fp, ts) in self._last_fp.items() if ts < cutoff]
            for k in stale:
                self._last_fp.pop(k, None)

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(self._flush_interval)
            self._wake.clear()
            try:
                while self._write_one_batch() >= self._max_batch:
                    pass
            except Exception:
                logger.exception("ws_candle_writer drain failed")
            self._run_periodic()
            self._prune_fp()
        try:
            self.flush_now()
        except Exception:
            logger.exception("ws_candle_writer final flush failed")

    def start(self) -> bool:
        """Start the single writer thread. A second start while alive is blocked + counted."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                self.counters["duplicate_writer_start_blocked"] += 1
                return False
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, name="ws-candle-writer", daemon=True)
            self.counters["writer_starts"] += 1
            self._thread.start()
        logger.info("ws_candle_writer started (batch=%s interval=%.2fs)", self._max_batch, self._flush_interval)
        return True

    def ensure_started(self) -> None:
        t = self._thread
        if t is None or not t.is_alive():
            self.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self._wake.set()
        t = self._thread
        if t is not None:
            t.join(timeout=timeout)

    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    # ------------------------------------------------------------------ metrics / alerts
    def _rate(self, window: Deque[Tuple[float, int]], now: float) -> float:
        cutoff = now - _RATE_WINDOW_SEC
        while window and window[0][0] < cutoff:
            window.popleft()
        return round(sum(n for _, n in window) / _RATE_WINDOW_SEC, 3)

    def _raise_alert_locked(self, name: str, detail: str) -> None:
        now = self._mono()
        self.active_alerts[name] = {"detail": detail, "since_mono": self.active_alerts.get(name, {}).get("since_mono", now), "last_mono": now}
        if now - self._alert_last.get(name, -1e18) >= _ALERT_REPEAT_SEC:
            self._alert_last[name] = now
            logger.error("ALERT ws_candle_writer %s: %s", name, detail)

    def raise_alert(self, name: str, detail: str) -> None:
        with self._lock:
            self._raise_alert_locked(name, detail)

    def clear_alert(self, name: str) -> None:
        with self._lock:
            if self.active_alerts.pop(name, None) is not None:
                logger.warning("ws_candle_writer alert cleared: %s", name)

    def metrics(self) -> Dict[str, Any]:
        now = self._mono()
        with self._lock:
            oldest_age = 0.0
            if self._pending:
                first = next(iter(self._pending.values()))
                oldest_age = max(0.0, now - first.enq_mono)
            return {
                "writer_alive": self.is_alive(),
                "writer_threads": 1 if self.is_alive() else 0,
                "pending": len(self._pending),
                "pending_oldest_age_sec": round(oldest_age, 3),
                "upserts_per_sec_60s": self._rate(self._rows_window, now),
                "commits_per_sec_60s": self._rate(self._commits_window, now),
                "counters": dict(self.counters),
                "by_kind": {k: dict(v) for k, v in self.by_kind.items()},
                "last_batch": dict(self.last_batch),
                "fingerprints_tracked": len(self._last_fp),
                "active_alerts": {k: {"detail": v["detail"], "age_sec": round(now - v["since_mono"], 1)} for k, v in self.active_alerts.items()},
            }


def thresholds_from_settings(settings: Any) -> Dict[str, float]:
    g = lambda name, dflt: float(getattr(settings, name, dflt) or dflt)  # noqa: E731
    return {
        "upserts_per_sec_market": g("WS_WRITER_ALERT_UPSERTS_PER_SEC_MARKET", 400.0),
        "upserts_per_sec_offhours": g("WS_WRITER_ALERT_UPSERTS_PER_SEC_OFFHOURS", 50.0),
        "commits_per_sec": g("WS_WRITER_ALERT_COMMITS_PER_SEC", 20.0),
        "backlog_rows": g("WS_WRITER_ALERT_BACKLOG_ROWS", 5000.0),
        "backlog_age_sec": g("WS_WRITER_ALERT_BACKLOG_AGE_SEC", 10.0),
        "stale_partial_sec": g("WS_WRITER_ALERT_STALE_PARTIAL_SEC", 120.0),
        "frame_ingest_ms": g("WS_WRITER_ALERT_FRAME_INGEST_MS", 5000.0),
    }


def evaluate_safeguards(
    writer: WsCandleWriter,
    *,
    builder_stats: Dict[str, Any],
    feed_metrics: Dict[str, Any],
    thresholds: Dict[str, float],
    market_hours: bool,
) -> Dict[str, str]:
    """Raise / clear alerts; returns the alerts that are active after evaluation."""
    m = writer.metrics()
    checks: Dict[str, Optional[str]] = {}
    ups = float(m["upserts_per_sec_60s"])
    ups_lim = thresholds["upserts_per_sec_market"] if market_hours else thresholds["upserts_per_sec_offhours"]
    checks["write_rate_high"] = (
        f"upserts/s={ups} > {ups_lim} ({'market' if market_hours else 'off-hours'})" if ups > ups_lim else None
    )
    cps = float(m["commits_per_sec_60s"])
    checks["commit_rate_high"] = f"commits/s={cps} > {thresholds['commits_per_sec']}" if cps > thresholds["commits_per_sec"] else None
    backlog = int(m["pending"])
    age = float(m["pending_oldest_age_sec"])
    checks["backlog"] = (
        f"pending={backlog} oldest_age={age}s"
        if backlog > thresholds["backlog_rows"] or age > thresholds["backlog_age_sec"]
        else None
    )
    stale = float(builder_stats.get("oldest_open_past_end_sec") or 0.0)
    checks["stale_open_bar"] = (
        f"open bar {stale}s past bar_end (partial_open={builder_stats.get('partial_open')})"
        if stale > thresholds["stale_partial_sec"]
        else None
    )
    fthreads = int(feed_metrics.get("feed_threads_alive") or 0)
    checks["duplicate_feed_threads"] = f"feed_threads_alive={fthreads}" if fthreads > 1 else None
    frame_ms = float(feed_metrics.get("last_frame_ingest_ms") or 0.0)
    checks["frame_ingest_slow"] = (
        f"last_frame_ingest_ms={frame_ms} > {thresholds['frame_ingest_ms']}" if frame_ms > thresholds["frame_ingest_ms"] else None
    )
    for name, detail in checks.items():
        if detail:
            writer.raise_alert(name, detail)
        else:
            writer.clear_alert(name)
    return {k: v for k, v in checks.items() if v}


_GLOBAL: Optional[WsCandleWriter] = None
_GLOBAL_LOCK = threading.Lock()


def get_writer() -> Optional[WsCandleWriter]:
    return _GLOBAL


def install_writer(writer: Optional[WsCandleWriter]) -> Optional[WsCandleWriter]:
    """Replace the process-wide writer (tests). Returns the previous one."""
    global _GLOBAL
    with _GLOBAL_LOCK:
        prev = _GLOBAL
        _GLOBAL = writer
        return prev


def get_or_create_writer(factory: Callable[[], WsCandleWriter]) -> WsCandleWriter:
    global _GLOBAL
    with _GLOBAL_LOCK:
        if _GLOBAL is None:
            _GLOBAL = factory()
        return _GLOBAL
