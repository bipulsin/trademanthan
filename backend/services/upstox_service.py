"""
Upstox API Service for fetching market data
"""
import requests
import logging
import time
from datetime import date, datetime, timedelta
from typing import Dict, Optional, List, Any, Tuple, Union
from urllib.parse import quote
import pytz

logger = logging.getLogger(__name__)


def match_upstox_batch_quote(raw: Dict[str, Any], req_key: str) -> Optional[Dict[str, Any]]:
    """
    Map a requested instrument_key (NSE_FO|token) onto an Upstox v2 quotes payload.

    Response dict keys are often trading symbols (NSE_FO:IDEA26SEPFUT) while the
    token lives on ``instrument_token``.
    """
    if not isinstance(raw, dict) or not req_key:
        return None

    def normalize_key(k: str) -> str:
        return str(k).replace(" ", "").replace(":", "|").upper()

    if req_key in raw and isinstance(raw[req_key], dict):
        return raw[req_key]
    alt1 = req_key.replace("|", ":")
    if alt1 in raw and isinstance(raw[alt1], dict):
        return raw[alt1]
    alt2 = req_key.replace(":", "|")
    if alt2 in raw and isinstance(raw[alt2], dict):
        return raw[alt2]
    norm_req = normalize_key(req_key)
    for resp_key, qd in raw.items():
        if not isinstance(qd, dict):
            continue
        if normalize_key(resp_key) == norm_req:
            return qd
        tok = str(qd.get("instrument_token") or qd.get("instrument_key") or "").strip()
        if tok and (tok == req_key or normalize_key(tok) == norm_req):
            return qd
    return None


def _upstox_v3_max_calendar_span_days(interval: str) -> Optional[int]:
    """
    Upstox V3 maximum calendar span for one historical-candle request.
    https://upstox.com/developer/api-documentation/v3/get-historical-candle-data
    minutes 1–15: 1 month; minutes >15: 1 quarter; hours: 1 quarter; days/weeks/months: very large.
    Returns None when no small cap applies.
    """
    parts = (interval or "").strip().lower().split("/")
    if len(parts) != 2:
        return None
    unit, sival = parts[0], parts[1]
    try:
        ival = int(sival)
    except ValueError:
        return None
    if unit == "minutes":
        if 1 <= ival <= 15:
            return 31
        return 92
    if unit == "hours":
        # V3 hours/1 rejects ~92-day windows (UDAPI1148); 60d is reliable for F&O.
        return 60
    return None


# Upstox V2 historical candle base (interval names: 1minute, 30minute, day, week, month)
UPSTOX_V2_HISTORICAL_BASE = "https://api.upstox.com/v2"


def _candles_rows_to_structured(candles: List[Any]) -> List[Dict[str, Any]]:
    """Convert Upstox historical `data.candles` rows to dict records (V2/V3 same shape)."""
    structured: List[Dict[str, Any]] = []
    for candle in candles or []:
        if len(candle) >= 6:
            rec = {
                "timestamp": candle[0],
                "open": float(candle[1]),
                "high": float(candle[2]),
                "low": float(candle[3]),
                "close": float(candle[4]),
                "volume": float(candle[5]),
            }
            if len(candle) >= 7:
                try:
                    rec["oi"] = float(candle[6])
                except (TypeError, ValueError, IndexError):
                    pass
            structured.append(rec)
    return structured


def _parse_ts_to_aware_ist(ts: Any) -> Optional[datetime]:
    if ts is None:
        return None
    ist = pytz.timezone("Asia/Kolkata")
    if isinstance(ts, (int, float)):
        try:
            v = float(ts)
            if v > 1_000_000_000_000:
                v /= 1000.0
            return datetime.fromtimestamp(v, tz=ist)
        except Exception:
            return None
    s = str(ts).strip()
    if not s:
        return None
    if s.isdigit():
        try:
            v = float(s)
            if v > 1_000_000_000_000:
                v /= 1000.0
            return datetime.fromtimestamp(v, tz=ist)
        except Exception:
            return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00").replace(" ", "T"))
        return dt.astimezone(ist) if dt.tzinfo else ist.localize(dt)
    except ValueError:
        pass
    try:
        d = datetime.strptime(s[:10], "%Y-%m-%d")
        return ist.localize(d)
    except Exception:
        return None


def _aggregate_1m_to_n_minute(candles: List[Dict[str, Any]], n: int) -> List[Dict[str, Any]]:
    """Build n-minute OHLCV+OI from 1-minute structured candles (IST bucket starts)."""
    if n <= 1:
        return list(candles or [])
    ist = pytz.timezone("Asia/Kolkata")
    parsed: List[Tuple[datetime, Dict[str, Any]]] = []
    for c in candles or []:
        dt = _parse_ts_to_aware_ist(c.get("timestamp"))
        if not dt:
            continue
        if dt.tzinfo is None:
            dt = ist.localize(dt)
        else:
            dt = dt.astimezone(ist)
        parsed.append((dt, c))
    parsed.sort(key=lambda x: x[0])
    buckets: Dict[str, List[Tuple[datetime, Dict[str, Any]]]] = {}
    for dt, c in parsed:
        floored_m = (dt.minute // n) * n
        floored = dt.replace(minute=floored_m, second=0, microsecond=0)
        key = floored.isoformat()
        buckets.setdefault(key, []).append((dt, c))
    out: List[Dict[str, Any]] = []
    for key in sorted(buckets.keys()):
        rows = sorted(buckets[key], key=lambda x: x[0])
        first_c, last_c = rows[0][1], rows[-1][1]
        highs = [float(x[1].get("high") or 0) for x in rows]
        lows = [float(x[1].get("low") or 0) for x in rows]
        vols = [float(x[1].get("volume") or 0) for x in rows]
        rec: Dict[str, Any] = {
            "timestamp": key,
            "open": float(first_c.get("open") or 0),
            "high": max(highs) if highs else 0.0,
            "low": min(lows) if lows else 0.0,
            "close": float(last_c.get("close") or 0),
            "volume": sum(vols),
        }
        oi_last = last_c.get("oi")
        if oi_last is not None:
            try:
                rec["oi"] = float(oi_last)
            except (TypeError, ValueError):
                pass
        out.append(rec)
    return out


# V3 intraday endpoint has today's session; historical minute/hour bars lag for F&O.
_INTRADAY_MERGE_INTERVALS = frozenset(
    {"minutes/1", "minutes/5", "minutes/10", "minutes/15", "minutes/30", "hours/1", "hours/2"}
)


def _merge_historical_with_intraday(
    historical: Optional[List[Dict[str, Any]]],
    intraday: Optional[List[Dict[str, Any]]],
    *,
    session_date: date,
) -> List[Dict[str, Any]]:
    """Union historical + intraday; intraday wins on timestamp conflicts.

    Previously dropped *all* same-day historical bars before appending intraday.
    When the intraday feed was empty or truncated to the morning, that wiped
    afternoon bars and poisoned the shared candle cache — READY cards then
    froze entry/EMA5/LTP on the truncated tip for the cache TTL.
    """
    merged: Dict[str, Dict[str, Any]] = {}
    for c in historical or []:
        ts_key = str(c.get("timestamp") or "")
        if ts_key:
            merged[ts_key] = c
    added = 0
    for c in intraday or []:
        ts_key = str(c.get("timestamp") or "")
        if not ts_key:
            continue
        merged[ts_key] = c
        added += 1
    # Empty intraday: keep historical as-is (including today) rather than
    # stripping the session down to prior days only.
    out = list(merged.values())
    out.sort(key=lambda x: str(x.get("timestamp") or ""))
    if added:
        logger.debug(
            "Merged %s intraday candles for session %s (total %s bars)",
            added,
            session_date,
            len(out),
        )
    return out


def _v3_interval_to_v2_token(interval: str) -> Optional[str]:
    """Map V3-style interval to V2 path token; None means use V3 API."""
    iv = (interval or "").strip().lower()
    return {
        "minutes/1": "1minute",
        "days/1": "day",
        "months/1": "month",
        "weeks/1": "week",
    }.get(iv)


# Known NSE equity/derivative holidays (fallback when API omits or returns wrong format).
# Used so monthly expiry correctly uses previous trading day when last Tuesday is a holiday.
# Source: NSE holiday circulars. Add new years as they are published.
NSE_KNOWN_HOLIDAYS = {
    2025: [
        "2025-01-26", "2025-02-26", "2025-03-14", "2025-03-26", "2025-04-18", "2025-04-21",
        "2025-05-01", "2025-06-06", "2025-08-15", "2025-10-02", "2025-10-20", "2025-11-01",
        "2025-11-04", "2025-11-14", "2025-12-25",
    ],
    2026: [
        "2026-01-15", "2026-01-26", "2026-03-03", "2026-03-26", "2026-03-31",  # Mar 31 = Mahavir Jayanti (expiry day)
        "2026-04-03", "2026-04-14", "2026-05-01", "2026-05-28", "2026-06-26",
        "2026-09-14", "2026-10-02", "2026-10-20", "2026-11-10", "2026-11-24", "2026-12-25",
    ],
    # NSE equity weekday closures for 2027. New Year Day (1 Jan) and Diwali
    # Laxmi Pujan (29 Oct) are SPECIAL_TIMING sessions: NSE/NFO stay open.
    # 26 Jan 2027 is a Tuesday, so monthly F&O expiry is 25 Jan.
    2027: [
        "2027-01-26", "2027-03-10", "2027-03-22", "2027-03-26",
        "2027-04-14", "2027-04-15", "2027-04-19", "2027-05-17", "2027-06-16",
    ],
}


_NSE_TRADING_EXCHANGES = frozenset({"NSE", "NFO"})


def _holiday_exchange_codes(items: Any) -> set:
    codes = set()
    for item in items or []:
        if isinstance(item, dict):
            code = str(item.get("exchange") or "").strip().upper()
        else:
            code = str(item or "").strip().upper()
        if code:
            codes.add(code)
    return codes


def nse_trading_closed_on_holiday(holiday: Any) -> bool:
    """True only when NSE cash or F&O is closed for the whole session.

    Upstox also returns SPECIAL_TIMING days (New Year, muhurat) and
    SETTLEMENT_HOLIDAY rows where NSE stays open. Those dates are not
    equity trading holidays.
    """
    if not isinstance(holiday, dict):
        return _normalize_holiday_date(holiday) is not None
    closed = holiday.get("closed_exchanges")
    if isinstance(closed, (list, tuple, set)):
        return bool(_holiday_exchange_codes(closed) & _NSE_TRADING_EXCHANGES)
    if _holiday_exchange_codes(holiday.get("open_exchanges")) & _NSE_TRADING_EXCHANGES:
        return False
    holiday_type = str(holiday.get("holiday_type") or "").strip().upper()
    if holiday_type in {"SPECIAL_TIMING", "SETTLEMENT_HOLIDAY"}:
        return False
    return True


def _normalize_holiday_date(value: Any) -> Optional[str]:
    """Normalize holiday date from API (various formats) to YYYY-MM-DD. Returns None if unparseable."""
    if not value:
        return None
    s = str(value).strip()
    if not s:
        return None
    # Already YYYY-MM-DD
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        try:
            y, m, d = int(s[:4]), int(s[5:7]), int(s[8:10])
            if 1 <= m <= 12 and 1 <= d <= 31:
                return f"{y:04d}-{m:02d}-{d:02d}"
        except ValueError:
            pass
    # DD-MM-YYYY or DD/MM/YYYY
    for sep in ("-", "/", "."):
        if sep in s and len(s) >= 10:
            parts = s.split(sep)
            if len(parts) == 3:
                try:
                    if len(parts[2]) == 4:  # year at end
                        d, m, y = int(parts[0]), int(parts[1]), int(parts[2])
                    else:
                        y, m, d = int(parts[0]), int(parts[1]), int(parts[2])
                    if 1 <= m <= 12 and 1 <= d <= 31 and 2000 <= y <= 2100:
                        return f"{y:04d}-{m:02d}-{d:02d}"
                except (ValueError, IndexError):
                    pass
    return None


def _format_upstox_place_order_error(response: Any) -> str:
    """Build a single error string from Upstox v2 order/place JSON (top-level or errors[])."""
    if not isinstance(response, dict):
        return "Order failed"
    msg = response.get("message") or response.get("error")
    if msg and not isinstance(msg, dict):
        return str(msg)[:500]
    errs = response.get("errors")
    if isinstance(errs, list) and errs:
        first = errs[0]
        if isinstance(first, dict):
            piece = (
                first.get("message")
                or first.get("error_code")
                or first.get("errorCode")
            )
            if piece:
                code = first.get("error_code") or first.get("errorCode")
                if code and str(code) not in str(piece):
                    return f"{piece} ({code})"[:500]
                return str(piece)[:500]
    return str(response.get("status") or "Order failed")[:500]


class UpstoxService:
    """Service to interact with Upstox API"""
    
    # Index instrument keys
    NIFTY50_KEY = "NSE_INDEX|Nifty 50"
    BANKNIFTY_KEY = "NSE_INDEX|Nifty Bank"
    INDIA_VIX_KEY = "NSE_INDEX|India VIX"
    
    def __init__(self, api_key: str, api_secret: str, access_token: str = None):
        self.api_key = api_key
        self.api_secret = api_secret
        
        # Try to load token from token manager first, fallback to provided token
        try:
            from backend.services.token_manager import load_upstox_token
            loaded_token = load_upstox_token()
            self.access_token = loaded_token or access_token
            if loaded_token:
                logger.info(
                    "✅ Using Upstox token from token manager (…%s)",
                    loaded_token[-4:] if len(loaded_token) >= 4 else "????",
                )
            elif access_token:
                logger.info(
                    "✅ Using Upstox token from initialization parameter (…%s)",
                    access_token[-4:] if len(access_token) >= 4 else "????",
                )
            else:
                logger.warning("⚠️ No Upstox token available")
        except Exception as e:
            try:
                from services.token_manager import load_upstox_token
                loaded_token = load_upstox_token()
                self.access_token = loaded_token or access_token
                if loaded_token:
                    logger.info(
                        "✅ Using Upstox token from token manager (fallback import) (…%s)",
                        loaded_token[-4:] if len(loaded_token) >= 4 else "????",
                    )
                elif access_token:
                    logger.info(
                        "✅ Using Upstox token from initialization parameter (…%s)",
                        access_token[-4:] if len(access_token) >= 4 else "????",
                    )
                else:
                    logger.warning("⚠️ No Upstox token available")
            except Exception as fallback_error:
                logger.warning(f"Could not load token from manager: {fallback_error}, using provided token")
                self.access_token = access_token
        
        self.base_url = "https://api.upstox.com/v3"
    
    def reload_token_from_storage(self) -> bool:
        """
        Reload access token from token manager storage
        This is called to refresh the token without restarting the service
        
        Returns:
            True if token was loaded successfully
        """
        try:
            from backend.services.token_manager import load_upstox_token
            loaded_token = load_upstox_token()
            
            if loaded_token:
                old_token_preview = self.access_token[:20] if self.access_token else "None"
                new_token_preview = loaded_token[:20]
                
                self.access_token = loaded_token
                logger.info(f"🔄 Token reloaded: {old_token_preview}... → {new_token_preview}...")
                return True
            else:
                logger.warning("⚠️ No token found in storage")
                return False
                
        except Exception as e:
            try:
                from services.token_manager import load_upstox_token
                loaded_token = load_upstox_token()
                if loaded_token:
                    old_token_preview = self.access_token[:20] if self.access_token else "None"
                    new_token_preview = loaded_token[:20]
                    self.access_token = loaded_token
                    logger.info(f"🔄 Token reloaded: {old_token_preview}... → {new_token_preview}...")
                    return True
                else:
                    logger.warning("⚠️ No token found in storage")
                    return False
            except Exception as fallback_error:
                logger.error(f"❌ Failed to reload token: {str(fallback_error)}")
                return False
        
    def refresh_access_token(self) -> Optional[str]:
        """
        Best-effort recovery after 401: reload access token from disk if OAuth completed elsewhere.

        Upstox does **not** support exchanging api_key/secret for a new token without a browser step.
        The Get Token API requires ``grant_type=authorization_code`` and a **one-time ``code``**
        from the authorize redirect. Sending ``code=<api_key>`` (the previous bug) triggers
        error **UDAPI100068** (invalid client_id / redirect_uri / code).

        To obtain a new token, open ``GET /scan/upstox/login`` on this app; ``redirect_uri`` in
        settings must match the Redirect URL registered in the Upstox developer console exactly.
        """
        logger.info(
            "Upstox: no server-side token mint without auth code; checking token file for "
            "a token saved after browser login."
        )
        if self.reload_token_from_storage() and self.access_token:
            logger.info("Upstox: using access token reloaded from token storage.")
            return self.access_token
        logger.warning(
            "Upstox: still unauthenticated or token expired. Complete OAuth via /scan/upstox/login "
            "and ensure UPSTOX_REDIRECT_URI matches the Upstox app redirect URL (scheme, host, path)."
        )
        return None

    def get_headers(self) -> Dict[str, str]:
        """Get request headers with authentication"""
        return {
            "Accept": "application/json",
            "Authorization": f"Bearer {self.access_token}"
        }

    def get_charges_margin(
        self,
        instruments: List[Dict[str, Any]],
        timeout: int = 15,
    ) -> Optional[Dict[str, Any]]:
        """POST ``/v2/charges/margin`` — margin required per instrument (max 20 per request).

        Each instrument dict must include ``instrument_key``, ``quantity``, ``transaction_type``
        (BUY/SELL), ``product`` (I/D/CO/MTF); optional ``price``.
        https://upstox.com/developer/api-documentation/margin
        """
        if not instruments:
            return None
        url = f"{UPSTOX_V2_HISTORICAL_BASE}/charges/margin"
        return self.make_api_request(
            url,
            method="POST",
            data={"instruments": instruments[:20]},
            timeout=timeout,
        )

    @staticmethod
    def _rate_limit_header_snip(response: Any) -> str:
        """Compact rate-limit / retry headers for non-200 candle diagnostics."""
        try:
            headers = getattr(response, "headers", None) or {}
        except Exception:
            return "{}"
        out = {}
        for k, v in headers.items():
            lk = str(k).lower()
            if (
                "rate" in lk
                or "limit" in lk
                or lk in ("retry-after", "x-ratelimit-remaining", "x-ratelimit-limit", "x-ratelimit-reset")
            ):
                out[str(k)] = str(v)
        return str(out) if out else "{}"

    def make_api_request(
        self,
        url: str,
        method: str = "GET",
        params: Optional[Dict] = None,
        data: Optional[Dict] = None,
        timeout: int = 10,
        max_retries: int = 2
    ) -> Optional[Dict]:
        """
        Make a request to Upstox API with built-in retry, token refresh, and error handling
        
        Args:
            url: API endpoint URL
            method: HTTP method (GET, POST, or DELETE with JSON body)
            params: Query parameters
            data: Request body data
            timeout: Request timeout in seconds (connect+read via requests)
            max_retries: Maximum number of retries
        
        Returns:
            API response data or None
        """
        last_error = None
        self.last_http_status = None

        # Pace candle requests through the shared process-wide budget so all jobs
        # don't collectively blow Upstox's per-user historical-candle rate limit.
        _rate_limited_url = "/historical-candle" in url

        for attempt in range(max_retries):
            _olh_slot_held = False
            try:
                if _rate_limited_url:
                    try:
                        from backend.services.open_low_high.candle_budget import (
                            acquire_olh_candle_slot,
                            note_shared_acquire,
                            release_olh_candle_slot,
                        )
                        from backend.services.upstox_rate_limiter import acquire_candle_slot

                        olh = acquire_olh_candle_slot()
                        if olh is True:
                            _olh_slot_held = True
                        elif olh is False:
                            logger.warning(
                                "upstox_http outcome=rate_limit_denied status=none "
                                "exception_type=CandleBudgetDenied body=None "
                                "rate_limit_headers={} pool=olh url=%s",
                                url[:220],
                            )
                            return None
                        else:
                            granted = acquire_candle_slot()
                            try:
                                note_shared_acquire(bool(granted))
                            except Exception:
                                pass
                            if not granted:
                                # 2026-11-25: shared empty at Phase A — escalate to
                                # reserved phase_a lane immediately (no hard-stop wait).
                                try:
                                    from backend.services.open_low_high.candle_budget import (
                                        current_pool,
                                        fallback_phase_a_reserved_after_shared_deny,
                                    )

                                    if current_pool() in ("phase_a", "shared"):
                                        if fallback_phase_a_reserved_after_shared_deny():
                                            _olh_slot_held = True
                                            granted = True
                                except Exception:
                                    pass
                            if not granted:
                                # Shared candle budget exhausted — skip rather than blow
                                # the per-user limit. Caller treats None as "no data".
                                logger.warning(
                                    "upstox_http outcome=rate_limit_denied status=none "
                                    "exception_type=CandleBudgetDenied body=None "
                                    "rate_limit_headers={} url=%s",
                                    url[:220],
                                )
                                return None
                    except Exception:
                        pass

                headers = self.get_headers()

                # Make request
                if method.upper() == "GET":
                    response = requests.get(
                        url,
                        headers=headers,
                        params=params,
                        timeout=timeout,
                    )
                elif method.upper() == "POST":
                    response = requests.post(
                        url,
                        headers=headers,
                        json=data,
                        timeout=timeout,
                    )
                elif method.upper() == "DELETE":
                    response = requests.delete(
                        url,
                        headers=headers,
                        json=data,
                        timeout=timeout,
                    )
                else:
                    raise ValueError(f"Unsupported HTTP method: {method}")

                status = int(response.status_code)
                self.last_http_status = status
                body_snip = (response.text or "")[:300]
                rl_snip = self._rate_limit_header_snip(response)
                
                # Handle different status codes
                if status == 200:
                    # Check if response is actually JSON (not HTML error page)
                    content_type = response.headers.get('Content-Type', '').lower()
                    if 'application/json' not in content_type:
                        # Check if response body looks like HTML
                        response_text = response.text[:100] if response.text else ""
                        if response_text.strip().startswith('<!DOCTYPE') or response_text.strip().startswith('<html'):
                            logger.error(
                                "upstox_http outcome=html_instead_of_json status=%s "
                                "body=%s rate_limit_headers=%s url=%s",
                                status,
                                body_snip,
                                rl_snip,
                                url[:220],
                            )
                            last_error = "HTML response instead of JSON"
                            if attempt < max_retries - 1:
                                time.sleep(1)
                                continue
                            break
                    
                    try:
                        response_data = response.json()
                        # Return data (let caller validate success status)
                        return response_data
                    except ValueError as json_err:
                        logger.error(
                            "upstox_http outcome=invalid_json status=%s "
                            "exception_type=%s body=%s rate_limit_headers=%s url=%s",
                            status,
                            type(json_err).__name__,
                            body_snip,
                            rl_snip,
                            url[:220],
                        )
                        last_error = "Invalid JSON response"
                        break
                
                elif status == 401:
                    logger.warning(
                        "upstox_http outcome=unauthorized status=401 "
                        "body=%s rate_limit_headers=%s url=%s attempt=%s/%s",
                        body_snip,
                        rl_snip,
                        url[:220],
                        attempt + 1,
                        max_retries,
                    )
                    if self.reload_token_from_storage():
                        logger.info("✅ Token reloaded from storage, retrying...")
                        time.sleep(0.5)
                        continue
                    logger.error("❌ Token reload failed - manual token refresh needed")
                    last_error = "Token expired and reload failed"
                    break
                
                elif status == 429:
                    wait_time = min(2 ** attempt, 8)
                    logger.warning(
                        "upstox_http outcome=rate_limited status=429 "
                        "body=%s rate_limit_headers=%s wait_s=%s url=%s",
                        body_snip,
                        rl_snip,
                        wait_time,
                        url[:220],
                    )
                    time.sleep(wait_time)
                    continue
                
                elif status == 400:
                    try:
                        body = response.json()
                        if isinstance(body, dict):
                            logger.error(
                                "upstox_http outcome=bad_request status=400 "
                                "body=%s rate_limit_headers=%s url=%s",
                                str(body)[:300],
                                rl_snip,
                                url[:220],
                            )
                            return body
                    except Exception:
                        pass
                    logger.error(
                        "upstox_http outcome=bad_request status=400 "
                        "body=%s rate_limit_headers=%s url=%s",
                        body_snip,
                        rl_snip,
                        url[:220],
                    )
                    last_error = response.text[:300] if response.text else "Bad request"
                    break
                
                elif status == 404:
                    logger.error(
                        "upstox_http outcome=not_found status=404 "
                        "body=%s rate_limit_headers=%s url=%s",
                        body_snip,
                        rl_snip,
                        url[:220],
                    )
                    last_error = "Resource not found"
                    break
                
                elif status == 409:
                    logger.warning(
                        "upstox_http outcome=conflict status=409 "
                        "body=%s rate_limit_headers=%s url=%s",
                        body_snip,
                        rl_snip,
                        url[:220],
                    )
                    last_error = "Conflict (API unavailable)"
                    break
                
                elif status >= 500:
                    logger.warning(
                        "upstox_http outcome=server_error status=%s "
                        "body=%s rate_limit_headers=%s url=%s",
                        status,
                        body_snip,
                        rl_snip,
                        url[:220],
                    )
                    time.sleep(1)
                    continue
                
                else:
                    logger.error(
                        "upstox_http outcome=http_error status=%s "
                        "body=%s rate_limit_headers=%s url=%s",
                        status,
                        body_snip,
                        rl_snip,
                        url[:220],
                    )
                    last_error = f"HTTP {status}"
                    break
            
            except requests.exceptions.Timeout as e:
                logger.warning(
                    "upstox_http outcome=timeout status=none "
                    "exception_type=%s body=None rate_limit_headers={} "
                    "timeout_s=%s attempt=%s/%s url=%s",
                    type(e).__name__,
                    timeout,
                    attempt + 1,
                    max_retries,
                    url[:220],
                )
                last_error = "Timeout"
                if attempt < max_retries - 1:
                    time.sleep(1)
                    continue
                break
            
            except requests.exceptions.ConnectionError as e:
                logger.warning(
                    "upstox_http outcome=connection_error status=none "
                    "exception_type=%s body=%s rate_limit_headers={} "
                    "attempt=%s/%s url=%s",
                    type(e).__name__,
                    str(e)[:300],
                    attempt + 1,
                    max_retries,
                    url[:220],
                )
                last_error = "Connection error"
                if attempt < max_retries - 1:
                    time.sleep(2)
                    continue
                break
            
            except requests.exceptions.RequestException as e:
                logger.error(
                    "upstox_http outcome=request_exception status=none "
                    "exception_type=%s body=%s rate_limit_headers={} url=%s",
                    type(e).__name__,
                    str(e)[:300],
                    url[:220],
                )
                last_error = str(e)
                break
            
            except Exception as e:
                logger.error(
                    "upstox_http outcome=unexpected_exception status=none "
                    "exception_type=%s body=%s rate_limit_headers={} url=%s",
                    type(e).__name__,
                    str(e)[:300],
                    url[:220],
                )
                last_error = str(e)
                break
            finally:
                if _olh_slot_held:
                    try:
                        from backend.services.open_low_high.candle_budget import (
                            release_olh_candle_slot,
                        )

                        release_olh_candle_slot()
                    except Exception:
                        pass
                    _olh_slot_held = False
        
        # All retries failed
        logger.error(
            "upstox_http outcome=all_retries_failed status=none "
            "exception_type=ExhaustedRetries body=%s rate_limit_headers={} url=%s",
            str(last_error)[:300],
            url[:220],
        )
        return None

    def place_order(
        self,
        instrument_key: str,
        quantity: int,
        transaction_type: str,
        order_type: str = "MARKET",
        product: str = "D",
        validity: str = "DAY",
        price: Optional[float] = None,
        trigger_price: Optional[float] = None,
        tag: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Place an order via Upstox API.
        Returns a dict with success flag and response payload.
        """
        if not self.access_token:
            return {"success": False, "error": "Missing access token"}
        if not instrument_key:
            return {"success": False, "error": "Missing instrument_key"}
        if not quantity or quantity <= 0:
            return {"success": False, "error": "Invalid quantity"}

        url = "https://api.upstox.com/v2/order/place"
        payload: Dict[str, Any] = {
            "instrument_token": instrument_key,
            "quantity": int(quantity),
            "transaction_type": transaction_type.upper(),
            "order_type": order_type.upper(),
            "product": product.upper(),
            "validity": validity.upper(),
            "disclosed_quantity": 0,
            "is_amo": False
        }

        if tag:
            payload["tag"] = tag

        if payload["order_type"] == "MARKET":
            payload["price"] = float(price) if price is not None else 0.0
            payload["trigger_price"] = float(trigger_price) if trigger_price is not None else 0.0
        else:
            payload["price"] = float(price) if price is not None else 0.0
            if trigger_price is not None:
                payload["trigger_price"] = float(trigger_price)
            elif payload["order_type"] == "LIMIT":
                payload["trigger_price"] = float(payload["price"])

        try:
            # Single attempt: retrying POST on timeout can place a duplicate order if the first
            # request actually reached the broker but the response was lost.
            response = self.make_api_request(
                url=url,
                method="POST",
                data=payload,
                timeout=10,
                max_retries=1,
            )
            if response and response.get("status") == "success":
                order_id = None
                if isinstance(response, dict):
                    data = response.get("data") or {}
                    if isinstance(data, dict):
                        order_id = data.get("order_id") or data.get("orderId")
                return {"success": True, "data": response, "order_id": order_id}
            if not response:
                return {
                    "success": False,
                    "error": "no_response_from_broker",
                    "ambiguous": True,
                    "data": None,
                }
            err_msg = _format_upstox_place_order_error(response) if isinstance(response, dict) else "Order failed"
            return {
                "success": False,
                "error": err_msg,
                "data": response if isinstance(response, dict) else None,
            }
        except Exception as e:
            logger.error(f"❌ Exception placing order: {str(e)}")
            return {"success": False, "error": str(e)}

    def place_gtt_order(
        self,
        instrument_key: str,
        quantity: int,
        transaction_type: str,
        entry_price: float,
        stop_loss: float,
        target_price: float,
        product: str = "D"
    ) -> Dict[str, Any]:
        """
        Place a GTT (Good Till Triggered) order with ENTRY + SL + TARGET.
        """
        if not self.access_token:
            return {"success": False, "error": "Missing access token"}
        if not instrument_key:
            return {"success": False, "error": "Missing instrument_key"}
        if not quantity or quantity <= 0:
            return {"success": False, "error": "Invalid quantity"}
        if not entry_price or entry_price <= 0:
            return {"success": False, "error": "Invalid entry_price"}
        if not stop_loss or stop_loss <= 0:
            return {"success": False, "error": "Invalid stop_loss"}
        if not target_price or target_price <= 0:
            return {"success": False, "error": "Invalid target_price"}

        url = "https://api.upstox.com/v3/order/gtt/place"
        entry_trigger_type = "IMMEDIATE"
        if not self.is_market_open_ist():
            entry_trigger_type = "ABOVE" if transaction_type.upper() == "BUY" else "BELOW"

        payload = {
            "type": "MULTIPLE",
            "quantity": int(quantity),
            "product": product,
            "rules": [
                {
                    "strategy": "ENTRY",
                    "trigger_type": entry_trigger_type,
                    "trigger_price": float(entry_price)
                },
                {
                    "strategy": "TARGET",
                    "trigger_type": "IMMEDIATE",
                    "trigger_price": float(target_price)
                },
                {
                    "strategy": "STOPLOSS",
                    "trigger_type": "IMMEDIATE",
                    "trigger_price": float(stop_loss)
                }
            ],
            "instrument_token": instrument_key,
            "transaction_type": transaction_type
        }

        try:
            response = self.make_api_request(
                url=url,
                method="POST",
                data=payload,
                timeout=10,
                max_retries=2
            )
            if response and response.get("status") == "success":
                order_id = None
                if isinstance(response, dict):
                    data = response.get("data") or {}
                    if isinstance(data, dict):
                        order_id = data.get("order_id") or data.get("gtt_order_id") or data.get("id")
                        # Upstox v3 GTT: { "data": { "gtt_order_ids": ["GTT-..."] } }
                        inner = data.get("data") if isinstance(data.get("data"), dict) else {}
                        if not order_id and isinstance(inner, dict):
                            ids = inner.get("gtt_order_ids")
                            if isinstance(ids, list) and ids:
                                order_id = ids[0]
                            if not order_id:
                                order_id = inner.get("order_id") or inner.get("gtt_order_id")
                        # Some responses nest gtt_order_ids at data level
                        if not order_id and isinstance(data.get("gtt_order_ids"), list) and data["gtt_order_ids"]:
                            order_id = data["gtt_order_ids"][0]
                return {"success": True, "data": response, "order_id": order_id}

            # Extract error message from API response (handles 400 JSON body or None)
            err_msg = "GTT order failed"
            if isinstance(response, dict):
                err_msg = (
                    response.get("message")
                    or response.get("error")
                    or (response.get("errors", [{}])[0].get("message") if response.get("errors") else None)
                    or response.get("status")
                    or err_msg
                )
                if isinstance(err_msg, dict):
                    err_msg = err_msg.get("message") or str(err_msg)

            # Normalize fund/margin RMS errors — log as warning (no retry). Avoid matching bare "fund"
            # (e.g. inside unrelated words) which mislabeled non-funding errors as insufficient funds.
            err_lower = (err_msg or "").lower()
            looks_like_funding = (
                "insufficient" in err_lower
                or "funds" in err_lower
                or "margin" in err_lower
                or (
                    "balance" in err_lower
                    and ("insufficient" in err_lower or "low" in err_lower)
                )
            )
            if looks_like_funding:
                logger.warning(f"⚠️ GTT order skipped (funds/margin): {err_msg}")
                err_msg = f"Insufficient funds: {err_msg}" if "insufficient" not in err_lower else err_msg
            else:
                logger.error(f"❌ GTT order failed: {err_msg}")

            return {"success": False, "error": (err_msg or "GTT order failed")[:500], "data": response}
        except Exception as e:
            logger.error(f"❌ Exception placing GTT order: {str(e)}")
            return {"success": False, "error": str(e)[:500]}

    def get_order_details(self, order_id: str) -> Dict[str, Any]:
        """
        Fetch order details by order_id.
        """
        if not self.access_token:
            return {"success": False, "error": "Missing access token"}
        if not order_id:
            return {"success": False, "error": "Missing order_id"}

        url = f"https://api.upstox.com/v2/order/details?order_id={order_id}"
        try:
            response = self.make_api_request(
                url=url,
                method="GET",
                timeout=10,
                max_retries=2
            )
            if response and response.get("status") == "success":
                return {"success": True, "data": response}
            return {
                "success": False,
                "error": response.get("message") if isinstance(response, dict) else "Order details failed",
                "data": response
            }
        except Exception as e:
            logger.error(f"❌ Exception fetching order details: {str(e)}")
            return {"success": False, "error": str(e)}

    def get_order_book_today(self) -> Dict[str, Any]:
        """
        Today's orders (v2/order/retrieve-all). Used to find GTT child BUY fills by instrument_token.
        """
        if not self.access_token:
            return {"success": False, "error": "Missing access token", "orders": []}
        url = "https://api.upstox.com/v2/order/retrieve-all"
        try:
            response = self.make_api_request(
                url=url,
                method="GET",
                timeout=15,
                max_retries=2,
            )
            if response and response.get("status") == "success":
                raw = response.get("data")
                orders: List[Any] = []
                if isinstance(raw, list):
                    orders = raw
                elif isinstance(raw, dict) and isinstance(raw.get("orders"), list):
                    orders = raw["orders"]
                return {"success": True, "orders": orders, "data": response}
            return {
                "success": False,
                "error": response.get("message") if isinstance(response, dict) else "Order book failed",
                "orders": [],
                "data": response,
            }
        except Exception as e:
            logger.error(f"❌ Exception fetching order book: {str(e)}")
            return {"success": False, "error": str(e), "orders": []}

    def cancel_order(self, order_id: str) -> Dict[str, Any]:
        """
        Cancel order by order_id.
        """
        if not self.access_token:
            return {"success": False, "error": "Missing access token"}
        if not order_id:
            return {"success": False, "error": "Missing order_id"}

        url = f"https://api.upstox.com/v2/order/cancel?order_id={order_id}"
        try:
            response = self.make_api_request(
                url=url,
                method="POST",
                timeout=10,
                max_retries=2
            )
            if response and response.get("status") == "success":
                return {"success": True, "data": response}
            return {
                "success": False,
                "error": response.get("message") if isinstance(response, dict) else "Cancel failed",
                "data": response
            }
        except Exception as e:
            logger.error(f"❌ Exception cancelling order: {str(e)}")
            return {"success": False, "error": str(e)}

    def get_short_term_positions(self) -> Dict[str, Any]:
        """
        Current short-term portfolio positions (F&O, intraday, etc.).
        See: GET /v2/portfolio/short-term-positions
        """
        if not self.access_token:
            return {"success": False, "error": "Missing access token", "positions": []}
        url = "https://api.upstox.com/v2/portfolio/short-term-positions"
        try:
            response = self.make_api_request(
                url=url,
                method="GET",
                timeout=15,
                max_retries=2,
            )
            if response and response.get("status") == "success":
                raw = response.get("data")
                positions: List[Any] = []
                if isinstance(raw, list):
                    positions = raw
                elif isinstance(raw, dict) and isinstance(raw.get("positions"), list):
                    positions = raw["positions"]
                return {"success": True, "positions": positions, "data": response}
            return {
                "success": False,
                "error": response.get("message") if isinstance(response, dict) else "Positions failed",
                "positions": [],
                "data": response,
            }
        except Exception as e:
            logger.error(f"❌ Exception fetching short-term positions: {str(e)}")
            return {"success": False, "error": str(e), "positions": []}

    def cancel_gtt_order(self, gtt_order_id: str) -> Dict[str, Any]:
        """
        Cancel a GTT order by id (Upstox v3). IDs typically start with GTT-.
        See: https://upstox.com/developer/api-documentation/cancel-gtt-order
        """
        if not self.access_token:
            return {"success": False, "error": "Missing access token"}
        if not gtt_order_id or not str(gtt_order_id).strip():
            return {"success": False, "error": "Missing gtt_order_id"}
        url = "https://api.upstox.com/v3/order/gtt/cancel"
        try:
            response = self.make_api_request(
                url=url,
                method="DELETE",
                data={"gtt_order_id": str(gtt_order_id).strip()},
                timeout=15,
                max_retries=2,
            )
            if response and response.get("status") == "success":
                logger.warning(f"🛑 GTT CANCELLED: {gtt_order_id}")
                return {"success": True, "data": response}
            err = (
                (response or {}).get("message")
                if isinstance(response, dict)
                else "GTT cancel failed"
            )
            return {"success": False, "error": str(err), "data": response}
        except Exception as e:
            logger.error(f"❌ Exception cancelling GTT: {str(e)}")
            return {"success": False, "error": str(e)}

    def get_tick_size_by_instrument_key(self, instrument_key: str) -> Optional[float]:
        """
        Lookup tick size from instruments.json by instrument_key.
        """
        try:
            from pathlib import Path
            import json as json_lib

            if not instrument_key:
                return None

            instruments_file = Path("/home/ubuntu/trademanthan/data/instruments/nse_instruments.json")
            if not instruments_file.exists():
                instruments_file = Path(__file__).resolve().parent.parent.parent / "data" / "instruments" / "nse_instruments.json"
            if not instruments_file.exists():
                return None

            with open(instruments_file, "r") as f:
                instruments_data = json_lib.load(f)

            for inst in instruments_data:
                if isinstance(inst, dict) and inst.get("instrument_key") == instrument_key:
                    tick = inst.get("tick_size") or inst.get("tickSize")
                    if tick and float(tick) > 0:
                        return float(tick)
                    return None
        except Exception:
            return None

    def is_market_open_ist(self) -> bool:
        """
        Basic market-hours check for NSE (IST).
        """
        import pytz
        from datetime import datetime, time as dtime

        ist = pytz.timezone("Asia/Kolkata")
        now = datetime.now(ist)
        if now.weekday() >= 5:
            return False
        market_open = dtime(9, 15)
        market_close = dtime(15, 30)
        return market_open <= now.time() <= market_close
    
    def get_market_holidays(self, year: int = None) -> List[str]:
        """
        NSE/NFO trading holidays for ``year`` as YYYY-MM-DD.

        Upstox ``GET /v2/market/holidays`` returns the current-year calendar.
        ``GET /v2/market/holidays/{date}`` is a single-date lookup, so querying
        ``{year}-01-01`` only ever saw New Year Day. SPECIAL_TIMING and
        SETTLEMENT_HOLIDAY rows where NSE stays open are not trading holidays.
        """
        try:
            ist = pytz.timezone('Asia/Kolkata')
            now = datetime.now(ist)
            if year is None:
                year = now.year

            holiday_set = set()
            # 1) Known NSE holidays (fallback so expiry-day holidays like 2026-03-31 are never missed)
            for d in NSE_KNOWN_HOLIDAYS.get(year, []):
                holiday_set.add(d)

            # 2) Current-year Upstox calendar. Other years rely on the known list.
            if int(year) == int(now.year):
                url = "https://api.upstox.com/v2/market/holidays"
                response = requests.get(url, headers=self.get_headers(), timeout=10)

                if response.status_code == 200:
                    data = response.json()
                    if data.get('status') == 'success' and 'data' in data:
                        for holiday in data['data']:
                            if not nse_trading_closed_on_holiday(holiday):
                                continue
                            raw = holiday.get('date') if isinstance(holiday, dict) else holiday
                            normalized = _normalize_holiday_date(raw)
                            if normalized and normalized.startswith(f"{int(year):04d}-"):
                                holiday_set.add(normalized)

            holidays = sorted(holiday_set)
            logger.info(f"Market holidays for {year}: {len(holidays)} dates (API + known NSE fallback)")
            return holidays

        except Exception as e:
            logger.error(f"Error fetching market holidays: {str(e)}")
            return list(NSE_KNOWN_HOLIDAYS.get(year, []))
    
    def get_last_trading_date(self, reference_date: datetime = None) -> datetime:
        """
        Get the last trading date (excluding weekends and holidays)
        
        Args:
            reference_date: Date to check from (default: today)
            
        Returns:
            Last trading date as datetime object
        """
        try:
            ist = pytz.timezone('Asia/Kolkata')
            
            if reference_date is None:
                reference_date = datetime.now(ist)
            elif reference_date.tzinfo is None:
                reference_date = ist.localize(reference_date)
            
            # Get market holidays for current year
            holidays = self.get_market_holidays(reference_date.year)
            holiday_dates = set(holidays)
            
            # Start from reference date and go backwards
            current_date = reference_date.replace(hour=0, minute=0, second=0, microsecond=0)
            
            # Go back maximum 10 days to find last trading day
            for _ in range(10):
                # Check if it's a weekday (Monday=0, Sunday=6)
                if current_date.weekday() < 5:  # Monday to Friday
                    # Check if it's not a holiday
                    date_str = current_date.strftime('%Y-%m-%d')
                    if date_str not in holiday_dates:
                        logger.info(f"Last trading date: {date_str} (from {reference_date.strftime('%Y-%m-%d')})")
                        return current_date
                
                # Go to previous day
                current_date = current_date - timedelta(days=1)
            
            # If we couldn't find a trading day in last 10 days, return reference date
            logger.warning(f"Could not find trading day in last 10 days, using reference date")
            return reference_date
            
        except Exception as e:
            logger.error(f"Error getting last trading date: {str(e)}")
            return reference_date if reference_date else datetime.now(ist)
    
    def is_trading_day(self, date: datetime = None) -> bool:
        """
        Check if a given date is a trading day (not weekend or holiday)
        
        Args:
            date: Date to check (default: today)
            
        Returns:
            True if trading day, False otherwise
        """
        try:
            ist = pytz.timezone('Asia/Kolkata')
            
            if date is None:
                date = datetime.now(ist)
            elif date.tzinfo is None:
                date = ist.localize(date)
            
            # Check if weekend
            if date.weekday() >= 5:  # Saturday or Sunday
                return False
            
            # Check if holiday
            holidays = self.get_market_holidays(date.year)
            date_str = date.strftime('%Y-%m-%d')
            
            if date_str in holidays:
                logger.info(f"{date_str} is a market holiday")
                return False
            
            return True
            
        except Exception as e:
            logger.error(f"Error checking if trading day: {str(e)}")
            # Default to True if we can't determine (conservative approach)
            return True
    
    def check_index_trends(self) -> Dict[str, any]:
        """
        Check if NIFTY50 and BANKNIFTY are in opposite trends
        Uses historical candle data since market quote requires special permissions
        
        Returns:
            {
                'nifty_trend': 'bullish' | 'bearish' | 'neutral',
                'banknifty_trend': 'bullish' | 'bearish' | 'neutral',
                'opposite_trends': bool,
                'allow_trading': bool,
                'message': str,
                'nifty_data': {...},
                'banknifty_data': {...}
            }
        """
        try:
            # Use OHLC endpoint for more accurate and up-to-date data
            logger.info("Fetching NIFTY and BANKNIFTY data using OHLC endpoint")
            
            # Get OHLC data for both indices
            nifty_ohlc = self.get_ohlc_data(self.NIFTY50_KEY)
            banknifty_ohlc = self.get_ohlc_data(self.BANKNIFTY_KEY)
            
            nifty_day_open = 0
            nifty_ltp = 0
            banknifty_day_open = 0
            banknifty_ltp = 0
            
            # Process NIFTY OHLC data
            if nifty_ohlc and nifty_ohlc.get('open', 0) > 0:
                nifty_day_open = nifty_ohlc['open']
                nifty_ltp = nifty_ohlc['last_price'] if nifty_ohlc['last_price'] > 0 else nifty_ohlc['close']
                logger.info(f"NIFTY OHLC: Day Open={nifty_day_open}, LTP={nifty_ltp}")
            else:
                logger.warning("NIFTY OHLC data not available, using market quote data")
                # Fallback to market quote API
                nifty_quote = self.get_market_quote_by_key(self.NIFTY50_KEY)
                if nifty_quote:
                    nifty_ltp = nifty_quote.get('last_price', 0)
                    nifty_day_open = nifty_quote.get('ohlc', {}).get('open', 0)
                else:
                    nifty_day_open = 0
                    nifty_ltp = 0
            
            # Process BANKNIFTY OHLC data
            if banknifty_ohlc and banknifty_ohlc.get('open', 0) > 0:
                banknifty_day_open = banknifty_ohlc['open']
                banknifty_ltp = banknifty_ohlc['last_price'] if banknifty_ohlc['last_price'] > 0 else banknifty_ohlc['close']
                logger.info(f"BANKNIFTY OHLC: Day Open={banknifty_day_open}, LTP={banknifty_ltp}")
            else:
                logger.warning("BANKNIFTY OHLC data not available, using market quote data")
                # Fallback to market quote API
                banknifty_quote = self.get_market_quote_by_key(self.BANKNIFTY_KEY)
                if banknifty_quote:
                    banknifty_ltp = banknifty_quote.get('last_price', 0)
                    banknifty_day_open = banknifty_quote.get('ohlc', {}).get('open', 0)
                else:
                    banknifty_day_open = 0
                    banknifty_ltp = 0
            
            if nifty_day_open == 0 or banknifty_day_open == 0:
                logger.warning("Could not fetch index data")
                return {
                    'nifty_trend': 'unknown',
                    'banknifty_trend': 'unknown',
                    'opposite_trends': False,
                    'allow_trading': True,
                    'message': 'Index data unavailable',
                    'nifty_data': None,
                    'banknifty_data': None
                }
            
            # Determine trends by comparing day open vs current LTP
            # Bullish: LTP > Day Open
            # Bearish: LTP < Day Open
            nifty_trend = 'bullish' if nifty_ltp > nifty_day_open else ('bearish' if nifty_ltp < nifty_day_open else 'neutral')
            banknifty_trend = 'bullish' if banknifty_ltp > banknifty_day_open else ('bearish' if banknifty_ltp < banknifty_day_open else 'neutral')
            
            # Check if opposite
            opposite_trends = (nifty_trend == 'bullish' and banknifty_trend == 'bearish') or \
                             (nifty_trend == 'bearish' and banknifty_trend == 'bullish')
            
            allow_trading = not opposite_trends
            
            message = f"NIFTY: {nifty_trend.upper()} | BANKNIFTY: {banknifty_trend.upper()}"
            if opposite_trends:
                message = "NIFTY & BANKNIFTY in opposite trend, so NO NEW trade allowed"
            
            logger.info(f"Index check: NIFTY={nifty_trend} (Open:{nifty_day_open}, LTP:{nifty_ltp}), BANKNIFTY={banknifty_trend} (Open:{banknifty_day_open}, LTP:{banknifty_ltp}), Allow={allow_trading}")
            
            return {
                'nifty_trend': nifty_trend,
                'banknifty_trend': banknifty_trend,
                'opposite_trends': opposite_trends,
                'allow_trading': allow_trading,
                'message': message,
                'nifty_data': {
                    'day_open': nifty_day_open,
                    'ltp': nifty_ltp,
                    'last_price': nifty_ltp
                },
                'banknifty_data': {
                    'day_open': banknifty_day_open,
                    'ltp': banknifty_ltp,
                    'last_price': banknifty_ltp
                }
            }
            
        except Exception as e:
            logger.error(f"Error checking index trends: {str(e)}")
            return {
                'nifty_trend': 'unknown',
                'banknifty_trend': 'unknown',
                'opposite_trends': False,
                'allow_trading': True,  # Allow on error to not block
                'message': 'Index check failed',
                'nifty_data': None,
                'banknifty_data': None
            }
    
    def get_option_instrument_key(self, symbol: str, expiry_date: datetime, strike: float, option_type: str) -> Optional[str]:
        """
        Create option instrument key for Upstox API
        
        Format: NSE_FO|SYMBOL{YY}{MMM}{STRIKE}{CE/PE}
        Example: NSE_FO|RELIANCE25NOV1450CE
        
        Args:
            symbol: Stock symbol
            expiry_date: Expiry datetime
            strike: Strike price
            option_type: 'CE' or 'PE'
            
        Returns:
            Option instrument key or None
        """
        try:
            # Format: NSE_FO|SYMBOL{YY}{MMM}{STRIKE}{CE/PE}
            year_short = expiry_date.strftime('%y')  # Last 2 digits of year
            month_short = expiry_date.strftime('%b').upper()  # Short month name
            strike_int = int(strike)
            
            # Option instrument key format
            option_key = f"NSE_FO|{symbol}{year_short}{month_short}{strike_int}{option_type}"
            
            logger.info(f"Option instrument key: {option_key}")
            return option_key
            
        except Exception as e:
            logger.error(f"Error creating option instrument key: {str(e)}")
            return None
    
    def get_option_ltp(self, symbol: str, expiry_date: datetime, strike: float, option_type: str) -> Optional[float]:
        """
        Get LTP (Last Traded Price) for an option contract
        
        Args:
            symbol: Stock symbol
            expiry_date: Expiry datetime
            strike: Strike price
            option_type: 'CE' or 'PE'
            
        Returns:
            Option LTP or None
        """
        try:
            # Get option instrument key
            option_key = self.get_option_instrument_key(symbol, expiry_date, strike, option_type)
            
            if not option_key:
                return None
            
            # Try to get market quote for the option
            url = f"https://api.upstox.com/v2/market-quote/ltp"
            params = {'instrument_key': option_key}
            
            response = requests.get(url, headers=self.get_headers(), params=params, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                
                if data.get('status') == 'success' and 'data' in data:
                    option_data = data['data'].get(option_key, {})
                    ltp = option_data.get('last_price', 0)
                    
                    if ltp > 0:
                        logger.info(f"Option LTP for {option_key}: ₹{ltp}")
                        return float(ltp)
            
            # Fallback: Try historical candles for the option
            candles = self.get_historical_candles_by_instrument_key(option_key, interval="hours/1", days_back=2)
            
            if candles and len(candles) > 0:
                candles.sort(key=lambda x: x['timestamp'], reverse=True)
                ltp = round(candles[0]['close'], 2)
                logger.info(f"Option LTP from candle for {option_key}: ₹{ltp}")
                return ltp
            
            logger.warning(f"Could not get option LTP for {option_key}")
            return None
            
        except Exception as e:
            logger.error(f"Error getting option LTP: {str(e)}")
            return None
    
    def get_option_vwap(self, symbol: str, expiry_date: datetime, strike: float, option_type: str) -> Optional[float]:
        """
        Get VWAP for an option contract
        
        Args:
            symbol: Stock symbol
            expiry_date: Expiry datetime
            strike: Strike price
            option_type: 'CE' or 'PE'
            
        Returns:
            Option VWAP or None
        """
        try:
            # Get option instrument key
            option_key = self.get_option_instrument_key(symbol, expiry_date, strike, option_type)
            
            if not option_key:
                return None
            
            # Fetch hourly candles for the option
            candles = self.get_historical_candles_by_instrument_key(option_key, interval="hours/1", days_back=5)
            
            if not candles or len(candles) == 0:
                logger.warning(f"No candle data for option VWAP: {option_key}")
                return None
            
            # Calculate VWAP
            vwap = self.calculate_vwap(candles)
            
            if vwap > 0:
                logger.info(f"Option VWAP for {option_key}: ₹{vwap}")
                return vwap
            
            return None
            
        except Exception as e:
            logger.error(f"Error getting option VWAP: {str(e)}")
            return None
    
    def _fetch_historical_v2_candles(
        self,
        instrument_key: str,
        v2_interval: str,
        to_date: str,
        from_date: str,
    ) -> Optional[List[Dict]]:
        """
        GET https://api.upstox.com/v2/historical-candle/{instrument_key}/{interval}/{to_date}/{from_date}
        Instrument key is URL-encoded (e.g. NSE_FO%7C12345).
        """
        key_enc = quote(instrument_key, safe="")
        url = f"{UPSTOX_V2_HISTORICAL_BASE}/historical-candle/{key_enc}/{v2_interval}/{to_date}/{from_date}"
        logger.info(
            "📊 V2 historical-candle %s for %s (%s .. %s)",
            v2_interval,
            instrument_key,
            from_date,
            to_date,
        )
        data = self.make_api_request(url, method="GET", timeout=15, max_retries=2)
        if data and data.get("status") == "success" and "data" in data:
            raw = data["data"].get("candles", [])
            structured = _candles_rows_to_structured(raw)
            if structured:
                logger.info("✅ V2 fetched %s candles for %s", len(structured), instrument_key)
                return structured
            logger.warning(
                "⚠️ V2 HTTP 200 empty candles instrument_key=%s interval=%s from=%s to=%s body=%s",
                instrument_key,
                v2_interval,
                from_date,
                to_date,
                str(data)[:300],
            )
            return None
        body_snip = str(data)[:300] if data is not None else "None (non-200/timeout/429-deny/exception)"
        logger.warning(
            "⚠️ V2 no candle data instrument_key=%s interval=%s from=%s to=%s body=%s",
            instrument_key,
            v2_interval,
            from_date,
            to_date,
            body_snip,
        )
        return None

    def _fetch_historical_v3_candles(
        self,
        instrument_key: str,
        interval: str,
        to_date: str,
        from_date: str,
    ) -> Optional[List[Dict]]:
        url = f"{self.base_url}/historical-candle/{instrument_key}/{interval}/{to_date}/{from_date}"
        logger.info(f"📊 V3 Fetching {interval} candles for {instrument_key} ({from_date} to {to_date})")
        data = self.make_api_request(url, method="GET", timeout=15, max_retries=2)
        if data and data.get("status") == "success" and "data" in data:
            raw = data["data"].get("candles", [])
            structured = _candles_rows_to_structured(raw)
            if structured:
                logger.info(f"✅ V3 Fetched {len(structured)} candles for {instrument_key}")
                return structured
            logger.warning(
                "⚠️ V3 HTTP 200 empty candles instrument_key=%s interval=%s from=%s to=%s body=%s",
                instrument_key,
                interval,
                from_date,
                to_date,
                str(data)[:300],
            )
            return None
        body_snip = str(data)[:300] if data is not None else "None (non-200/timeout/429-deny/exception)"
        logger.warning(
            "⚠️ V3 No candle data instrument_key=%s interval=%s from=%s to=%s body=%s",
            instrument_key,
            interval,
            from_date,
            to_date,
            body_snip,
        )
        return None

    def _fetch_intraday_candles_v3(
        self, instrument_key: str, interval: str
    ) -> Optional[List[Dict]]:
        """Today's session candles from V3 intraday endpoint (live ratings)."""
        iv = (interval or "").strip().lower()
        if iv not in _INTRADAY_MERGE_INTERVALS:
            return None
        key_enc = quote(instrument_key, safe="")
        url = f"{self.base_url}/historical-candle/intraday/{key_enc}/{iv}"
        data = self.make_api_request(url, method="GET", timeout=15, max_retries=2)
        if data and data.get("status") == "success" and "data" in data:
            raw = data["data"].get("candles", [])
            structured = _candles_rows_to_structured(raw)
            if structured:
                logger.info(
                    "✅ V3 intraday %s: %s bars for %s (latest %s)",
                    iv,
                    len(structured),
                    instrument_key,
                    structured[-1].get("timestamp"),
                )
                return structured
            logger.warning(
                "upstox_http outcome=200_empty_candles status=200 "
                "exception_type=none body=%s rate_limit_headers={} "
                "instrument_key=%s interval=%s",
                str(data)[:300],
                instrument_key,
                iv,
            )
            return structured  # empty list
        body_snip = str(data)[:300] if data is not None else "None (non-200/timeout/429-deny/exception)"
        logger.warning(
            "upstox_http outcome=no_candle_data status=non_200_or_none "
            "exception_type=none body=%s rate_limit_headers={} "
            "instrument_key=%s interval=%s",
            body_snip,
            instrument_key,
            iv,
        )
        return None

    def get_historical_candles_by_instrument_key(
        self,
        instrument_key: str,
        interval: str = "hours/1",
        days_back: int = 2,
        *,
        range_end_date: Optional[date] = None,
    ) -> Optional[List[Dict]]:
        """
        Fetch historical candle data using instrument key directly
        Uses improved API request with automatic retry and token refresh
        
        Args:
            instrument_key: Full instrument key (e.g., "NSE_FO|RELIANCE25NOV1450CE")
            interval: Candle interval
            days_back: Number of days to fetch
            range_end_date: When set, use this IST calendar date as the API ``to_date``
                (end of the window) instead of today. Use for historical backtests so
                minute/daily ranges include the replay session and stay consistent when
                ``days_back`` is anchored from that date.
            
        Returns:
            List of candle data or None
        """
        try:
            from backend.config import settings

            use_v2 = getattr(settings, "UPSTOX_HISTORICAL_CANDLE_USE_V2", True)
            # Calculate date range (Upstox path: .../{to_date}/{from_date})
            ist = pytz.timezone("Asia/Kolkata")
            if range_end_date is not None:
                end_d = range_end_date
            else:
                end_d = datetime.now(ist).date()
            eff_days = int(days_back)
            span_cap = _upstox_v3_max_calendar_span_days(interval)
            if span_cap is not None and eff_days > span_cap:
                logger.info(
                    "Clamping historical candle days_back %s -> %s for interval %s (Upstox limit)",
                    eff_days,
                    span_cap,
                    interval,
                )
                eff_days = span_cap
            to_date = end_d.strftime("%Y-%m-%d")
            # Window the caller actually asked for (used for cache coverage + the
            # exact slice returned, so indicator math is identical to a direct fetch).
            req_from_date = (end_d - timedelta(days=eff_days)).strftime("%Y-%m-%d")

            iv = (interval or "").strip().lower()

            # Shared candle cache: only the live path (range_end_date unset) is
            # cached so exits/backtests/premarket that pass an explicit end date
            # are unaffected. Fetch a canonical (widest) window so engine/picker/RS
            # share one fetch; each caller still receives only its requested slice.
            cache_ok = range_end_date is None and getattr(
                settings, "UPSTOX_CANDLE_SHARED_CACHE_ENABLED", True
            )
            if cache_ok:
                from backend.services.market_data import candle_cache

                fetch_days = candle_cache.canonical_days_back(iv, eff_days)
                if span_cap is not None and fetch_days > span_cap:
                    fetch_days = span_cap
                ttl = (
                    getattr(settings, "UPSTOX_CANDLE_CACHE_TTL_INTRADAY_SEC", 150)
                    if iv in _INTRADAY_MERGE_INTERVALS
                    else getattr(settings, "UPSTOX_CANDLE_CACHE_TTL_DAILY_SEC", 900)
                )
                cached = candle_cache.get(instrument_key, iv, req_from_date, ttl)
                if cached is not None:
                    return cached
                from_date = (end_d - timedelta(days=fetch_days)).strftime("%Y-%m-%d")
            else:
                from_date = req_from_date

            candles: Optional[List[Dict]] = None
            # Historical / backtest windows (explicit range_end_date): use native V3
            # minutes/5|/15|/30. The live V2 path downloads 1-minute bars and aggregates,
            # which is far too heavy for multi-symbol range backtests (~15× payload).
            historical_native = range_end_date is not None and iv in {
                "minutes/5",
                "minutes/10",
                "minutes/15",
                "minutes/30",
            }
            if use_v2 and not historical_native:
                if iv == "minutes/5":
                    one = self._fetch_historical_v2_candles(instrument_key, "1minute", to_date, from_date)
                    candles = _aggregate_1m_to_n_minute(one, 5) if one else None
                elif iv == "minutes/10":
                    one = self._fetch_historical_v2_candles(instrument_key, "1minute", to_date, from_date)
                    candles = _aggregate_1m_to_n_minute(one, 10) if one else None
                elif iv == "minutes/15":
                    one = self._fetch_historical_v2_candles(instrument_key, "1minute", to_date, from_date)
                    candles = _aggregate_1m_to_n_minute(one, 15) if one else None
                elif iv == "minutes/30":
                    one = self._fetch_historical_v2_candles(instrument_key, "1minute", to_date, from_date)
                    candles = _aggregate_1m_to_n_minute(one, 30) if one else None
                else:
                    v2_tok = _v3_interval_to_v2_token(interval)
                    if v2_tok:
                        candles = self._fetch_historical_v2_candles(
                            instrument_key, v2_tok, to_date, from_date
                        )
            if candles is None:
                candles = self._fetch_historical_v3_candles(
                    instrument_key, interval, to_date, from_date
                )

            # Intraday V3 has today's session; historical minute/hour bars lag for F&O.
            # Merge when end anchor is "today" (live scan passes range_end_date=today) or
            # unset (default live fetches). Skip for past range_end_date (backtest/backfill).
            today_ist = datetime.now(ist).date()
            if iv in _INTRADAY_MERGE_INTERVALS and (
                range_end_date is None or range_end_date >= today_ist
            ):
                intra = self._fetch_intraday_candles_v3(instrument_key, iv)
                if intra:
                    candles = _merge_historical_with_intraday(
                        candles, intra, session_date=end_d
                    )

            # Populate the shared cache with the full (canonical) fetched span and
            # return only the caller's requested slice.
            if cache_ok and candles:
                from backend.services.market_data import candle_cache

                candle_cache.put(instrument_key, iv, from_date, to_date, candles)
                return candle_cache.filter_from(candles, req_from_date)
            return candles

        except Exception as e:
            logger.error(f"❌ Error fetching candles for {instrument_key}: {str(e)}")
            return None

    def get_candle_vwap_by_instrument_key(
        self, instrument_key: str, interval: str = "hours/1", days_back: int = 2
    ) -> Optional[float]:
        """
        Get VWAP-like typical price for the latest candle of the given interval.

        - If interval="days/1"  -> daily candle VWAP (previous/latest day in range)
        - If interval="hours/1" -> 1-hour candle VWAP
        - If interval="minutes/15" -> 15-minute candle VWAP

        Returns (high + low + close) / 3 for the most recent candle, or None if unavailable.
        """
        try:
            candles = self.get_historical_candles_by_instrument_key(
                instrument_key, interval=interval, days_back=days_back
            )
            if not candles:
                return None
            candles_sorted = sorted(candles, key=lambda c: c.get("timestamp") or "")
            latest = candles_sorted[-1]
            high = float(latest.get("high", 0) or 0)
            low = float(latest.get("low", 0) or 0)
            close = float(latest.get("close", 0) or 0)
            if high <= 0 or low <= 0 or close <= 0:
                return None
            vwap = (high + low + close) / 3.0
            return round(vwap, 4)
        except Exception as e:
            logger.debug(f"Candle VWAP ({interval}) for {instrument_key}: {e}")
            return None

    def get_monthly_candles_by_instrument_key(self, instrument_key: str, months_back: int = 4) -> Optional[List[Dict]]:
        """
        Fetch monthly candle data for pivot calculation (matches TradingView 1D chart).
        TradingView Auto pivot on 1D uses previous month's OHLC.
        """
        try:
            from backend.config import settings

            ist = pytz.timezone('Asia/Kolkata')
            end_date = datetime.now(ist)
            start_date = end_date - timedelta(days=months_back * 31)
            to_date = end_date.strftime("%Y-%m-%d")
            from_date = start_date.strftime("%Y-%m-%d")
            if getattr(settings, "UPSTOX_HISTORICAL_CANDLE_USE_V2", True):
                return self._fetch_historical_v2_candles(instrument_key, "month", to_date, from_date)
            url = f"{self.base_url}/historical-candle/{instrument_key}/months/1/{to_date}/{from_date}"
            data = self.make_api_request(url, method="GET", timeout=15, max_retries=2)
            if data and data.get('status') == 'success' and 'data' in data:
                candles = data['data'].get('candles', [])
                return _candles_rows_to_structured(candles)
            return None
        except Exception as e:
            logger.error(f"❌ Error fetching monthly candles for {instrument_key}: {str(e)}")
            return None
    
    def get_option_chain(
        self,
        symbol: str,
        use_next_month_expiry: bool = False,
        expiry_date: Optional[Union[date, datetime]] = None,
    ) -> Optional[Dict]:
        """
        Get option chain data for a symbol from Upstox
        
        Args:
            symbol: Stock symbol (e.g., "RELIANCE")
            use_next_month_expiry: If True, use next month's expiry (last Tuesday of next month).
                                  Useful for testing. Default False uses normal get_monthly_expiry logic.
            expiry_date: When set, use this expiry (``date`` or timezone-aware/naive ``datetime``)
                instead of ``get_monthly_expiry`` / ``use_next_month_expiry``.
            
        Returns:
            Option chain data or None
        """
        try:
            instrument_key = self.get_instrument_key(symbol)
            
            if not instrument_key:
                logger.error(f"❌ OPTION_CHAIN_FAIL: Could not get instrument key for {symbol} (get_instrument_key returned None/empty)")
                return None
            
            ist = pytz.timezone("Asia/Kolkata")
            if expiry_date is not None:
                if isinstance(expiry_date, datetime):
                    ed = expiry_date.astimezone(ist).date() if expiry_date.tzinfo else expiry_date.date()
                elif isinstance(expiry_date, date):
                    ed = expiry_date
                else:
                    logger.error("OPTION_CHAIN_FAIL: expiry_date must be date or datetime, got %s", type(expiry_date))
                    return None
                expiry_date_str = ed.strftime("%Y-%m-%d")
            elif use_next_month_expiry:
                ref = datetime.now(ist)
                ref = ref.replace(day=19)  # day > 18 => get_monthly_expiry returns next month
                monthly_expiry = self.get_monthly_expiry(reference_date=ref)
                expiry_date_str = monthly_expiry.strftime('%Y-%m-%d')
            else:
                monthly_expiry = self.get_monthly_expiry()
                expiry_date_str = monthly_expiry.strftime('%Y-%m-%d')
            
            # Upstox v2 API endpoint for option chain
            url = f"https://api.upstox.com/v2/option/chain"
            
            params = {
                'instrument_key': instrument_key,
                'expiry_date': expiry_date_str  # Monthly expiry date
            }
            
            logger.info(f"Fetching option chain for {symbol} with instrument_key={str(instrument_key)[:50]}, expiry={expiry_date_str}")
            response = requests.get(url, headers=self.get_headers(), params=params, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                
                if data.get('status') == 'success':
                    option_data = data.get('data', {})
                    logger.info(f"Fetched option chain for {symbol}")
                    # Log the structure of the returned data
                    if isinstance(option_data, dict):
                        logger.info(f"Option chain data structure for {symbol}: keys={list(option_data.keys())}, empty={len(option_data) == 0}")
                        if 'strikes' in option_data:
                            logger.info(f"Found 'strikes' key with {len(option_data['strikes']) if isinstance(option_data['strikes'], list) else 'non-list'} items")
                        else:
                            logger.warning(f"No 'strikes' key in option chain data for {symbol}. Available keys: {list(option_data.keys())}")
                    elif isinstance(option_data, list):
                        logger.info(f"Option chain data is a list with {len(option_data)} items for {symbol}")
                    else:
                        logger.warning(f"Unexpected option chain data type for {symbol}: {type(option_data)}")
                    return option_data
                else:
                    logger.warning(f"❌ OPTION_CHAIN_FAIL: API status != success for {symbol}: status={data.get('status')}, data={str(data)[:300]}")
                    return None
            else:
                err_preview = (response.text[:500] + '...') if len(response.text) > 500 else response.text
                logger.error(f"❌ OPTION_CHAIN_FAIL: Upstox API error for {symbol}: HTTP {response.status_code}, body={err_preview}")
                return None
                
        except Exception as e:
            logger.error(f"❌ OPTION_CHAIN_FAIL: Exception fetching option chain for {symbol}: {str(e)}", exc_info=True)
            return None
    
    def calculate_strike_interval(self, spot_price: float) -> float:
        """
        Calculate standard NSE strike interval based on spot price
        
        Returns:
            Strike interval (10, 50, or 100)
        """
        if spot_price < 1000:
            return 10
        elif spot_price < 5000:
            return 50
        else:
            return 100
    
    def get_monthly_expiry(self, reference_date: datetime = None) -> datetime:
        """
        Get the monthly derivative expiry date (last TUESDAY of the month).
        If that date is a trading holiday, use the previous trading day.
        
        Logic:
        - If current date <= 18th → Use current month's expiry
        - If current date > 18th → Use next month's expiry
        - Find last Tuesday of the expiry month
        - If last Tuesday is a holiday → use previous trading day
        
        Args:
            reference_date: Reference date (default: today)
            
        Returns:
            Expiry datetime (last Tuesday, or previous trading day if Tuesday is holiday)
        """
        try:
            ist = pytz.timezone('Asia/Kolkata')
            
            if reference_date is None:
                reference_date = datetime.now(ist)
            elif reference_date.tzinfo is None:
                reference_date = ist.localize(reference_date)
            
            # Determine which month's expiry to use
            if reference_date.day <= 18:
                # Use current month's expiry
                expiry_month = reference_date.month
                expiry_year = reference_date.year
            else:
                # Use next month's expiry
                if reference_date.month == 12:
                    expiry_month = 1
                    expiry_year = reference_date.year + 1
                else:
                    expiry_month = reference_date.month + 1
                    expiry_year = reference_date.year
            
            # Find last Tuesday of the expiry month
            # Start from last day of month and go backwards
            import calendar
            last_day = calendar.monthrange(expiry_year, expiry_month)[1]
            
            # Start from last day of month
            expiry_date = ist.localize(datetime(expiry_year, expiry_month, last_day))
            
            # Go backwards to find last Tuesday (weekday 1)
            while expiry_date.weekday() != 1:  # 1 = Tuesday
                expiry_date = expiry_date - timedelta(days=1)
            
            # If expiry date is a trading holiday, use previous trading day
            if not self.is_trading_day(expiry_date):
                logger.info(f"Monthly expiry {expiry_date.strftime('%d %b %Y')} is a trading holiday, using previous trading day")
                # Go backwards up to 10 days to find previous trading day
                for _ in range(10):
                    expiry_date = expiry_date - timedelta(days=1)
                    if self.is_trading_day(expiry_date):
                        logger.info(f"Adjusted expiry to previous trading day: {expiry_date.strftime('%d %b %Y %A')}")
                        break
            
            logger.info(f"Monthly expiry: {expiry_date.strftime('%d %b %Y %A')} (from reference: {reference_date.strftime('%d %b %Y')})")
            
            return expiry_date
            
        except Exception as e:
            logger.error(f"Error calculating monthly expiry: {str(e)}")
            # Fallback to end of month
            return reference_date if reference_date else datetime.now(ist)
    
    def get_otm1_strike(self, symbol: str, option_type: str = 'CE', spot_price: float = None) -> Optional[float]:
        """
        Get the OTM-1 strike price for a symbol
        
        Args:
            symbol: Stock symbol
            option_type: 'CE' for Call or 'PE' for Put
            spot_price: Current spot price (if not provided, will fetch)
            
        Returns:
            OTM-1 strike price or None
            
        OTM-1 Strike:
            - For CE (Call): First strike above current spot price
            - For PE (Put): First strike below current spot price
        """
        try:
            # Get current spot price if not provided
            if spot_price is None or spot_price == 0:
                spot_price = self.get_current_ltp(symbol)
                
            if not spot_price or spot_price == 0:
                logger.warning(f"Could not get spot price for {symbol}")
                return None
            
            # Try to get option chain from API first
            option_chain = self.get_option_chain(symbol)
            
            # If option chain API works, use it
            if option_chain and 'data' in option_chain:
                strikes = []
                
                for item in option_chain.get('data', []):
                    if 'strike_price' in item:
                        strikes.append(float(item['strike_price']))
                
                if strikes:
                    strikes = sorted(set(strikes))
                    
                    # Find OTM-1 strike
                    if option_type.upper() == 'CE':
                        otm1_strike = next((s for s in strikes if s > spot_price), None)
                    else:  # PE
                        otm1_strike = next((s for s in reversed(strikes) if s < spot_price), None)
                    
                    if otm1_strike:
                        logger.info(f"OTM-1 {option_type} strike for {symbol} (spot: ₹{spot_price}): ₹{otm1_strike} (from option chain)")
                        return otm1_strike
            
            # Fallback: Calculate OTM-1 strike based on standard NSE intervals
            logger.info(f"Using calculated strike for {symbol} (option chain not available)")
            
            strike_interval = self.calculate_strike_interval(spot_price)
            
            if option_type.upper() == 'CE':
                # For Call: Round up to next strike
                otm1_strike = (int(spot_price / strike_interval) + 1) * strike_interval
            else:  # PE
                # For Put: Round down to previous strike
                otm1_strike = int(spot_price / strike_interval) * strike_interval
            
            logger.info(f"Calculated OTM-1 {option_type} strike for {symbol} (spot: ₹{spot_price}, interval: {strike_interval}): ₹{otm1_strike}")
            return otm1_strike
                
        except Exception as e:
            logger.error(f"Error getting OTM-1 strike for {symbol}: {str(e)}")
            return None
    
    def get_simple_vwap(self, symbol: str) -> Optional[float]:
        """
        Get a simple VWAP for the stock using hourly candles
        Used for comparing with LTP to determine option type
        
        Args:
            symbol: Stock symbol
            
        Returns:
            VWAP value or None
        """
        try:
            # Fetch hourly candles for last 5 days to ensure sufficient data
            candles = self.get_historical_candles(symbol, interval="hours/1", days_back=5)
            
            if not candles or len(candles) == 0:
                logger.warning(f"No candle data for VWAP calculation for {symbol}")
                return None
            
            # Calculate VWAP from available candles (even if just 1 candle)
            vwap = self.calculate_vwap(candles)
            
            if vwap > 0:
                logger.info(f"VWAP for {symbol}: ₹{vwap} (from {len(candles)} candles)")
                return vwap
            else:
                logger.warning(f"VWAP calculation returned 0 for {symbol}")
                return None
            
        except Exception as e:
            logger.error(f"Error calculating VWAP for {symbol}: {str(e)}")
            return None
    
    def get_current_ltp(self, symbol: str) -> Optional[float]:
        """
        Get current Last Traded Price for a symbol
        Always returns the most recent LTP regardless of date
        
        Args:
            symbol: Stock symbol
            
        Returns:
            Last traded price or None
        """
        try:
            # Try market quote first (works during market hours)
            market_quote = self.get_market_quote(symbol)
            
            if market_quote and market_quote.get('last_price', 0) > 0:
                ltp = market_quote['last_price']
                logger.info(f"Current LTP for {symbol}: ₹{ltp} (from market quote)")
                return ltp
            
            # Fallback 1: Try 1-hour candles for last 5 days
            hour_candles = self.get_historical_candles(symbol, interval="hours/1", days_back=5)
            
            if hour_candles and len(hour_candles) > 0:
                # Sort by timestamp (most recent first)
                hour_candles.sort(key=lambda x: x['timestamp'], reverse=True)
                ltp = round(hour_candles[0]['close'], 2)
                logger.info(f"LTP for {symbol}: ₹{ltp} (from last 1-hour candle)")
                return ltp
            
            # Fallback 2: Try daily candles
            day_candles = self.get_historical_candles(symbol, interval="days/1", days_back=7)
            
            if day_candles and len(day_candles) > 0:
                day_candles.sort(key=lambda x: x['timestamp'], reverse=True)
                ltp = round(day_candles[0]['close'], 2)
                logger.info(f"LTP for {symbol}: ₹{ltp} (from last daily candle)")
                return ltp
            
            logger.warning(f"Could not get LTP for {symbol} - no candle data available")
            return None
            
        except Exception as e:
            logger.error(f"Error getting LTP for {symbol}: {str(e)}")
            return None
    
    def get_stock_ltp_from_market_quote(self, stock_name: str) -> Optional[float]:
        """
        Fetch LTP for a stock using the working market-quote endpoint
        
        Args:
            stock_name: Stock symbol (e.g., 'RELIANCE', 'TATASTEEL')
            
        Returns:
            LTP price as float, or None if not found
        """
        try:
            # Use the existing working get_market_quote method
            market_data = self.get_market_quote(stock_name)
            
            if market_data and market_data.get('last_price', 0) > 0:
                ltp = market_data['last_price']
                logger.info(f"LTP for {stock_name}: ₹{ltp}")
                return float(ltp)
            else:
                logger.warning(f"No LTP data found for {stock_name}")
                return None
                
        except Exception as e:
            logger.error(f"Error fetching LTP for {stock_name}: {str(e)}")
            return None
    
    def get_day_close_price(self, symbol: str) -> Optional[float]:
        """
        Get the most recent day's close price
        This gives the actual market close price
        
        Returns:
            Close price as float or None
        """
        try:
            # Get instrument key
            instrument_key = self.get_instrument_key(symbol)
            
            # Calculate date range - last 5 trading days
            ist = pytz.timezone('Asia/Kolkata')
            end_date = datetime.now(ist)
            start_date = end_date - timedelta(days=7)
            
            to_date = end_date.strftime("%Y-%m-%d")
            from_date = start_date.strftime("%Y-%m-%d")
            
            # Fetch daily candles (V3 API uses days/1 format)
            url = f"{self.base_url}/historical-candle/{instrument_key}/days/1/{to_date}/{from_date}"
            
            response = requests.get(url, headers=self.get_headers(), timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                if data.get('status') == 'success' and 'data' in data:
                    candles = data['data'].get('candles', [])
                    if candles and len(candles) > 0:
                        # Most recent day's close price (index 4 in array)
                        close_price = float(candles[0][4])
                        logger.info(f"Day close price for {symbol}: ₹{close_price}")
                        return close_price
            
            return None
            
        except Exception as e:
            logger.error(f"Error fetching day close for {symbol}: {str(e)}")
            return None
    
    def get_ohlc_data(self, instrument_key: str) -> Optional[Dict]:
        """
        Get OHLC data for an instrument using the OHLC endpoint
        
        Returns:
            {
                'open': float,
                'high': float,
                'low': float,
                'close': float,
                'last_price': float
            }
        """
        try:
            # OHLC endpoint (using v2 like other market-quote endpoints)
            url = f"https://api.upstox.com/v2/market-quote/ohlc?instrument_key={instrument_key}&interval=1d"
            
            # Make request
            response = requests.get(url, headers=self.get_headers(), timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                
                if data.get('status') == 'success' and 'data' in data:
                    # Try different key formats:
                    ohlc_data = None
                    
                    # Try to find the OHLC data
                    for key in data['data']:
                        if instrument_key in key:
                            ohlc_data = data['data'][key]
                            break
                    
                    if not ohlc_data and len(data['data']) > 0:
                        # Use first available data if exact match not found
                        ohlc_data = list(data['data'].values())[0]
                    
                    if ohlc_data:
                        ohlc = ohlc_data.get('ohlc', {})
                        last_price = float(ohlc_data.get('last_price', 0))
                        
                        result = {
                            'open': float(ohlc.get('open', 0)),
                            'high': float(ohlc.get('high', 0)),
                            'low': float(ohlc.get('low', 0)),
                            'close': float(ohlc.get('close', 0)),
                            'last_price': last_price
                        }
                        
                        logger.info(f"OHLC data for {instrument_key}: Open={result['open']}, Close={result['close']}, Last={result['last_price']}")
                        return result
                else:
                    logger.warning(f"No OHLC data found for {instrument_key} in response")
            elif response.status_code == 401:
                logger.warning(f"Token expired for {instrument_key}, attempting to refresh...")
                # Try to refresh token and retry once
                if self.refresh_access_token():
                    logger.info(f"Token refreshed, retrying OHLC request for {instrument_key}")
                    response = requests.get(url, headers=self.get_headers(), timeout=10)
                    if response.status_code == 200:
                        data = response.json()
                        if data.get('status') == 'success' and 'data' in data:
                            ohlc_data = None
                            for key in data['data']:
                                if instrument_key in key:
                                    ohlc_data = data['data'][key]
                                    break
                            if not ohlc_data and len(data['data']) > 0:
                                ohlc_data = list(data['data'].values())[0]
                            if ohlc_data:
                                ohlc = ohlc_data.get('ohlc', {})
                                last_price = float(ohlc_data.get('last_price', 0))
                                result = {
                                    'open': float(ohlc.get('open', 0)),
                                    'high': float(ohlc.get('high', 0)),
                                    'low': float(ohlc.get('low', 0)),
                                    'close': float(ohlc.get('close', 0)),
                                    'last_price': last_price
                                }
                                logger.info(f"OHLC data for {instrument_key} after token refresh: Open={result['open']}, Close={result['close']}")
                                return result
                else:
                    logger.error(f"Failed to refresh token for {instrument_key}")
            else:
                logger.error(f"OHLC API error for {instrument_key}: {response.status_code} - {response.text}")
                
        except Exception as e:
            logger.error(f"Error fetching OHLC data for {instrument_key}: {str(e)}")
            
        return None

    @staticmethod
    def extract_bid_ask_from_quote_data(quote_data: dict) -> Tuple[Optional[float], Optional[float]]:
        """Best bid/ask from Upstox market-quote payload (depth or flat fields)."""
        if not isinstance(quote_data, dict):
            return None, None
        depth = quote_data.get("depth") or {}
        buys = depth.get("buy") or []
        sells = depth.get("sell") or []
        bid = None
        ask = None
        if isinstance(buys, list) and buys:
            p = buys[0].get("price") if isinstance(buys[0], dict) else None
            if p is not None:
                try:
                    bid = float(p)
                except (TypeError, ValueError):
                    bid = None
        if isinstance(sells, list) and sells:
            p = sells[0].get("price") if isinstance(sells[0], dict) else None
            if p is not None:
                try:
                    ask = float(p)
                except (TypeError, ValueError):
                    ask = None
        if bid is None or bid <= 0:
            for k in ("best_bid_price", "bid_price"):
                v = quote_data.get(k)
                if v is not None:
                    try:
                        fv = float(v)
                        if fv > 0:
                            bid = fv
                            break
                    except (TypeError, ValueError):
                        pass
        if ask is None or ask <= 0:
            for k in ("best_ask_price", "ask_price"):
                v = quote_data.get(k)
                if v is not None:
                    try:
                        fv = float(v)
                        if fv > 0:
                            ask = fv
                            break
                    except (TypeError, ValueError):
                        pass
        return bid, ask

    def get_market_quote_by_key(self, instrument_key: str) -> Optional[Dict]:
        """
        Get real-time market quote (LTP) using instrument key directly
        Uses improved API request with automatic retry and token refresh
        
        Returns:
            {
                'last_price': float,
                'close_price': float,
                'ohlc': {...},
                optional 'bid_price', 'ask_price', 'spread_pct' when depth is present
            }
        """
        try:
            # Market quote endpoint (V2 API)
            url = f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={instrument_key}"
            
            # Use improved API request with retry and token refresh
            data = self.make_api_request(url, method="GET", timeout=10, max_retries=2)
            
            if data and data.get('status') == 'success' and 'data' in data:
                if not isinstance(data.get('data'), dict):
                    logger.error(f"❌ Invalid market quote data type for {instrument_key}: {type(data.get('data'))}")
                    return None
                # Try different key formats to find exact match
                # Upstox API may return keys in different formats than requested:
                # - Request: "NSE_FO|104500" (pipe separator)
                # - Response: "NSE_FO|104500" or "NSE_FO:104500" (colon separator) or other formats
                quote_data = None
                available_keys = list(data['data'].keys())
                
                # Strategy 1: Exact match
                if instrument_key in data['data']:
                    quote_data = data['data'][instrument_key]
                    logger.debug(f"✅ Found exact match for {instrument_key}")
                
                # Strategy 2: Handle pipe vs colon separator mismatch
                # Convert pipe to colon and vice versa for comparison
                if not quote_data:
                    # Try with colon instead of pipe
                    alt_key1 = instrument_key.replace('|', ':')
                    if alt_key1 in data['data']:
                        quote_data = data['data'][alt_key1]
                        logger.info(f"✅ Found match with colon separator: {alt_key1} (requested: {instrument_key})")
                    
                    # Try with pipe instead of colon
                    if not quote_data:
                        alt_key2 = instrument_key.replace(':', '|')
                        if alt_key2 in data['data']:
                            quote_data = data['data'][alt_key2]
                            logger.info(f"✅ Found match with pipe separator: {alt_key2} (requested: {instrument_key})")
                
                # Strategy 3: Case-insensitive normalized match (handles spaces, case differences)
                if not quote_data:
                    # Normalize: remove spaces, convert to uppercase, normalize separators to pipe
                    def normalize_key(key):
                        return key.replace(' ', '').replace(':', '|').upper()
                    
                    normalized_request = normalize_key(instrument_key)
                    for key in data['data']:
                        normalized_response = normalize_key(key)
                        if normalized_request == normalized_response:
                            quote_data = data['data'][key]
                            logger.info(f"✅ Found normalized match for {instrument_key} (response key: {key})")
                            break
                
                # Strategy 4: Extract core identifier and match (e.g., "NSE_FO|104500" -> "104500")
                if not quote_data:
                    # Extract the core identifier (token/number after separator)
                    core_id = None
                    for sep in ['|', ':']:
                        if sep in instrument_key:
                            core_id = instrument_key.split(sep)[-1]
                            break
                    if not core_id:
                        core_id = instrument_key.split()[-1] if ' ' in instrument_key else instrument_key
                    
                    if core_id:
                        for key in data['data']:
                            # Check if core_id appears in the key (at end or as substring)
                            if core_id in key or key.endswith(core_id) or key.endswith(f'|{core_id}') or key.endswith(f':{core_id}'):
                                quote_data = data['data'][key]
                                logger.info(f"✅ Found core ID match for {instrument_key} (core: {core_id}, response key: {key})")
                                break
                
                # Strategy 5: If still no match, use the first (and likely only) entry if response has exactly one key
                # This handles cases where API returns data in a different format but it's the correct instrument
                if not quote_data and len(data['data']) == 1:
                    # Only use this if we have exactly one response - it's likely the correct one
                    single_key = list(data['data'].keys())[0]
                    quote_data = data['data'][single_key]
                    logger.warning(f"⚠️ Using single response entry for {instrument_key} (response key: {single_key})")
                    logger.warning(f"   This assumes the API returned the correct instrument despite key format mismatch")
                
                # CRITICAL FIX: Remove dangerous fallback that uses first value
                # If we can't find a match, return None instead of using wrong data
                if not quote_data:
                    logger.error(f"❌ CRITICAL: No match found for instrument_key '{instrument_key}'")
                    logger.error(f"   Requested format: {instrument_key}")
                    logger.error(f"   Available keys in response ({len(available_keys)} total):")
                    for i, key in enumerate(available_keys[:10]):  # Show first 10 keys
                        logger.error(f"     [{i+1}] {key}")
                    if len(available_keys) > 10:
                        logger.error(f"     ... and {len(available_keys) - 10} more")
                    logger.error(f"   This prevents using wrong data for different instruments")
                    logger.error(f"   Possible causes:")
                    logger.error(f"     1. Instrument expired or no longer traded")
                    logger.error(f"     2. Format mismatch (pipe vs colon separator)")
                    logger.error(f"     3. Stale instrument_key in database")
                    logger.error(f"     4. API returned data for different instrument")
                    return None
                
                if quote_data:
                    ohlc = quote_data.get('ohlc', {})
                    ltp = float(quote_data.get('last_price', 0))
                    close_price = float(ohlc.get('close', ltp))
                    
                    # Additional validation: Ensure LTP is reasonable (not zero or negative)
                    if ltp <= 0:
                        logger.warning(f"⚠️ Invalid LTP (₹{ltp}) for {instrument_key} - returning None")
                        return None
                    
                    bid_px, ask_px = self.extract_bid_ask_from_quote_data(quote_data)
                    out = {
                        'last_price': ltp,
                        'close_price': close_price,
                        'ohlc': ohlc,
                        'open': float(ohlc.get('open', 0)),
                        'high': float(ohlc.get('high', 0)),
                        'low': float(ohlc.get('low', 0)),
                    }
                    if bid_px is not None and ask_px is not None and ask_px > 0 and bid_px <= ask_px:
                        out['bid_price'] = bid_px
                        out['ask_price'] = ask_px
                        out['spread_pct'] = (ask_px - bid_px) / ask_px * 100.0

                    # F&O: open interest (dashboard OI heatmap, diagnostics) — equities often omit these
                    def _qi(*keys: str) -> int:
                        for k in keys:
                            v = quote_data.get(k)
                            if v is not None and v != "":
                                try:
                                    return int(float(v))
                                except (TypeError, ValueError):
                                    continue
                        return 0

                    oi_v = _qi("oi", "open_interest", "openInterest")
                    oi_chg = _qi(
                        "change_in_oi",
                        "changeInOi",
                        "chgoi",
                        "chg_oi",
                        "pchangeinOpenInterest",
                    )
                    out["oi"] = oi_v
                    out["change_in_oi"] = oi_chg
                    try:
                        out["net_change"] = float(quote_data.get("net_change") or 0)
                    except (TypeError, ValueError):
                        out["net_change"] = 0.0
                    
                    logger.info(f"✅ Market quote for {instrument_key}: LTP=₹{ltp}, Close=₹{close_price}")
                    
                    return out
            
            logger.warning(f"⚠️ No valid quote data for {instrument_key}")
                
        except Exception as e:
            logger.error(f"❌ Error fetching market quote for {instrument_key}: {str(e)}")
            
        return None

    def get_market_quotes_batch_by_keys(
        self, instrument_keys: list[str], max_per_request: int = 500
    ) -> dict[str, float]:
        """
        Get real-time LTP (today's last traded price) for multiple instruments in one request.
        Upstox API supports up to 500 instrument keys per request.

        Returns:
            Dict mapping instrument_key -> last_price (float). Missing/failed keys are omitted.
        """
        if not instrument_keys:
            return {}
        result: dict[str, float] = {}
        keys_batch = instrument_keys[:max_per_request]
        try:
            # Comma-separated instrument keys (encode | etc, preserve comma)
            from urllib.parse import quote
            keys_param = ",".join(keys_batch)
            url = f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={quote(keys_param, safe=',')}"
            data = self.make_api_request(url, method="GET", timeout=15, max_retries=2)
            if not data or data.get("status") != "success" or "data" not in data:
                return result
            raw = data.get("data") or {}
            if not isinstance(raw, dict):
                return result

            def normalize_key(k: str) -> str:
                return k.replace(" ", "").replace(":", "|").upper()

            def find_last_price(req_key: str) -> float | None:
                if req_key in raw:
                    lp = raw[req_key].get("last_price", 0)
                    return float(lp) if lp and float(lp) > 0 else None
                alt1 = req_key.replace("|", ":")
                if alt1 in raw:
                    lp = raw[alt1].get("last_price", 0)
                    return float(lp) if lp and float(lp) > 0 else None
                alt2 = req_key.replace(":", "|")
                if alt2 in raw:
                    lp = raw[alt2].get("last_price", 0)
                    return float(lp) if lp and float(lp) > 0 else None
                norm_req = normalize_key(req_key)
                for resp_key, quote_data in raw.items():
                    if not isinstance(quote_data, dict):
                        continue
                    if normalize_key(resp_key) == norm_req:
                        lp = quote_data.get("last_price", 0)
                        return float(lp) if lp and float(lp) > 0 else None
                    # Upstox often keys LTP/quotes by trading symbol (e.g. MCX_FO:COPPER26SEPFUT)
                    # while callers request numeric instrument_key (MCX_FO|571298).
                    for tok_field in ("instrument_token", "instrument_key", "instrumentKey"):
                        tok = quote_data.get(tok_field)
                        if tok and normalize_key(str(tok)) == norm_req:
                            lp = quote_data.get("last_price", 0)
                            return float(lp) if lp and float(lp) > 0 else None
                return None

            for req_key in keys_batch:
                lp = find_last_price(req_key)
                if lp is not None:
                    result[req_key] = lp
        except Exception as e:
            logger.error(f"❌ Error fetching batch market quotes: {str(e)}")
        return result

    @staticmethod
    def normalize_instrument_key_cmp(k: str) -> str:
        return str(k or "").replace(":", "|").replace(" ", "").upper()

    @staticmethod
    def ltp_from_quote_snapshot(sn: Optional[Dict[str, Any]]) -> Optional[float]:
        """
        Same rules as daily_futures_service._ltp_from_snapshot_row: prefer last_price,
        else OHLC close (snapshot often has 0 last_price early session).
        """
        if not sn or not isinstance(sn, dict):
            return None
        lp = sn.get("last_price")
        try:
            if lp is not None and float(lp) > 0:
                return float(lp)
        except (TypeError, ValueError):
            pass
        ohlc = sn.get("ohlc") if isinstance(sn.get("ohlc"), dict) else {}
        for k in ("close", "last_price"):
            v = ohlc.get(k)
            try:
                if v is not None and float(v) > 0:
                    return float(v)
            except (TypeError, ValueError):
                continue
        return None

    def snapshot_for_requested_key(
        self,
        snaps: Dict[str, Dict[str, Any]],
        instrument_key: str,
    ) -> Optional[Dict[str, Any]]:
        """Pick quote dict for a key from a batch snapshot map (matches daily_futures key fallbacks)."""
        ik = instrument_key.strip()
        if not ik:
            return None
        if ik in snaps:
            s = snaps[ik]
            return s if isinstance(s, dict) else None
        nk = self.normalize_instrument_key_cmp(ik)
        for bk, s in snaps.items():
            if isinstance(s, dict) and self.normalize_instrument_key_cmp(str(bk)) == nk:
                return s
        return None

    def _lookup_batch_ltp_fuzzy(self, ltp_map: Dict[str, float], instrument_key: str) -> Optional[float]:
        ik = instrument_key.strip()
        if not ik:
            return None
        if ik in ltp_map:
            v = ltp_map[ik]
            try:
                if v and float(v) > 0:
                    return float(v)
            except (TypeError, ValueError):
                pass
        nk = self.normalize_instrument_key_cmp(ik)
        for bk, v in ltp_map.items():
            if self.normalize_instrument_key_cmp(str(bk)) != nk:
                continue
            try:
                if v and float(v) > 0:
                    return float(v)
            except (TypeError, ValueError):
                continue
        return None

    def fetch_raw_market_quote_quote_data(
        self,
        instrument_key: str,
        *,
        timeout: int = 15,
        max_retries: int = 2,
    ) -> Optional[Dict[str, Any]]:
        """
        Raw quote object from GET /v2/market-quote/quotes for one instrument (URL-encoded key).
        Unlike get_market_quote_by_key(), does not drop rows when last_price is 0 — keeps OHLC for LTP fallback.
        """
        ik = instrument_key.strip()
        if not ik:
            return None
        try:
            from urllib.parse import quote

            url = f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={quote(ik, safe=',')}"
            data = self.make_api_request(url, method="GET", timeout=timeout, max_retries=max_retries)
            if not data or data.get("status") != "success" or "data" not in data:
                return None
            raw = data.get("data") or {}
            if not isinstance(raw, dict) or not raw:
                return None

            def normalize_key(kk: str) -> str:
                return kk.replace(" ", "").replace(":", "|").upper()

            if ik in raw:
                qd = raw[ik]
                return qd if isinstance(qd, dict) else None
            alt1, alt2 = ik.replace("|", ":"), ik.replace(":", "|")
            for candidate in (alt1, alt2):
                if candidate in raw:
                    qd = raw[candidate]
                    return qd if isinstance(qd, dict) else None
            nreq = normalize_key(ik)
            for resp_key, qd in raw.items():
                if not isinstance(qd, dict):
                    continue
                if normalize_key(str(resp_key)) == nreq:
                    return qd
            if len(raw) == 1:
                only = next(iter(raw.values()))
                return only if isinstance(only, dict) else None
        except Exception as e:
            logger.warning("fetch_raw_market_quote_quote_data failed for %s: %s", instrument_key[:48], e)
        return None

    def resolve_market_quote_snapshot_for_key(
        self,
        instrument_key: str,
        *,
        request_timeout: int = 15,
        max_retries: int = 2,
        skip_batch_snapshot: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """
        Mirror daily_futures LTP resolution for one equity/F&O instrument key:
        1) get_market_quote_snapshots_batch (full snapshot, OHLC-aware LTP via ltp_from_quote_snapshot)
        2) get_market_quotes_batch_by_keys when snapshot has no usable LTP
        3) Raw single GET parse (OHLC fallback when last_price is 0)

        skip_batch_snapshot: when callers already merged a worthless row from a larger batch —
        skips step 1 to avoid a duplicate snapshot round-trip per symbol.
        """
        ik = instrument_key.strip()
        if not ik:
            return None
        tok = (getattr(self, "access_token", None) or "").strip()
        if not tok:
            return None
        if not skip_batch_snapshot:
            try:
                snaps = self.get_market_quote_snapshots_batch(
                    [ik],
                    max_per_request=10,
                    request_timeout=request_timeout,
                    max_retries=max_retries,
                )
                sn = self.snapshot_for_requested_key(snaps or {}, ik)
                if sn and self.ltp_from_quote_snapshot(sn) is not None:
                    return sn
            except Exception as ex:
                logger.debug("resolve snapshot batch failed %s: %s", ik[:48], ex)
        try:
            ltm = self.get_market_quotes_batch_by_keys([ik])
            lp = self._lookup_batch_ltp_fuzzy(ltm, ik)
            if lp is not None and lp > 0:
                return {"last_price": lp, "ohlc": {}}
        except Exception as ex:
            logger.debug("resolve batch LTP failed %s: %s", ik[:48], ex)
        raw = self.fetch_raw_market_quote_quote_data(ik, timeout=request_timeout, max_retries=max_retries)
        if raw and self.ltp_from_quote_snapshot(raw) is not None:
            return raw
        return None

    def get_market_quote_snapshots_batch(
        self,
        instrument_keys: list[str],
        max_per_request: int = 100,
        *,
        request_timeout: int = 20,
        max_retries: int = 2,
    ) -> dict[str, Dict[str, Any]]:
        """
        Full v2 market-quote payload per instrument (volume, oi, net_change, etc.).
        Same /v2/market-quote/quotes endpoint as batch LTP; chunk to respect rate limits.

        Returns:
            Map instrument_key (requested form) -> dict with last_price, volume, oi, change_in_oi, net_change, ohlc
        """
        out: dict[str, Dict[str, Any]] = {}
        if not instrument_keys:
            return out
        keys_batch = instrument_keys[:max_per_request]
        try:
            from urllib.parse import quote

            keys_param = ",".join(keys_batch)
            url = f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={quote(keys_param, safe=',')}"
            data = self.make_api_request(
                url, method="GET", timeout=request_timeout, max_retries=max_retries
            )
            if not data or data.get("status") != "success" or "data" not in data:
                logger.warning(
                    "Upstox market-quote GET: non-success or no data block "
                    "(method=GET url=%s instrument_keys=%s response_status=%s response_top_keys=%s)",
                    url,
                    keys_batch,
                    data.get("status") if isinstance(data, dict) else None,
                    list(data.keys())[:30] if isinstance(data, dict) else type(data).__name__,
                )
                return out
            raw = data.get("data") or {}
            if not isinstance(raw, dict):
                logger.warning(
                    "Upstox market-quote GET: data is not a dict (method=GET url=%s instrument_keys=%s raw_type=%s)",
                    url,
                    keys_batch,
                    type(raw).__name__,
                )
                return out

            def _qi(qd: Dict[str, Any], *keys: str) -> int:
                for k in keys:
                    v = qd.get(k)
                    if v is not None and v != "":
                        try:
                            return int(float(v))
                        except (TypeError, ValueError):
                            continue
                return 0

            for req_key in keys_batch:
                qd = match_upstox_batch_quote(raw, req_key)
                if not qd:
                    continue
                lp = float(qd.get("last_price") or 0)
                vol = float(qd.get("volume") or qd.get("vol") or qd.get("total_traded_volume") or 0)
                ohlc_pre = qd.get("ohlc") if isinstance(qd.get("ohlc"), dict) else {}
                if vol <= 0 and ohlc_pre:
                    vol = float(
                        ohlc_pre.get("volume")
                        or ohlc_pre.get("vol")
                        or ohlc_pre.get("traded_volume")
                        or 0
                    )
                oi_v = _qi(qd, "oi", "open_interest", "openInterest")
                oi_chg = _qi(
                    qd,
                    "change_in_oi",
                    "changeInOi",
                    "chgoi",
                    "chg_oi",
                    "pchangeinOpenInterest",
                )
                try:
                    net_chg = float(qd.get("net_change") or 0)
                except (TypeError, ValueError):
                    net_chg = 0.0
                ohlc = qd.get("ohlc") if isinstance(qd.get("ohlc"), dict) else {}

                def _pick_fp(q: Dict[str, Any], *names: str) -> float:
                    for n in names:
                        v = q.get(n)
                        if v is not None and v != "":
                            try:
                                f = float(v)
                                if f > 0:
                                    return f
                            except (TypeError, ValueError):
                                continue
                    return 0.0

                # Intraday average traded price / VWAP (used by Daily Futures conviction)
                atp = _pick_fp(
                    qd,
                    "average_price",
                    "atp",
                    "average_traded_price",
                    "vwap",
                    "session_vwap",
                )
                if not atp and isinstance(ohlc, dict):
                    atp = _pick_fp(ohlc, "average_price", "atp", "vwap", "ap")

                prev_close = _pick_fp(
                    qd,
                    "previous_close",
                    "prev_close",
                )
                if not prev_close and isinstance(ohlc, dict):
                    prev_close = _pick_fp(ohlc, "previous_close", "prev_close")
                out[req_key] = {
                    "last_price": lp,
                    "volume": vol,
                    "oi": oi_v,
                    "change_in_oi": oi_chg,
                    "net_change": net_chg,
                    "ohlc": ohlc,
                    "average_price": atp or None,
                    "previous_close": prev_close or None,
                    "close_price": _pick_fp(qd, "close_price") or None,
                }
            missing_keys = [k for k in keys_batch if k not in out]
            zero_last = [
                k for k in keys_batch if k in out and float(out[k].get("last_price") or 0) <= 0
            ]
            if missing_keys or zero_last:
                rsp_keys_sample = list(raw.keys())[:50] if isinstance(raw, dict) else []
                logger.warning(
                    "Upstox market-quote GET: unmatched or zero last_price "
                    "(method=GET url=%s requested=%s missing=%s zero_last_price=%s response_instrument_key_sample=%s)",
                    url,
                    keys_batch,
                    missing_keys,
                    zero_last,
                    rsp_keys_sample,
                )
        except Exception as e:
            logger.error(f"❌ Error fetching batch quote snapshots: {str(e)}")
        return out

    def get_market_quote(self, symbol: str) -> Optional[Dict]:
        """
        Get real-time market quote (LTP) for a symbol
        Uses V2 API as market quote is in V2
        
        Returns:
            {
                'last_price': float,
                'close_price': float,
                'ohlc': {...}
            }
        """
        try:
            # Get instrument key
            instrument_key = self.get_instrument_key(symbol)
            
            # Market quote endpoint (V2 API)
            url = f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={instrument_key}"
            
            # Make request
            response = requests.get(url, headers=self.get_headers(), timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                
                if data.get('status') == 'success' and 'data' in data:
                    # Try different key formats:
                    # 1. NSE_EQ|INE002A01018 (request format)
                    # 2. NSE_EQ:RELIANCE (response format with symbol)
                    # 3. Just iterate through data keys
                    
                    quote_data = None
                    
                    # Strategy 1: Exact match with instrument_key
                    if instrument_key in data['data']:
                        quote_data = data['data'][instrument_key]
                    
                    # Strategy 2: Try to find by symbol or instrument_key substring
                    if not quote_data:
                        for key in data['data'].keys():
                            if symbol.upper() in key.upper() or instrument_key in key:
                                quote_data = data['data'][key]
                                break
                    
                    # CRITICAL FIX: Remove dangerous fallback
                    # If we can't find a match, return None instead of using wrong data
                    if not quote_data:
                        available_keys = list(data['data'].keys())
                        logger.warning(f"⚠️ No match found for symbol '{symbol}' (instrument_key: {instrument_key})")
                        logger.warning(f"   Available keys in response: {available_keys[:3]}...")
                        # Return None instead of using first value
                        return None
                    
                    if quote_data:
                        ohlc = quote_data.get('ohlc', {})
                        ltp = float(quote_data.get('last_price', 0))
                        close = float(ohlc.get('close', 0))
                        
                        logger.info(f"Market quote for {symbol}: LTP={ltp}, Close={close}")
                        
                        return {
                            'last_price': ltp if ltp > 0 else close,
                            'close_price': close,
                            'open': float(ohlc.get('open', 0)),
                            'high': float(ohlc.get('high', 0)),
                            'low': float(ohlc.get('low', 0))
                        }
                
                logger.warning(f"No quote data found for {symbol} in response")
                return None
            else:
                logger.error(f"Market quote API error for {symbol}: {response.status_code} - {response.text}")
                return None
                
        except Exception as e:
            logger.error(f"Error fetching market quote for {symbol}: {str(e)}")
            return None
    
    def get_instrument_key(self, symbol: str) -> Optional[str]:
        """
        Convert stock symbol to Upstox instrument key
        Format: NSE_EQ|INE{ISIN_CODE}
        
        Uses symbol_isin_mapping for proper ISIN codes.
        Falls back to instruments_downloader when symbol not found (fixes Bearish "Missing option data").
        """
        try:
            from backend.services.symbol_isin_mapping import get_instrument_key as get_isin_key
            result = get_isin_key(symbol)
            # If we got fallback format (NSE_EQ|SYMBOL), try instruments_downloader for actual key
            if result and '|' in result and not result.split('|')[1].startswith('INE'):
                try:
                    from backend.services.instruments_downloader import instruments_downloader
                    sym_clean = symbol.strip().upper().replace("-EQ", "")
                    for try_sym in [sym_clean, sym_clean + "-EQ", symbol.strip().upper()]:
                        ik = instruments_downloader.get_instrument_key_by_symbol(try_sym)
                        if ik:
                            return ik
                except Exception:
                    pass
            return result
        except ImportError:
            try:
                from services.symbol_isin_mapping import get_instrument_key as get_isin_key
                return get_isin_key(symbol)
            except ImportError:
                try:
                    from symbol_isin_mapping import get_instrument_key as get_isin_key
                    return get_isin_key(symbol)
                except ImportError:
                    logger.error(f"❌ Could not import symbol_isin_mapping for {symbol}")
                    return None
    
    def calculate_vwap(self, candle_data: List[Dict]) -> float:
        """
        Calculate VWAP from candle data
        VWAP = Σ(Price × Volume) / Σ(Volume)
        Price = (High + Low + Close) / 3
        """
        if not candle_data:
            return 0.0
        
        try:
            total_pv = 0.0  # Price × Volume
            total_volume = 0.0
            
            for candle in candle_data:
                # Typical price
                typical_price = (candle['high'] + candle['low'] + candle['close']) / 3
                volume = candle['volume']
                
                total_pv += typical_price * volume
                total_volume += volume
            
            if total_volume > 0:
                return round(total_pv / total_volume, 2)
            return 0.0
            
        except Exception as e:
            logger.error(f"Error calculating VWAP: {str(e)}")
            return 0.0
    
    def vwap_slope(self, vwap1: float, time1: datetime, vwap2: float, time2: datetime) -> dict:
        """
        Calculate the inclination (slope angle) in degrees between two VWAP points
        for the same stock on the same day.
        
        The first VWAP (vwap1) is set as the origin (0) on the price axis.
        The angle is calculated between:
        - Point 1: (time1, 0) - starting point where price change = 0
        - Point 2: (time2, vwap_change) - end point where price change = vwap2 - vwap1
        
        Both positive (upward) and negative (downward) inclinations are considered.
        
        Args:
            vwap1: First VWAP value (origin point, set as 0 for calculation)
            time1: Timestamp of first VWAP (datetime object)
            vwap2: Second VWAP value (end point)
            time2: Timestamp of second VWAP (datetime object, should be later than time1)
        
        Returns:
            Dictionary with:
            - "status": "Yes" if absolute inclination is 45 degrees or more, "No" otherwise
            - "angle": float, angle in degrees
            - "direction": "upward", "downward", or "flat"
        
        Formula:
            - Set first VWAP as origin: price_change_at_start = 0
            - Calculate price change: vwap_change = vwap2 - vwap1
            - Calculate time difference in hours: time_diff_hours = (time2 - time1) in hours
            - For 45-degree angle: rise (price_change) should equal run (time_diff) when properly scaled
            - Scale time to match price units: normalized_time = time_diff_hours * scaling_factor
            - Scaling factor: 1% of starting price per hour (for visual chart matching)
            - Angle = arctan(|vwap_change| / normalized_time) * (180 / π)
            - Returns "Yes" if absolute angle >= 45 degrees
            
        Coordinate System:
            - X-axis: Time (normalized)
            - Y-axis: Price change from origin (vwap1 = 0)
            - Point 1: (0, 0) - time1, no price change
            - Point 2: (normalized_time, vwap_change) - time2, price change from origin
        """
        import math
        
        try:
            # Validate inputs
            if vwap1 <= 0 or vwap2 <= 0:
                logger.warning("Invalid VWAP values (must be > 0)")
                return {"status": "No", "angle": 0.0, "direction": "flat"}
            
            # Ensure both datetimes are timezone-aware (IST)
            ist = pytz.timezone('Asia/Kolkata')
            if time1.tzinfo is None:
                time1 = ist.localize(time1)
            elif time1.tzinfo != ist:
                time1 = time1.astimezone(ist)
            
            if time2.tzinfo is None:
                time2 = ist.localize(time2)
            elif time2.tzinfo != ist:
                time2 = time2.astimezone(ist)
            
            if time1 >= time2:
                logger.warning("time1 must be earlier than time2")
                return {"status": "No", "angle": 0.0, "direction": "flat"}
            
            # Calculate time difference in hours
            time_diff = time2 - time1
            time_diff_hours = time_diff.total_seconds() / 3600.0  # Convert to hours
            
            if time_diff_hours <= 0:
                logger.warning("Invalid time difference")
                return {"status": "No", "angle": 0.0, "direction": "flat"}
            
            # Set first VWAP as origin (0)
            # Calculate price change from origin
            vwap_change = vwap2 - vwap1
            vwap_change_absolute = abs(vwap_change)
            
            # Calculate scaling factor to normalize time axis to match price axis
            # For visual 45-degree angle: use 1% of starting price per hour as baseline
            # This means: if price changes by 1% of starting price per hour = 45 degrees
            # Scaling factor converts hours to price-equivalent units
            # Changed from 0.2% to 1% to produce more reasonable angles (0.2% was too small, causing angles >80°)
            scaling_factor_per_hour = vwap1 * 0.01  # 1% of starting price per hour
            
            # Normalize time to price-equivalent units
            # This allows us to compare price_change (Y-axis) with normalized_time (X-axis)
            normalized_time = time_diff_hours * scaling_factor_per_hour
            
            # Calculate angle using rise (price_change) and run (normalized_time)
            # For 45 degrees: rise = run, so ratio = 1
            # Angle = arctan(rise / run) = arctan(price_change / normalized_time)
            if normalized_time > 0:
                slope_ratio = vwap_change_absolute / normalized_time
            else:
                slope_ratio = 0
            
            # Determine direction
            direction = "upward" if vwap_change > 0 else "downward" if vwap_change < 0 else "flat"
            
            # Calculate angle in degrees
            # arctan gives angle in radians, convert to degrees
            # When slope_ratio = 1 (rise = run), angle = 45 degrees
            angle_radians = math.atan(slope_ratio)
            angle_degrees = math.degrees(angle_radians)
            
            logger.debug(f"VWAP Slope Calculation (Origin-Based):")
            logger.debug(f"  Origin point (VWAP1 = 0): ₹{vwap1:.2f} at {time1.strftime('%H:%M:%S')}")
            logger.debug(f"  End point (VWAP2): ₹{vwap2:.2f} at {time2.strftime('%H:%M:%S')}")
            logger.debug(f"  Price change from origin: ₹{vwap_change:.2f}")
            logger.debug(f"  Time difference: {time_diff_hours:.2f} hours")
            logger.debug(f"  Scaling factor: ₹{scaling_factor_per_hour:.2f} per hour")
            logger.debug(f"  Normalized time: ₹{normalized_time:.2f} (time-equivalent in price units)")
            logger.debug(f"  Slope ratio (rise/run): {slope_ratio:.4f}")
            logger.debug(f"  Angle: {angle_degrees:.2f} degrees ({direction})")
            
            # Return dictionary with status, angle, and direction
            status = "Yes" if angle_degrees >= 45.0 else "No"
            return {
                "status": status,
                "angle": round(angle_degrees, 2),
                "direction": direction
            }
                
        except Exception as e:
            logger.error(f"Error calculating VWAP slope: {str(e)}")
            import traceback
            traceback.print_exc()
            return "No"
    
    def get_historical_candles(self, symbol: str, interval: str = "hours/1", days_back: int = 2) -> Optional[List[Dict]]:
        """
        Fetch historical candle data from Upstox V3 API
        Uses improved API request with automatic retry and token refresh
        
        Args:
            symbol: Stock symbol (e.g., "RELIANCE")
            interval: Candle interval (hours/1 for 1-hour candles in V3 API)
            days_back: Number of days to fetch
            
        Returns:
            List of candle data or None
        """
        try:
            # Get instrument key (NSE_EQ|INE002A01018)
            instrument_key = self.get_instrument_key(symbol)
            
            if not instrument_key:
                logger.error(f"Could not get instrument key for {symbol}")
                return None
            
            # Calculate date range
            ist = pytz.timezone('Asia/Kolkata')
            end_date = datetime.now(ist)
            start_date = end_date - timedelta(days=days_back)
            
            # Format dates for API (YYYY-MM-DD)
            to_date = end_date.strftime("%Y-%m-%d")
            from_date = start_date.strftime("%Y-%m-%d")
            
            # Upstox V3 API endpoint
            # Format: /v3/historical-candle/{instrument_key}/hours/1/{to_date}/{from_date}
            url = f"{self.base_url}/historical-candle/{instrument_key}/{interval}/{to_date}/{from_date}"
            
            # Log the request for debugging
            logger.info(f"📊 Fetching {interval} candles for {symbol} ({from_date} to {to_date})")
            
            # Use improved API request with retry and token refresh
            data = self.make_api_request(url, method="GET", timeout=15, max_retries=2)
            
            if data and data.get('status') == 'success' and 'data' in data:
                candles = data['data'].get('candles', [])
                
                # Convert to structured format
                structured_candles = []
                for candle in candles:
                    # Upstox format: [timestamp, open, high, low, close, volume, oi]
                    if len(candle) >= 6:
                        rec = {
                            'timestamp': candle[0],
                            'open': float(candle[1]),
                            'high': float(candle[2]),
                            'low': float(candle[3]),
                            'close': float(candle[4]),
                            'volume': float(candle[5]),
                        }
                        if len(candle) >= 7:
                            try:
                                rec["oi"] = float(candle[6])
                            except (TypeError, ValueError, IndexError):
                                pass
                        structured_candles.append(rec)
                
                logger.info(f"✅ Fetched {len(structured_candles)} candles for {symbol}")
                return structured_candles
            else:
                logger.warning(f"⚠️ No candle data for {symbol}")
                return None
                
        except Exception as e:
            logger.error(f"❌ Error fetching candles for {symbol}: {str(e)}")
            return None
    
    def get_vwap_data(self, symbol: str, triggered_at: str = None) -> Dict[str, float]:
        """
        Get current hour VWAP, previous hour VWAP, and Last Traded Price for a symbol
        
        Args:
            symbol: Stock symbol
            triggered_at: Time when alert was triggered (e.g., "10:15 AM")
                         If provided, Last Price will be from the candle at this time
        
        Logic:
        - If triggered_at provided: Fetch Last Price from the candle at trigger time
        - During market hours: Uses real-time data with market quote API
        - After market close: Uses completed candle data
        - VWAP is cumulative from market open (matches TradingView)
        
        Returns:
            {
                'current_hour_vwap': float,
                'previous_hour_vwap': float,
                'last_traded_price': float,
                'close_price': float
            }
        """
        try:
            # Import and check if symbol is supported
            try:
                from services.symbol_isin_mapping import is_symbol_supported
            except ImportError:
                try:
                    from symbol_isin_mapping import is_symbol_supported
                except ImportError:
                    logger.warning("Could not import symbol_isin_mapping, using fallback")
                    return True  # Assume symbol is supported if import fails
            
            # Check if symbol is supported
            if not is_symbol_supported(symbol):
                logger.warning(f"Symbol {symbol} not in ISIN mapping - skipping")
                return {
                    'current_hour_vwap': 0.0,
                    'previous_hour_vwap': 0.0,
                    'last_traded_price': 0.0,
                    'close_price': 0.0
                }
            
            # Step 1: Try to get real-time market quote (works during market hours)
            market_quote = self.get_market_quote(symbol)
            
            # Step 2: Fetch 1-minute candles for VWAP calculation
            minute_candles = self.get_historical_candles(symbol, interval="minutes/1", days_back=2)
            
            if not minute_candles or len(minute_candles) < 60:
                logger.warning(f"Insufficient minute candle data for {symbol}")
                return {
                    'current_hour_vwap': 0.0,
                    'previous_hour_vwap': 0.0,
                    'last_traded_price': 0.0,
                    'close_price': 0.0
                }
            
            # Sort candles by timestamp (oldest first for cumulative VWAP)
            minute_candles.sort(key=lambda x: x['timestamp'], reverse=False)
            
            # Filter candles from current trading day only (9:15 AM to 3:30 PM)
            from datetime import datetime
            ist = pytz.timezone('Asia/Kolkata')
            current_time = datetime.now(ist)
            
            # Determine the trading day to use
            trading_day = current_time.strftime("%Y-%m-%d")
            # If weekend or after hours, use last Friday
            if current_time.weekday() >= 5 or (current_time.weekday() < 5 and current_time.hour < 9):
                # Use last trading day
                days_back = current_time.weekday() - 4 if current_time.weekday() > 4 else 1
                trading_day = (current_time - timedelta(days=days_back)).strftime("%Y-%m-%d")
            
            # Filter candles for the trading session
            session_candles = []
            for candle in minute_candles:
                ts_str = candle['timestamp']
                if trading_day in ts_str:
                    try:
                        hour = int(ts_str.split('T')[1].split(':')[0])
                        minute = int(ts_str.split(':')[1])
                        # Trading hours: 9:15 AM to 3:30 PM
                        if (hour == 9 and minute >= 15) or (hour >= 10 and hour < 15) or (hour == 15 and minute <= 30):
                            session_candles.append(candle)
                    except:
                        continue
            
            if len(session_candles) < 60:
                logger.warning(f"Insufficient session candles for {symbol}: {len(session_candles)}")
                session_candles = minute_candles[-375:] if len(minute_candles) >= 375 else minute_candles
            
            logger.info(f"Using {len(session_candles)} session candles for {symbol}")
            
            # Calculate cumulative VWAP from market open to now (TradingView style)
            # Current hour VWAP: All candles from market open to latest time
            current_hour_vwap = self.calculate_vwap(session_candles)
            
            # Previous hour VWAP: All candles from market open to 1 hour ago
            # Remove last 60 candles to get "previous hour" cumulative VWAP
            if len(session_candles) > 60:
                prev_hour_candles = session_candles[:-60]
            else:
                prev_hour_candles = session_candles[:max(1, len(session_candles)//2)]
            previous_hour_vwap = self.calculate_vwap(prev_hour_candles)
            
            # Determine Last Traded Price
            # If triggered_at is provided, use the candle at that specific time
            if triggered_at:
                try:
                    # Parse the triggered_at time (e.g., "10:15 AM" or "2:34 pm")
                    from dateutil import parser
                    import re
                    
                    # Clean up the time string and parse it
                    time_str = triggered_at.strip()
                    
                    # Try to parse various time formats
                    # Handle formats like "10:15 AM", "2:34 pm", "14:30"
                    try:
                        # Parse the time string
                        parsed_time = parser.parse(time_str, fuzzy=True)
                        # Combine with today's date in IST
                        trigger_datetime = current_time.replace(
                            hour=parsed_time.hour,
                            minute=parsed_time.minute,
                            second=0,
                            microsecond=0
                        )
                        
                        # Convert trigger time to timestamp for comparison
                        trigger_timestamp = int(trigger_datetime.timestamp() * 1000)
                        
                        logger.info(f"Looking for candle at trigger time {trigger_datetime.strftime('%Y-%m-%d %H:%M:%S')} (timestamp: {trigger_timestamp}) for {symbol}")
                        
                        # Find the candle closest to (but not after) the trigger time
                        closest_candle = None
                        min_diff = float('inf')
                        
                        for candle in session_candles:
                            # Convert candle timestamp to milliseconds
                            if isinstance(candle['timestamp'], str):
                                # Handle ISO date string format (e.g., '2025-10-17T09:15:00+05:30')
                                candle_dt = parser.parse(candle['timestamp'])
                                candle_timestamp = int(candle_dt.timestamp() * 1000)
                            else:
                                # Already numeric timestamp
                                candle_timestamp = int(candle['timestamp'])
                            
                            # Only consider candles at or before the trigger time
                            if candle_timestamp <= trigger_timestamp:
                                diff = trigger_timestamp - candle_timestamp
                                if diff < min_diff:
                                    min_diff = diff
                                    closest_candle = candle
                        
                        if closest_candle:
                            last_traded_price = round(closest_candle['close'], 2)
                            close_price = round(closest_candle['close'], 2)
                            # Convert timestamp for display
                            if isinstance(closest_candle['timestamp'], str):
                                candle_time = parser.parse(closest_candle['timestamp'])
                            else:
                                candle_time = datetime.fromtimestamp(int(closest_candle['timestamp'])/1000, ist)
                            logger.info(f"Using trigger-time candle close for {symbol}: ₹{last_traded_price} (candle at {candle_time.strftime('%H:%M')})")
                        else:
                            # Fallback to latest candle if no match found
                            last_traded_price = round(session_candles[-1]['close'], 2)
                            close_price = round(session_candles[-1]['close'], 2)
                            logger.warning(f"No candle found at trigger time for {symbol}, using latest: ₹{last_traded_price}")
                    except Exception as parse_error:
                        logger.warning(f"Could not parse triggered_at '{triggered_at}' for {symbol}: {str(parse_error)}")
                        # Fallback to latest candle
                        last_traded_price = round(session_candles[-1]['close'], 2)
                        close_price = round(session_candles[-1]['close'], 2)
                        logger.info(f"Fallback: Using last session candle close for {symbol}: ₹{last_traded_price}")
                        
                except Exception as trigger_error:
                    logger.warning(f"Error processing triggered_at for {symbol}: {str(trigger_error)}")
                    # Fallback to latest candle
                    last_traded_price = round(session_candles[-1]['close'], 2)
                    close_price = round(session_candles[-1]['close'], 2)
                    logger.info(f"Fallback: Using last session candle close for {symbol}: ₹{last_traded_price}")
            
            # If no triggered_at, use current logic
            elif market_quote and market_quote['last_price'] > 0:
                # Market is open - use real-time LTP
                last_traded_price = market_quote['last_price']
                close_price = market_quote['close_price']
                logger.info(f"Using real-time LTP for {symbol}: ₹{last_traded_price}")
            else:
                # Market closed - use close from last completed candle
                # Use the most recent candle's close
                last_traded_price = round(session_candles[-1]['close'], 2)
                close_price = round(session_candles[-1]['close'], 2)
                logger.info(f"Using last session candle close for {symbol}: ₹{last_traded_price}")
            
            logger.info(f"Data for {symbol}: LTP={last_traded_price}, Current VWAP={current_hour_vwap}, Previous VWAP={previous_hour_vwap}")
            
            return {
                'current_hour_vwap': current_hour_vwap,
                'previous_hour_vwap': previous_hour_vwap,
                'last_traded_price': last_traded_price,
                'close_price': close_price
            }
            
        except Exception as e:
            logger.error(f"Error getting VWAP data for {symbol}: {str(e)}")
            return {
                'current_hour_vwap': 0.0,
                'previous_hour_vwap': 0.0,
                'last_traded_price': 0.0,
                'close_price': 0.0
            }
    
    def enrich_stocks_with_options(self, stocks: List[Dict], alert_name: str = "", forced_option_type: str = None) -> List[Dict]:
        """
        Enrich stock list with current LTP and OTM-1 option strike
        
        Args:
            stocks: List of stock dicts with 'stock_name' and 'trigger_price'
            alert_name: Alert name (not used for option type anymore)
            forced_option_type: Force a specific option type ('CE' or 'PE'). If None, determine based on LTP vs VWAP
            
        Returns:
            List of enriched stock dicts with LTP and option strike added
            
        Option Type Logic:
            - If forced_option_type is provided, use that
            - Otherwise: LTP > VWAP → CE (Call), LTP < VWAP → PE (Put)
        """
        enriched_stocks = []
        
        if forced_option_type:
            logger.info(f"Enriching stocks with forced option type: {forced_option_type}")
        else:
            logger.info(f"Enriching stocks with option strikes based on LTP vs VWAP comparison")
        
        for stock in stocks:
            stock_name = stock.get('stock_name', '')
            
            # Get current LTP (always latest, not historical)
            ltp = self.get_current_ltp(stock_name)
            
            if not ltp or ltp == 0:
                logger.warning(f"Could not get LTP for {stock_name}, skipping option strike")
                enriched_stock = stock.copy()
                enriched_stock['last_traded_price'] = 0.0
                enriched_stock['otm1_strike'] = 0.0
                enriched_stock['option_type'] = forced_option_type if forced_option_type else 'CE'
                enriched_stock['vwap'] = 0.0
                enriched_stocks.append(enriched_stock)
                continue
            
            # Get VWAP for comparison (but don't display it)
            # Use simple VWAP from hourly candles
            vwap = self.get_simple_vwap(stock_name)
            
            # Determine option type
            if forced_option_type:
                # Use forced option type
                option_type = forced_option_type
                logger.info(f"{stock_name}: Using forced option type {option_type}")
            elif not vwap or vwap == 0:
                # Default to CE if VWAP unavailable
                option_type = 'CE'
                logger.warning(f"Could not get VWAP for {stock_name}, defaulting to CE")
            else:
                # Determine option type based on LTP vs VWAP
                if ltp > vwap:
                    option_type = 'CE'
                    logger.info(f"{stock_name}: LTP (₹{ltp}) > VWAP (₹{vwap}) → CE")
                else:
                    option_type = 'PE'
                    logger.info(f"{stock_name}: LTP (₹{ltp}) < VWAP (₹{vwap}) → PE")
            
            # Get OTM-1 strike based on determined option type
            otm1_strike = self.get_otm1_strike(stock_name, option_type=option_type, spot_price=ltp)
            
            # Get monthly expiry date
            expiry_date = self.get_monthly_expiry()
            
            # Format the option contract string and fetch option data
            option_contract = ""
            option_ltp = 0.0
            option_vwap = 0.0
            
            if otm1_strike and otm1_strike > 0:
                strike_int = int(otm1_strike)  # Remove decimal
                option_text = "CALL" if option_type == 'CE' else "PUT"
                expiry_str = expiry_date.strftime('%d %b').upper()
                
                option_contract = f"{stock_name} {expiry_str} {strike_int} {option_text}"
                
                # Fetch option LTP and VWAP
                logger.info(f"Fetching option data for {option_contract}")
                option_ltp = self.get_option_ltp(stock_name, expiry_date, otm1_strike, option_type)
                option_vwap = self.get_option_vwap(stock_name, expiry_date, otm1_strike, option_type)
            
            # Add data to stock
            enriched_stock = stock.copy()
            enriched_stock['last_traded_price'] = ltp
            enriched_stock['otm1_strike'] = otm1_strike if otm1_strike else 0.0
            enriched_stock['option_type'] = option_type
            enriched_stock['vwap'] = vwap  # Store but don't display (stock VWAP)
            enriched_stock['option_contract'] = option_contract
            enriched_stock['option_ltp'] = option_ltp if option_ltp else 0.0
            enriched_stock['option_vwap'] = option_vwap if option_vwap else 0.0
            
            enriched_stocks.append(enriched_stock)
        
        return enriched_stocks
    
    def get_stock_ltp_and_vwap(self, stock_symbol: str) -> Optional[Dict]:
        """
        Get both LTP and VWAP for a stock in a single call with fallback mechanisms
        Uses improved API request with automatic retry and token refresh
        
        Args:
            stock_symbol: Stock symbol (e.g., "RELIANCE")
            
        Returns:
            {'ltp': float, 'vwap': float} or None if completely unable to fetch
        """
        try:
            # Get proper instrument key with ISIN code
            instrument_key = self.get_instrument_key(stock_symbol)
            
            if not instrument_key:
                logger.warning(f"⚠️ Could not get instrument key for {stock_symbol}")
                return None
            
            # Try Method 1: Use market quote API (includes VWAP if available)
            url = f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={instrument_key}"
            
            # Use improved API request with retry and token refresh
            data = self.make_api_request(url, method="GET", timeout=10, max_retries=2)
            
            if data and data.get('status') == 'success' and 'data' in data:
                quote_data = None
                
                for key in data['data']:
                    if instrument_key in key or stock_symbol in key:
                        quote_data = data['data'][key]
                        break
                
                if not quote_data and len(data['data']) > 0:
                    quote_data = list(data['data'].values())[0]
                
                if quote_data:
                    ltp = float(quote_data.get('last_price', 0))
                    
                    # Try to get VWAP from quote (some responses include it)
                    vwap = quote_data.get('vwap', 0) or quote_data.get('average_price', 0)
                    
                    # If VWAP not in quote, calculate from historical candles
                    if not vwap or vwap == 0:
                        logger.info(f"VWAP not in market quote for {stock_symbol}, fetching from candles")
                        vwap = self.get_stock_vwap(stock_symbol)
                    
                    if ltp > 0:
                        logger.info(f"✅ Fetched LTP and VWAP for {stock_symbol}: LTP=₹{ltp:.2f}, VWAP=₹{vwap:.2f}")
                        return {
                            'ltp': ltp,
                            'vwap': float(vwap) if vwap else 0.0
                        }
            else:
                logger.warning(f"Market quote API failed for {stock_symbol}, falling back to historical candles")
                
            # Method 2 fallback: Use historical candles for both LTP and VWAP
            vwap = self.get_stock_vwap(stock_symbol)
            ltp = self.get_stock_ltp_from_market_quote(stock_symbol)
            
            # Ensure we have valid values (not None)
            ltp_value = ltp if ltp is not None else 0.0
            vwap_value = vwap if vwap is not None else 0.0
            
            if ltp_value > 0 or vwap_value > 0:
                logger.info(f"✅ Fallback success for {stock_symbol}: LTP=₹{ltp_value:.2f}, VWAP=₹{vwap_value:.2f}")
                return {
                    'ltp': ltp_value,
                    'vwap': vwap_value
                }
                
        except Exception as e:
            logger.error(f"❌ Error getting LTP and VWAP for {stock_symbol}: {str(e)}")
            import traceback
            logger.debug(traceback.format_exc())
        
        return None
    
    def get_stock_vwap(self, stock_symbol: str) -> float:
        """
        Calculate VWAP for a stock using Upstox historical candle data
        Uses improved API request with automatic retry and token refresh
        
        Args:
            stock_symbol: Stock symbol (e.g., "RELIANCE")
            
        Returns:
            VWAP value or 0.0 if unable to fetch
        """
        try:
            # Get proper instrument key with ISIN code
            instrument_key = self.get_instrument_key(stock_symbol)
            
            if not instrument_key:
                logger.warning(f"⚠️ Could not get instrument key for {stock_symbol}")
                return 0.0
            
            # Fetch intraday historical candles (1 hour interval)
            url = f"https://api.upstox.com/v3/historical-candle/intraday/{instrument_key}/hours/1"
            
            # Use improved API request with retry and token refresh
            data = self.make_api_request(url, method="GET", timeout=10, max_retries=2)
            
            if data and data.get('status') == 'success':
                candles = data.get('data', {}).get('candles', [])
                
                if candles and len(candles) > 0:
                    # Calculate VWAP from candles
                    total_pv = 0.0  # Price × Volume
                    total_volume = 0.0
                    
                    for candle in candles:
                        try:
                            # Candle format: [timestamp, open, high, low, close, volume]
                            if len(candle) >= 6:
                                open_price = float(candle[1])
                                high = float(candle[2])
                                low = float(candle[3])
                                close = float(candle[4])
                                volume = float(candle[5])
                                
                                # Typical price
                                typical_price = (high + low + close) / 3
                                
                                total_pv += typical_price * volume
                                total_volume += volume
                        except (ValueError, IndexError) as e:
                            logger.warning(f"⚠️ Error parsing candle for {stock_symbol}: {e}")
                            continue
                    
                    if total_volume > 0:
                        vwap = total_pv / total_volume
                        logger.info(f"✅ Calculated VWAP for {stock_symbol}: ₹{vwap:.2f} (from {len(candles)} candles)")
                        return round(vwap, 2)
                    else:
                        logger.warning(f"⚠️ Zero volume in candle data for {stock_symbol}")
                else:
                    logger.warning(f"⚠️ No candle data available for {stock_symbol}")
            else:
                logger.warning(f"⚠️ Failed to fetch VWAP candles for {stock_symbol}")
                
        except Exception as e:
            logger.error(f"❌ Error calculating VWAP for {stock_symbol}: {str(e)}")
            import traceback
            logger.debug(traceback.format_exc())
        
        return 0.0
    
    def get_previous_trading_day_vwap(self, stock_symbol: str, reference_time: datetime = None) -> Optional[Dict]:
        """
        Get the previous trading day's daily VWAP (close price) as fallback for VWAP slope calculation
        
        Args:
            stock_symbol: Stock symbol (e.g., "RELIANCE")
            reference_time: Reference time to calculate previous trading day from (default: now)
            
        Returns:
            Dict with 'vwap' and 'time' keys, or None if unavailable
            {
                'vwap': float,  # Previous trading day's close price (daily VWAP)
                'time': datetime  # Previous trading day's date at market close (3:30 PM)
            }
        """
        try:
            ist = pytz.timezone('Asia/Kolkata')
            
            if reference_time is None:
                reference_time = datetime.now(ist)
            elif reference_time.tzinfo is None:
                reference_time = ist.localize(reference_time)
            
            # Get the last trading date
            last_trading_date = self.get_last_trading_date(reference_time)
            
            # If last trading date is same as reference date, go back one more day
            if last_trading_date.date() >= reference_time.date():
                # Go back one more day from last trading date
                last_trading_date = last_trading_date - timedelta(days=1)
                last_trading_date = self.get_last_trading_date(last_trading_date)
            
            # Fetch daily candle for the previous trading day
            daily_candles = self.get_historical_candles(stock_symbol, interval="days/1", days_back=7)
            
            if not daily_candles or len(daily_candles) == 0:
                logger.warning(f"⚠️ No daily candles available for {stock_symbol}")
                return None
            
            # Find the candle for the previous trading day
            target_date_str = last_trading_date.strftime('%Y-%m-%d')
            previous_day_candle = None
            
            for candle in daily_candles:
                candle_timestamp = candle.get('timestamp', '')
                if target_date_str in candle_timestamp:
                    previous_day_candle = candle
                    break
            
            # If exact date not found, use the most recent daily candle (which should be previous trading day)
            if not previous_day_candle and len(daily_candles) > 0:
                # Sort by timestamp (most recent first)
                daily_candles.sort(key=lambda x: x.get('timestamp', ''), reverse=True)
                # Get the most recent candle (should be previous trading day)
                previous_day_candle = daily_candles[0]
                logger.info(f"📊 Using most recent daily candle for {stock_symbol} (date: {previous_day_candle.get('timestamp', 'unknown')})")
            
            if previous_day_candle:
                # For daily candle, VWAP is typically the close price
                daily_vwap = previous_day_candle.get('close', 0)
                
                if daily_vwap and daily_vwap > 0:
                    # Set time to market close of previous trading day (3:30 PM)
                    prev_day_close_time = last_trading_date.replace(hour=15, minute=30, second=0, microsecond=0)
                    
                    logger.info(f"✅ Previous trading day VWAP for {stock_symbol}: ₹{daily_vwap:.2f} (date: {last_trading_date.strftime('%Y-%m-%d')})")
                    
                    return {
                        'vwap': daily_vwap,
                        'time': prev_day_close_time
                    }
                else:
                    logger.warning(f"⚠️ Invalid close price in daily candle for {stock_symbol}")
                    return None
            else:
                logger.warning(f"⚠️ Could not find daily candle for previous trading day ({target_date_str}) for {stock_symbol}")
                return None
                
        except Exception as e:
            logger.error(f"❌ Error fetching previous trading day VWAP for {stock_symbol}: {str(e)}")
            return None
    
    def get_stock_vwap_for_previous_hour(self, stock_symbol: str, reference_time: datetime = None) -> Optional[Dict]:
        """
        Get stock VWAP for the previous 1-hour candle
        
        Args:
            stock_symbol: Stock symbol (e.g., "RELIANCE")
            reference_time: Reference datetime to calculate previous hour from (default: current time)
                            This should be the alert time or cycle time, not datetime.now()
            
        Returns:
            Dict with 'vwap', 'timestamp', 'time' or None
            {
                'vwap': float,
                'timestamp': datetime,
                'time': datetime (timezone-aware)
            }
        """
        try:
            instrument_key = self.get_instrument_key(stock_symbol)
            if not instrument_key:
                logger.warning(f"⚠️ Could not get instrument key for {stock_symbol}")
                return None
            
            # Fetch last 2 hours of candles to get previous hour
            candles = self.get_historical_candles_by_instrument_key(
                instrument_key, 
                interval="hours/1", 
                days_back=1
            )
            
            if not candles or len(candles) < 2:
                logger.warning(f"⚠️ Not enough candles for {stock_symbol} to calculate previous hour VWAP")
                return None
            
            # Get previous hour candle (second to last)
            prev_candle = candles[-2]
            
            # Calculate VWAP for previous hour using that single candle
            # VWAP = (High + Low + Close) / 3 for single candle
            high = prev_candle.get('high', 0)
            low = prev_candle.get('low', 0)
            close = prev_candle.get('close', 0)
            volume = prev_candle.get('volume', 0)
            
            if volume > 0:
                # For single candle, typical price is (H+L+C)/3
                typical_price = (high + low + close) / 3
                vwap = typical_price  # For single candle, VWAP = typical price
            else:
                # Fallback: use close price
                vwap = close
            
            # Parse timestamp (handle both string and numeric formats)
            timestamp_ms = prev_candle.get('timestamp', 0)
            if isinstance(timestamp_ms, str):
                try:
                    timestamp_ms = float(timestamp_ms)
                except (ValueError, TypeError):
                    timestamp_ms = 0
            if timestamp_ms > 1e12:
                timestamp_ms = timestamp_ms / 1000
            
            ist = pytz.timezone('Asia/Kolkata')
            # Use reference_time if provided, otherwise use current time
            if reference_time:
                # Ensure reference_time is timezone-aware
                if reference_time.tzinfo is None:
                    ref_time = ist.localize(reference_time)
                elif reference_time.tzinfo != ist:
                    ref_time = reference_time.astimezone(ist)
                else:
                    ref_time = reference_time
            else:
                ref_time = datetime.now(ist)
            
            # Validate timestamp - if invalid (0 or before 2020), calculate previous hour from reference time
            if timestamp_ms <= 0 or timestamp_ms < 1577836800:  # Before 2020-01-01
                # Calculate previous hour time based on reference time (not current time!)
                # For alerts at :15 minutes, previous hour is at :15 minutes of previous hour
                ref_minute = ref_time.minute
                if ref_minute >= 15:
                    # Round down to :15
                    ref_rounded = ref_time.replace(minute=15, second=0, microsecond=0)
                else:
                    # Round down to :00, then go back to previous hour :15
                    ref_rounded = ref_time.replace(minute=0, second=0, microsecond=0)
                    ref_rounded = ref_rounded - timedelta(hours=1) + timedelta(minutes=15)
                
                candle_time = ref_rounded - timedelta(hours=1)
                logger.warning(f"⚠️ Invalid timestamp in candle data for {stock_symbol}, calculating previous hour from reference time {ref_time.strftime('%H:%M')}: {candle_time.strftime('%Y-%m-%d %H:%M:%S')}")
            else:
                candle_time = datetime.fromtimestamp(timestamp_ms, tz=ist)
                # Validate the parsed time is reasonable (not in the future relative to ref_time, not before 2020)
                if candle_time > ref_time or candle_time.year < 2020:
                    # Fallback: calculate previous hour from reference time
                    ref_minute = ref_time.minute
                    if ref_minute >= 15:
                        ref_rounded = ref_time.replace(minute=15, second=0, microsecond=0)
                    else:
                        ref_rounded = ref_time.replace(minute=0, second=0, microsecond=0)
                        ref_rounded = ref_rounded - timedelta(hours=1) + timedelta(minutes=15)
                    
                    candle_time = ref_rounded - timedelta(hours=1)
                    logger.warning(f"⚠️ Parsed timestamp is invalid for {stock_symbol}, calculating previous hour from reference time {ref_time.strftime('%H:%M')}: {candle_time.strftime('%Y-%m-%d %H:%M:%S')}")
            
            logger.info(f"✅ Previous hour VWAP for {stock_symbol}: ₹{vwap:.2f} at {candle_time.strftime('%H:%M:%S')}")
            
            return {
                'vwap': round(vwap, 2),
                'timestamp': timestamp_ms if timestamp_ms > 0 else None,
                'time': candle_time
            }
            
        except Exception as e:
            logger.error(f"❌ Error getting previous hour VWAP for {stock_symbol}: {str(e)}")
            return None
    
    def get_stock_vwap_from_candle_at_time(self, stock_symbol: str, target_time: datetime, interval: str = "hours/1") -> Optional[Dict]:
        """
        Get stock VWAP from a specific candle at a target time
        
        Args:
            stock_symbol: Stock symbol (e.g., "RELIANCE")
            target_time: Target datetime (timezone-aware)
            interval: Candle interval ("hours/1" for 1-hour, "minutes/15" for 15-minute)
            
        Returns:
            Dict with 'vwap', 'time' or None
            {
                'vwap': float,
                'time': datetime (timezone-aware)
            }
        """
        try:
            instrument_key = self.get_instrument_key(stock_symbol)
            if not instrument_key:
                logger.warning(f"⚠️ Could not get instrument key for {stock_symbol}")
                return None
            
            # Fetch candles
            candles = self.get_historical_candles_by_instrument_key(
                instrument_key,
                interval=interval,
                days_back=1
            )
            
            if not candles or len(candles) == 0:
                logger.warning(f"⚠️ No candles found for {stock_symbol}")
                return None
            
            # Find candle that matches target time (within 5 minutes tolerance)
            target_timestamp = target_time.timestamp()
            best_match = None
            min_diff = float('inf')
            
            # Debug: Log available candle times when looking for specific times
            if interval == "hours/1" and target_time.minute == 15:
                logger.debug(f"🔍 Looking for {interval} candle at {target_time.strftime('%H:%M')} for {stock_symbol}")
                logger.debug(f"   Available candles: {len(candles)}")
                for i, candle in enumerate(candles[:5]):  # Show first 5 candles
                    timestamp_ms = candle.get('timestamp', 0)
                    candle_time = None
                    
                    # Handle ISO format strings in debug logging too
                    if isinstance(timestamp_ms, str):
                        try:
                            from dateutil import parser
                            candle_time = parser.parse(timestamp_ms)
                            if candle_time.tzinfo is None:
                                candle_time = target_time.tzinfo.localize(candle_time)
                        except:
                            try:
                                timestamp_ms = float(timestamp_ms)
                                if timestamp_ms > 1e12:
                                    timestamp_ms = timestamp_ms / 1000
                                candle_time = datetime.fromtimestamp(timestamp_ms, tz=target_time.tzinfo)
                            except (ValueError, TypeError):
                                continue
                    else:
                        if timestamp_ms > 1e12:
                            timestamp_ms = timestamp_ms / 1000
                        candle_time = datetime.fromtimestamp(timestamp_ms, tz=target_time.tzinfo)
                    
                    if candle_time:
                        time_diff = abs((candle_time - target_time).total_seconds())
                        logger.debug(f"   Candle {i+1}: {candle_time.strftime('%Y-%m-%d %H:%M:%S')} (diff: {time_diff:.0f}s)")
            
            for candle in candles:
                timestamp_ms = candle.get('timestamp', 0)
                candle_time = None
                
                # Handle different timestamp formats
                if isinstance(timestamp_ms, str):
                    # Try parsing ISO format string (e.g., '2025-11-26T15:15:00+05:30')
                    try:
                        from dateutil import parser
                        candle_time = parser.parse(timestamp_ms)
                        if candle_time.tzinfo is None:
                            candle_time = target_time.tzinfo.localize(candle_time)
                    except:
                        # Try parsing as numeric string
                        try:
                            timestamp_ms = float(timestamp_ms)
                            if timestamp_ms > 1e12:
                                timestamp_ms = timestamp_ms / 1000
                            candle_time = datetime.fromtimestamp(timestamp_ms, tz=target_time.tzinfo)
                        except (ValueError, TypeError):
                            continue
                else:
                    # Numeric timestamp
                    if timestamp_ms > 1e12:
                        timestamp_ms = timestamp_ms / 1000
                    candle_time = datetime.fromtimestamp(timestamp_ms, tz=target_time.tzinfo)
                
                if candle_time is None:
                    continue
                
                # For hourly candles at :15 times, match by hour:minute
                # Allow yesterday's candle if today's isn't available yet
                time_match = (candle_time.hour == target_time.hour and 
                             candle_time.minute == target_time.minute)
                date_match = candle_time.date() == target_time.date()
                
                if time_match:
                    time_diff = abs((candle_time - target_time).total_seconds())
                    
                    # Prefer same date, but allow yesterday's candle if today's isn't available
                    if date_match:
                        # Same date - use 5 minute tolerance
                        if time_diff <= 300 and time_diff < min_diff:
                            min_diff = time_diff
                            best_match = candle
                    else:
                        # Different date - allow if within 24 hours (for yesterday's candle)
                        if time_diff <= 86400 and time_diff < min_diff:  # 24 hours
                            min_diff = time_diff
                            best_match = candle
            
            if not best_match:
                logger.warning(f"⚠️ No matching candle found for {stock_symbol} at {target_time.strftime('%H:%M')} (interval: {interval})")
                # Log the closest candle for debugging
                if candles:
                    closest_candle = None
                    closest_diff = float('inf')
                    for candle in candles:
                        timestamp_ms = candle.get('timestamp', 0)
                        candle_time = None
                        
                        # Handle different timestamp formats (same logic as above)
                        if isinstance(timestamp_ms, str):
                            try:
                                from dateutil import parser
                                candle_time = parser.parse(timestamp_ms)
                                if candle_time.tzinfo is None:
                                    candle_time = target_time.tzinfo.localize(candle_time)
                            except:
                                try:
                                    timestamp_ms = float(timestamp_ms)
                                    if timestamp_ms > 1e12:
                                        timestamp_ms = timestamp_ms / 1000
                                    candle_time = datetime.fromtimestamp(timestamp_ms, tz=target_time.tzinfo)
                                except (ValueError, TypeError):
                                    continue
                        else:
                            if timestamp_ms > 1e12:
                                timestamp_ms = timestamp_ms / 1000
                            candle_time = datetime.fromtimestamp(timestamp_ms, tz=target_time.tzinfo)
                        
                        if candle_time is None:
                            continue
                        
                        time_diff = abs((candle_time - target_time).total_seconds())
                        if time_diff < closest_diff:
                            closest_diff = time_diff
                            closest_candle = candle_time
                    if closest_candle:
                        logger.warning(f"   Closest candle found at: {closest_candle.strftime('%Y-%m-%d %H:%M:%S')} (diff: {closest_diff:.0f}s)")
                return None
            
            # Calculate VWAP from candle
            high = best_match.get('high', 0)
            low = best_match.get('low', 0)
            close = best_match.get('close', 0)
            volume = best_match.get('volume', 0)
            
            if volume > 0:
                typical_price = (high + low + close) / 3
                vwap = typical_price
            else:
                vwap = close
            
            # Get candle time
            timestamp_ms = best_match.get('timestamp', 0)
            candle_time = None
            
            # Handle different timestamp formats
            if isinstance(timestamp_ms, str):
                # Try parsing ISO format string (e.g., '2025-11-26T15:15:00+05:30')
                try:
                    from dateutil import parser
                    candle_time = parser.parse(timestamp_ms)
                    if candle_time.tzinfo is None:
                        candle_time = target_time.tzinfo.localize(candle_time)
                except:
                    # Try parsing as numeric string
                    try:
                        timestamp_ms = float(timestamp_ms)
                        if timestamp_ms > 1e12:
                            timestamp_ms = timestamp_ms / 1000
                        candle_time = datetime.fromtimestamp(timestamp_ms, tz=target_time.tzinfo)
                    except (ValueError, TypeError):
                        # Fallback to using target_time if parsing fails
                        candle_time = target_time
            else:
                # Numeric timestamp
                if timestamp_ms > 1e12:
                    timestamp_ms = timestamp_ms / 1000
                candle_time = datetime.fromtimestamp(timestamp_ms, tz=target_time.tzinfo)
            
            logger.info(f"✅ VWAP for {stock_symbol} at {target_time.strftime('%H:%M')}: ₹{vwap:.2f} (from {interval} candle)")
            
            return {
                'vwap': round(vwap, 2),
                'time': candle_time
            }
            
        except Exception as e:
            logger.error(f"❌ Error getting VWAP from candle for {stock_symbol}: {str(e)}")
            return None
    
    def get_option_candles_current_and_previous(self, instrument_key: str) -> Optional[Dict]:
        """
        Get current and previous 1-hour candles for an option contract
        
        Args:
            instrument_key: Option instrument key (e.g., "NSE_FO|RELIANCE25NOV1450CE")
            
        Returns:
            Dict with 'current_candle' and 'previous_candle' or None
            {
                'current_candle': {
                    'open': float,
                    'high': float,
                    'low': float,
                    'close': float,
                    'volume': float,
                    'timestamp': int,
                    'time': datetime
                },
                'previous_candle': {
                    'open': float,
                    'high': float,
                    'low': float,
                    'close': float,
                    'volume': float,
                    'timestamp': int,
                    'time': datetime
                }
            }
        """
        try:
            # Fetch last 2 hours of candles
            candles = self.get_historical_candles_by_instrument_key(
                instrument_key,
                interval="hours/1",
                days_back=1
            )
            
            if not candles or len(candles) < 2:
                logger.warning(f"⚠️ Not enough candles for {instrument_key} (need at least 2)")
                return None
            
            # Get last two candles
            current_candle_raw = candles[-1]
            previous_candle_raw = candles[-2]
            
            ist = pytz.timezone('Asia/Kolkata')
            
            # Parse current candle (handle both string and numeric formats)
            current_timestamp_ms = current_candle_raw.get('timestamp', 0)
            if isinstance(current_timestamp_ms, str):
                try:
                    current_timestamp_ms = float(current_timestamp_ms)
                except (ValueError, TypeError):
                    current_timestamp_ms = 0
            if current_timestamp_ms > 1e12:
                current_timestamp_ms = current_timestamp_ms / 1000
            current_time = datetime.fromtimestamp(current_timestamp_ms, tz=ist)
            
            # Parse previous candle (handle both string and numeric formats)
            previous_timestamp_ms = previous_candle_raw.get('timestamp', 0)
            if isinstance(previous_timestamp_ms, str):
                try:
                    previous_timestamp_ms = float(previous_timestamp_ms)
                except (ValueError, TypeError):
                    previous_timestamp_ms = 0
            if previous_timestamp_ms > 1e12:
                previous_timestamp_ms = previous_timestamp_ms / 1000
            previous_time = datetime.fromtimestamp(previous_timestamp_ms, tz=ist)
            
            current_candle = {
                'open': current_candle_raw.get('open', 0),
                'high': current_candle_raw.get('high', 0),
                'low': current_candle_raw.get('low', 0),
                'close': current_candle_raw.get('close', 0),
                'volume': current_candle_raw.get('volume', 0),
                'timestamp': current_timestamp_ms,
                'time': current_time
            }
            
            previous_candle = {
                'open': previous_candle_raw.get('open', 0),
                'high': previous_candle_raw.get('high', 0),
                'low': previous_candle_raw.get('low', 0),
                'close': previous_candle_raw.get('close', 0),
                'volume': previous_candle_raw.get('volume', 0),
                'timestamp': previous_timestamp_ms,
                'time': previous_time
            }
            
            logger.info(f"✅ Fetched candles for {instrument_key}")
            logger.info(f"   Current: O={current_candle['open']:.2f}, H={current_candle['high']:.2f}, L={current_candle['low']:.2f}, C={current_candle['close']:.2f} at {current_time.strftime('%H:%M:%S')}")
            logger.info(f"   Previous: O={previous_candle['open']:.2f}, H={previous_candle['high']:.2f}, L={previous_candle['low']:.2f}, C={previous_candle['close']:.2f} at {previous_time.strftime('%H:%M:%S')}")
            
            return {
                'current_candle': current_candle,
                'previous_candle': previous_candle
            }
            
        except Exception as e:
            logger.error(f"❌ Error getting option candles for {instrument_key}: {str(e)}")
            import traceback
            traceback.print_exc()
            return None
    
    def get_option_daily_candles_current_and_previous(self, instrument_key: str) -> Optional[Dict]:
        """
        Get aggregated daily candles for current day (up to current hour) and previous day (complete day)
        
        Args:
            instrument_key: Option instrument key (e.g., "NSE_FO|RELIANCE25NOV1450CE")
            
        Returns:
            Dict with 'current_day_candle' and 'previous_day_candle' or None
            {
                'current_day_candle': {
                    'open': float,
                    'high': float,
                    'low': float,
                    'close': float,
                    'time': datetime
                },
                'previous_day_candle': {
                    'open': float,
                    'high': float,
                    'low': float,
                    'close': float,
                    'time': datetime
                }
            }
        """
        try:
            ist = pytz.timezone('Asia/Kolkata')
            now = datetime.now(ist)
            current_hour = now.hour
            current_minute = now.minute
            
            # Fetch hourly candles for last 2 days (for current and previous day aggregation)
            # Use days_back=3 to ensure we get today's candles even if market just opened
            candles = self.get_historical_candles_by_instrument_key(
                instrument_key,
                interval="hours/1",
                days_back=3  # Increased to ensure we capture today's candles
            )
            
            if not candles or len(candles) < 1:
                logger.warning(f"⚠️ Not enough candles for {instrument_key} to calculate daily candles")
                return None
            
            # Group candles by date
            current_day_candles_hourly = []
            previous_day_candles = []
            
            for candle in candles:
                timestamp_ms = candle.get('timestamp', 0)
                candle_time = None
                
                # Handle different timestamp formats
                if isinstance(timestamp_ms, str):
                    # Check if it's an ISO datetime string
                    if 'T' in timestamp_ms or '+' in timestamp_ms or '-' in timestamp_ms[10:]:
                        try:
                            from dateutil import parser
                            candle_time = parser.parse(timestamp_ms)
                            if candle_time.tzinfo is None:
                                candle_time = ist.localize(candle_time)
                            elif candle_time.tzinfo != ist:
                                candle_time = candle_time.astimezone(ist)
                        except Exception as parse_error:
                            logger.warning(f"Could not parse ISO timestamp {timestamp_ms}: {parse_error}")
                            continue
                    else:
                        # Try to convert string to float
                        try:
                            timestamp_ms = float(timestamp_ms)
                            if timestamp_ms > 1e12:
                                timestamp_ms = timestamp_ms / 1000
                            candle_time = datetime.fromtimestamp(timestamp_ms, tz=ist)
                        except (ValueError, TypeError):
                            logger.warning(f"Could not convert timestamp {timestamp_ms} to float")
                            continue
                else:
                    # Numeric timestamp
                    if timestamp_ms > 1e12:
                        timestamp_ms = timestamp_ms / 1000
                    candle_time = datetime.fromtimestamp(timestamp_ms, tz=ist)
                
                if not candle_time:
                    continue
                    
                candle_date = candle_time.date()
                candle_hour = candle_time.hour
                
                today = now.date()
                yesterday = today - timedelta(days=1)
                
                # Current day hourly candles up to current hour (for open/close)
                if candle_date == today and candle_hour <= current_hour:
                    current_day_candles_hourly.append(candle)
                # Previous day candles - complete day (all hours)
                elif candle_date == yesterday:
                    previous_day_candles.append(candle)
                
                # Debug logging for first few candles to understand date matching
                if len(current_day_candles_hourly) == 0 and len(previous_day_candles) < 3:
                    logger.debug(f"Sample candle: date={candle_date}, hour={candle_hour}, today={today}, yesterday={yesterday}, matches_today={candle_date == today}, matches_yesterday={candle_date == yesterday}")
                # Also check if candle is from today but hour is greater (shouldn't happen, but handle edge case)
                elif candle_date == today and candle_hour > current_hour:
                    # Skip future candles
                    pass
                # Check if candle is from an earlier date (might be from weekend/holiday)
                elif candle_date < yesterday:
                    # Skip older candles
                    pass
            
            # For current day: Use real-time market quotes if hourly candles not available
            # Previous day: Use aggregated hourly candles (complete day)
            current_day_candle = None
            
            if current_day_candles_hourly:
                # Use hourly candles if available
                current_day_candles_hourly.sort(key=lambda x: x.get('timestamp', 0))
                current_open = current_day_candles_hourly[0].get('open', 0)
                current_close = current_day_candles_hourly[-1].get('close', 0)
                current_high = max(c.get('high', 0) for c in current_day_candles_hourly)
                current_low = min(c.get('low', 0) for c in current_day_candles_hourly)
                
                current_day_candle = {
                    'open': current_open,
                    'high': current_high,
                    'low': current_low,
                    'close': current_close,
                    'time': now.replace(minute=0, second=0, microsecond=0)
                }
            else:
                # Fallback: Use real-time market quotes for current day High/Low
                logger.info(f"📊 No hourly candles for current day, using real-time market quotes for {instrument_key}")
                try:
                    market_quote = self.get_market_quote_by_key(instrument_key)
                    if market_quote:
                        # Market quote contains OHLC for the current day
                        ohlc = market_quote.get('ohlc', {})
                        current_open = ohlc.get('open', 0) or market_quote.get('open_price', 0) or 0
                        current_high = ohlc.get('high', 0) or market_quote.get('high_price', 0) or 0
                        current_low = ohlc.get('low', 0) or market_quote.get('low_price', 0) or 0
                        current_close = market_quote.get('last_price', 0) or ohlc.get('close', 0) or market_quote.get('close_price', 0) or 0
                        
                        if current_high > 0 and current_low > 0:
                            current_day_candle = {
                                'open': current_open,
                                'high': current_high,
                                'low': current_low,
                                'close': current_close,
                                'time': now
                            }
                            logger.info(f"✅ Using market quote OHLC for current day: O={current_open:.2f}, H={current_high:.2f}, L={current_low:.2f}, C={current_close:.2f}")
                        else:
                            logger.warning(f"⚠️ Market quote OHLC incomplete for {instrument_key}: H={current_high}, L={current_low}")
                    else:
                        logger.warning(f"⚠️ Could not fetch market quote for {instrument_key}")
                except Exception as quote_error:
                    logger.warning(f"⚠️ Error fetching market quote for {instrument_key}: {str(quote_error)}")
            
            # Aggregate previous day candles
            previous_day_candle = None
            if previous_day_candles:
                # Sort by timestamp
                previous_day_candles.sort(key=lambda x: x.get('timestamp', 0))
                previous_open = previous_day_candles[0].get('open', 0)
                previous_close = previous_day_candles[-1].get('close', 0)
                previous_high = max(c.get('high', 0) for c in previous_day_candles)
                previous_low = min(c.get('low', 0) for c in previous_day_candles)
                
                # Use same hour as current time for previous day
                previous_time = (now - timedelta(days=1)).replace(minute=0, second=0, microsecond=0)
                if previous_high <= 0 or previous_low <= 0 or previous_high < previous_low:
                    logger.warning(
                        f"⚠️ Invalid previous day candle for {instrument_key}: "
                        f"H={previous_high}, L={previous_low}. Treating as missing."
                    )
                    previous_day_candle = None
                else:
                    previous_day_candle = {
                        'open': previous_open,
                        'high': previous_high,
                        'low': previous_low,
                        'close': previous_close,
                        'time': previous_time
                    }
            
            # Handle cases where candles are unavailable (newly listed options, market hours, etc.)
            # Return partial data if at least one candle is available, or use market quotes as fallback
            if not current_day_candle and not previous_day_candle:
                # No candles at all - try to use market quotes as fallback
                logger.warning(f"⚠️ No candles available for {instrument_key} (Current: {len(current_day_candles_hourly)} hourly candles, Previous: {len(previous_day_candles)} candles) - attempting market quote fallback")
                try:
                    market_quote = self.get_market_quote_by_key(instrument_key)
                    if market_quote:
                        ohlc = market_quote.get('ohlc', {})
                        current_open = ohlc.get('open', 0) or market_quote.get('open_price', 0) or 0
                        current_high = ohlc.get('high', 0) or market_quote.get('high_price', 0) or 0
                        current_low = ohlc.get('low', 0) or market_quote.get('low_price', 0) or 0
                        current_close = market_quote.get('last_price', 0) or ohlc.get('close', 0) or market_quote.get('close_price', 0) or 0
                        
                        if current_high > 0 and current_low > 0:
                            # Use market quote for current day, previous day will be None
                            current_day_candle = {
                                'open': current_open,
                                'high': current_high,
                                'low': current_low,
                                'close': current_close,
                                'time': now
                            }
                            logger.info(f"✅ Using market quote OHLC for current day (no candles): O={current_open:.2f}, H={current_high:.2f}, L={current_low:.2f}, C={current_close:.2f}")
                            # Return partial data - previous day will be None but that's OK
                            return {
                                'current_day_candle': current_day_candle,
                                'previous_day_candle': None  # No previous day data available
                            }
                        else:
                            logger.warning(f"⚠️ Market quote OHLC incomplete for {instrument_key}: H={current_high}, L={current_low}")
                    else:
                        logger.warning(f"⚠️ Could not fetch market quote for {instrument_key}")
                except Exception as quote_error:
                    logger.warning(f"⚠️ Error fetching market quote fallback for {instrument_key}: {str(quote_error)}")
                
                # If all fallbacks fail, return None but log that this is expected for newly listed options
                logger.warning(f"⚠️ Could not aggregate daily candles for {instrument_key} - candles unavailable and market quote fallback failed. This may be normal for newly listed options or during market hours.")
                return None
            elif not current_day_candle:
                # Current day missing but previous day available - use market quote for current day
                logger.info(f"📊 No current day candles for {instrument_key}, using market quote fallback")
                try:
                    market_quote = self.get_market_quote_by_key(instrument_key)
                    if market_quote:
                        ohlc = market_quote.get('ohlc', {})
                        current_open = ohlc.get('open', 0) or market_quote.get('open_price', 0) or 0
                        current_high = ohlc.get('high', 0) or market_quote.get('high_price', 0) or 0
                        current_low = ohlc.get('low', 0) or market_quote.get('low_price', 0) or 0
                        current_close = market_quote.get('last_price', 0) or ohlc.get('close', 0) or market_quote.get('close_price', 0) or 0
                        
                        if current_high > 0 and current_low > 0:
                            current_day_candle = {
                                'open': current_open,
                                'high': current_high,
                                'low': current_low,
                                'close': current_close,
                                'time': now
                            }
                            logger.info(f"✅ Using market quote OHLC for current day: O={current_open:.2f}, H={current_high:.2f}, L={current_low:.2f}, C={current_close:.2f}")
                        else:
                            logger.warning(f"⚠️ Market quote OHLC incomplete for {instrument_key}: H={current_high}, L={current_low}")
                            return None
                    else:
                        logger.warning(f"⚠️ Could not fetch market quote for {instrument_key}")
                        return None
                except Exception as quote_error:
                    logger.warning(f"⚠️ Error fetching market quote for {instrument_key}: {str(quote_error)}")
                    return None
            elif not previous_day_candle:
                # Previous day missing but current day available - this is OK, return partial data
                logger.info(f"📊 No previous day candles for {instrument_key}, but current day available - returning partial data")
                return {
                    'current_day_candle': current_day_candle,
                    'previous_day_candle': None  # Previous day unavailable
                }
            
            logger.info(f"✅ Fetched daily candles for {instrument_key}")
            logger.info(f"   Current Day (up to {current_hour}:00): O={current_day_candle['open']:.2f}, H={current_day_candle['high']:.2f}, L={current_day_candle['low']:.2f}, C={current_day_candle['close']:.2f}")
            logger.info(f"   Previous Day (complete day): O={previous_day_candle['open']:.2f}, H={previous_day_candle['high']:.2f}, L={previous_day_candle['low']:.2f}, C={previous_day_candle['close']:.2f}")
            
            return {
                'current_day_candle': current_day_candle,
                'previous_day_candle': previous_day_candle
            }
            
        except Exception as e:
            logger.error(f"❌ Error getting daily candles for {instrument_key}: {str(e)}")
            import traceback
            traceback.print_exc()
            return None
    
    def check_api_health(self) -> Dict[str, any]:
        """
        Check if Upstox API is accessible and token is valid
        Useful for monitoring API status during market hours
        
        Returns:
            {
                'api_accessible': bool,
                'token_valid': bool,
                'response_time_ms': int,
                'message': str,
                'timestamp': str
            }
        """
        try:
            # Check if market is open before making API call
            ist = pytz.timezone('Asia/Kolkata')
            now = datetime.now(ist)
            current_hour = now.hour
            current_minute = now.minute
            
            # Market hours: 9:15 AM to 3:30 PM IST
            market_open = (current_hour > 9 or (current_hour == 9 and current_minute >= 15)) and \
                         (current_hour < 15 or (current_hour == 15 and current_minute <= 30))
            
            if not market_open:
                logger.debug(f"⏰ Market closed (current time: {now.strftime('%H:%M:%S IST')}), skipping API health check")
                return {
                    'api_accessible': True,
                    'token_valid': True,
                    'response_time_ms': 0,
                    'message': 'Market closed - health check skipped',
                    'timestamp': now.strftime('%Y-%m-%d %H:%M:%S')
                }
            
            start_time = time.time()
            
            # Try a simple API call (NIFTY quote)
            url = f"https://api.upstox.com/v2/market-quote/quotes?instrument_key={self.NIFTY50_KEY}"
            
            response = requests.get(
                url,
                headers=self.get_headers(),
                timeout=10  # Increased timeout
            )
            
            response_time = int((time.time() - start_time) * 1000)  # milliseconds
            timestamp = now.strftime('%Y-%m-%d %H:%M:%S')
            
            if response.status_code == 200:
                # Check if response is JSON
                try:
                    data = response.json()
                    if data.get('status') == 'success':
                        logger.info(f"✅ API health check passed ({response_time}ms)")
                        return {
                            'api_accessible': True,
                            'token_valid': True,
                            'response_time_ms': response_time,
                            'message': 'API healthy',
                            'timestamp': timestamp
                        }
                except ValueError:
                    # Response is not JSON (likely HTML error page)
                    logger.error(f"❌ API health check: Response is not JSON (likely HTML error page)")
                    return {
                        'api_accessible': False,
                        'token_valid': True,
                        'response_time_ms': response_time,
                        'message': 'API returned non-JSON response',
                        'timestamp': timestamp
                    }
            
            elif response.status_code == 409:
                # Conflict - API unavailable (likely after market hours)
                logger.warning(f"⚠️ API health check: HTTP 409 Conflict (API unavailable)")
                return {
                    'api_accessible': False,
                    'token_valid': True,  # Token might be valid, but API is unavailable
                    'response_time_ms': response_time,
                    'message': 'API unavailable (409 Conflict) - likely after market hours',
                    'timestamp': timestamp
                }
            
            elif response.status_code == 401:
                logger.warning(f"⚠️ API health check: Token expired")
                return {
                    'api_accessible': True,
                    'token_valid': False,
                    'response_time_ms': response_time,
                    'message': 'Token expired - refresh needed',
                    'timestamp': timestamp
                }

            elif response.status_code == 429:
                logger.warning("⚠️ API health check: HTTP 429 rate limited")
                return {
                    'api_accessible': False,
                    'token_valid': True,
                    'response_time_ms': response_time,
                    'message': 'Rate limited (429) - too many Upstox requests from this account',
                    'timestamp': timestamp
                }
            
            else:
                logger.warning(f"⚠️ API health check: HTTP {response.status_code}")
                return {
                    'api_accessible': True,
                    'token_valid': False,
                    'response_time_ms': response_time,
                    'message': f'API error: {response.status_code}',
                    'timestamp': timestamp
                }
        
        except requests.exceptions.Timeout:
            logger.error(f"❌ API health check: Timeout")
            return {
                'api_accessible': False,
                'token_valid': False,
                'response_time_ms': 5000,
                'message': 'Request timeout',
                'timestamp': datetime.now(pytz.timezone('Asia/Kolkata')).strftime('%Y-%m-%d %H:%M:%S')
            }
        
        except requests.exceptions.ConnectionError:
            logger.error(f"❌ API health check: Connection failed")
            return {
                'api_accessible': False,
                'token_valid': False,
                'response_time_ms': 0,
                'message': 'Connection failed',
                'timestamp': datetime.now(pytz.timezone('Asia/Kolkata')).strftime('%Y-%m-%d %H:%M:%S')
            }
        
        except Exception as e:
            logger.error(f"❌ API health check error: {str(e)}")
            return {
                'api_accessible': False,
                'token_valid': False,
                'response_time_ms': 0,
                'message': f'Error: {str(e)}',
                'timestamp': datetime.now(pytz.timezone('Asia/Kolkata')).strftime('%Y-%m-%d %H:%M:%S')
            }


# Default process-wide client: keys from environment via settings; token from token_manager if set.
try:
    from backend.config import settings as _settings

    upstox_service = UpstoxService(
        api_key=_settings.UPSTOX_API_KEY,
        api_secret=_settings.UPSTOX_API_SECRET,
        access_token=None,
    )
except Exception as _e:
    logger.warning("upstox_service default init using empty keys (config import failed): %s", _e)
    upstox_service = UpstoxService(api_key="", api_secret="", access_token=None)

