from fastapi import FastAPI, Depends, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy.orm import sessionmaker
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import os
import logging
import threading

import backend.env_bootstrap  # noqa: F401 — load `<project_root>/.env` before other backend imports

from backend.database import engine, SessionLocal, create_tables
import backend.models as models
import backend.routers.auth as auth
import backend.routers.dashboard as dashboard
import backend.routers.fear_greed as fear_greed
import backend.routers.strategy as strategy
import backend.routers.broker as broker
import backend.routers.products as products
import backend.routers.algo as algo
import backend.routers.scan as scan
import backend.routers.cargpt as cargpt
import backend.routers.arbitrage as arbitrage
import backend.routers.market_data as market_data_router
# Phase 1: Smart Futures + Vajra routers unmounted (packages retained for shared helpers).
import backend.routers.nks_intraday as nks_intraday
import backend.routers.btst_backtest as btst_backtest
import backend.routers.divtest as divtest
import backend.routers.fno_bullish as fno_bullish
import backend.routers.daily_futures as daily_futures
import backend.routers.futures_reports as futures_reports
import backend.routers.iron_condor as iron_condor
import backend.routers.volume_mismatch_futures as volume_mismatch_futures
import backend.routers.volume_mismatch_backtest as volume_mismatch_backtest
import backend.routers.open_low_15m_backtest as open_low_15m_backtest
import backend.routers.ha_vwap as ha_vwap
import backend.routers.trap_ce_live_webhook as trap_ce_live_webhook
import backend.routers.premium_futures_tv_webhook as premium_futures_tv_webhook
import backend.routers.commodities_div_webhook as commodities_div_webhook
import backend.routers.dhan_webhook as dhan_webhook
import backend.routers.momentx_webhook as momentx_webhook
import backend.routers.commodities_div as commodities_div
import backend.routers.tarang as tarang
import backend.routers.stock_option as stock_option
import backend.routers.crypto_options_report as crypto_options_report
import backend.routers.multi_leg_options as multi_leg_options
import backend.routers.momentx as momentx
import backend.routers.mtf_swing as mtf_swing
import backend.routers.open_low_high as open_low_high
import backend.routers.camarilla_edge as camarilla_edge
import backend.routers.kairos as kairos
import backend.routers.lunchedge as lunchedge
import backend.routers.nk_vm_bull_backtest as nk_vm_bull_backtest
import backend.routers.security_chart as security_chart
import backend.routers.relative_strength as relative_strength
import backend.routers.daily_checklist as daily_checklist
import backend.routers.future_screener as future_screener
import backend.routers.garuda_screener as garuda_screener
import backend.routers.garuda_export as garuda_export
import backend.routers.rs_confidence_divergence as rs_confidence_divergence
import backend.routers.rs_journey as rs_journey
import backend.routers.kavach_ignition_diagnostics as kavach_ignition_diagnostics
import backend.routers.ready_shadow_review as ready_shadow_review
import backend.routers.top10_vs_ready_now as top10_vs_ready_now
import backend.routers.trade_log as trade_log_journal
import backend.routers.kavach_bt_checkpoint as kavach_bt_checkpoint
import backend.routers.ticker as ticker
import backend.routers.analysis as analysis_page_router
import backend.routers.left_menu_visibility as left_menu_visibility
import backend.routers.footer_messages as footer_messages
import backend.routers.active_futures as active_futures
# OLD SCHEDULERS - DISABLED - Migrated to smart_future_algo
# from backend.services.master_stock_scheduler import start_scheduler, stop_scheduler
# from backend.services.instruments_downloader import start_instruments_scheduler, stop_instruments_scheduler
# from backend.services.health_monitor import start_health_monitor, stop_health_monitor
# from backend.services.vwap_updater import start_vwap_updater, stop_vwap_updater
# from backend.services.index_price_scheduler import start_index_price_scheduler, stop_index_price_scheduler

# NEW UNIFIED SCHEDULER - Smart Future Algo
from backend.services.smart_future_algo import start_smart_future_algo, stop_smart_future_algo
from backend.services.arbitrage_daily_setup_scheduler import (
    start_arbitrage_daily_setup_scheduler,
    stop_arbitrage_daily_setup_scheduler,
)
from backend.services.chartink_df_webhook_inbox_scheduler import (
    start_chartink_df_webhook_inbox_scheduler,
    stop_chartink_df_webhook_inbox_scheduler,
)
from backend.services.iron_condor_snapshot_scheduler import (
    start_iron_condor_snapshot_scheduler,
    stop_iron_condor_snapshot_scheduler,
)
from backend.services.atr_daily_precompute_scheduler import (
    start_atr_daily_precompute_scheduler,
    stop_atr_daily_precompute_scheduler,
)
from backend.services.arbitrage_volatility_grade_scheduler import (
    start_arbitrage_volatility_grade_scheduler,
    stop_arbitrage_volatility_grade_scheduler,
)
from backend.services.analysis_page.scheduler import (
    start_analysis_snapshot_scheduler,
    stop_analysis_snapshot_scheduler,
)
from backend.services.stock_option_scheduler import (
    start_stock_option_scheduler,
    stop_stock_option_scheduler,
)
from backend.services.commodities_div.scheduler import (
    start_commodities_div_ltp_scheduler,
    stop_commodities_div_ltp_scheduler,
)
from backend.dhan.scheduler import (
    start_dhan_token_scheduler,
    stop_dhan_token_scheduler,
)
from backend.services.tarang.scheduler import (
    start_tarang_scheduler,
    stop_tarang_scheduler,
)
from backend.services.crypto_options_report.scheduler import (
    start_crypto_options_scheduler,
    stop_crypto_options_scheduler,
)
from backend.services.momentx.scheduler import (
    start_momentx_scheduler,
    stop_momentx_scheduler,
)
from backend.services.open_low_high.scheduler import (
    start_open_low_high_scheduler,
    stop_open_low_high_scheduler,
)
from backend.services.camarilla_edge.scheduler import (
    start_camarilla_edge_scheduler,
    stop_camarilla_edge_scheduler,
)
from backend.services.kairos.scheduler import (
    start_kairos_scheduler,
    stop_kairos_scheduler,
)
from backend.services.active_futures.scheduler import (
    start_active_futures_scheduler,
    stop_active_futures_scheduler,
)
from backend.services.multi_leg_safe_calendar_scheduler import (
    start_safe_calendar_scheduler,
    stop_safe_calendar_scheduler,
)
# Configure logging with file handler - MUST be done before any loggers are created
log_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'logs')
os.makedirs(log_dir, exist_ok=True)

log_file = os.path.join(log_dir, 'trademanthan.log')

# Remove any existing handlers
root_logger = logging.getLogger()
for handler in root_logger.handlers[:]:
    root_logger.removeHandler(handler)

# Configure root logger
# CRITICAL: Write logs ONLY to the log file (trademanthan.log), not stdout/stderr
# This ensures all logs go to a single file regardless of how backend is started

# CRITICAL: Create a custom handler class that flushes after each emit
class FlushingFileHandler(logging.FileHandler):
    """FileHandler that flushes after each log entry to ensure immediate writes"""
    def emit(self, record):
        super().emit(record)
        self.flush()
        # Also force OS-level flush to ensure data is written to disk
        if hasattr(self.stream, 'fileno'):
            try:
                import os
                os.fsync(self.stream.fileno())
            except (OSError, AttributeError):
                pass  # Ignore if fsync fails

# Use FlushingFileHandler to ensure immediate log writes
file_handler = FlushingFileHandler(log_file, mode='a', encoding='utf-8')
file_handler.setLevel(logging.INFO)
file_handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(name)s - %(message)s', datefmt='%Y-%m-%d %H:%M:%S'))

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(name)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[file_handler],
    force=True  # Override existing configuration
)

# Note: All child loggers will inherit from root logger and use the same handler

try:
    from backend.services.kairos.ops_log import configure_ops_log_file

    configure_ops_log_file(log_dir)
except Exception as _kairos_log_exc:  # never block startup on an ops log file
    logging.getLogger(__name__).warning("kairos ops log file not configured: %s", _kairos_log_exc)

logger = logging.getLogger(__name__)
logger.info("🚀 TradeManthan backend starting...")

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Lifespan context manager for startup and shutdown events
    This ensures schedulers start once and stay running
    """
    import asyncio
    import sys
    import traceback
    
    # Track if startup completed successfully
    startup_completed = False
    
    try:
        # STARTUP
        logger.info("=" * 60)
        logger.info("🚀 TRADE MANTHAN API STARTUP")
        logger.info("=" * 60)
        
        # OLD SCHEDULERS - DISABLED - All migrated to smart_future_algo
        # These are commented out to prevent them from starting
        # logger.info("⚠️ Old schedulers are disabled - using smart_future_algo instead")

        # Start unified Smart Future Algo Scheduler (consolidates all schedulers except Master Stock)
        try:
            logger.info("Starting Smart Future Algo Scheduler Controller...")
            try:
                start_smart_future_algo()
                logger.info("✅ Smart Future Algo Scheduler: STARTED")
                logger.info("   - Consolidates: Instruments, Health Monitor, VWAP Updater, Index Price, Entry slip monitor")
                logger.info("   - Master Stock download from Dhan removed")
                logger.info("   - All logs go to: logs/smart_future_algo.log")
            except ImportError as import_err:
                logger.error(f"❌ Smart Future Algo Scheduler: IMPORT ERROR - {import_err}", exc_info=True)
                logger.warning("⚠️ Continuing without scheduler - some scheduled jobs may not run")
            except Exception as scheduler_err:
                logger.error(f"❌ Smart Future Algo Scheduler: FAILED - {scheduler_err}", exc_info=True)
                logger.warning("⚠️ Continuing without scheduler - some scheduled jobs may not run")
        except Exception as e:
            logger.error(f"❌ Smart Future Algo Scheduler: CRITICAL ERROR - {e}", exc_info=True)
            logger.warning("⚠️ Backend will continue running but scheduled jobs may not work")

        # Start Arbitrage Daily Setup (09:10 primary, 09:20 backstop, weekdays / non-holiday)
        try:
            logger.info("Starting Arbitrage Daily Setup Scheduler...")
            start_arbitrage_daily_setup_scheduler()
            logger.info("✅ Arbitrage Daily Setup Scheduler: STARTED (09:10/09:20 Asia/Kolkata, Mon–Fri, non-holiday)")
        except Exception as e:
            logger.error(f"❌ Arbitrage Daily Setup Scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without arbitrage scheduler")

        try:
            logger.info("Starting ChartInk Daily Futures webhook inbox cleanup scheduler...")
            start_chartink_df_webhook_inbox_scheduler()
            logger.info(
                "✅ ChartInk DF inbox cleanup: STARTED (08:45 Asia/Kolkata daily; purge per CHARTINK_DF_INBOX_REFRESH_DAYS, default 5)"
            )
        except Exception as e:
            logger.error(f"❌ ChartInk DF inbox cleanup scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without ChartInk DF inbox cleanup scheduler")

        try:
            logger.info("Starting Iron Condor daily snapshot scheduler (pre-market VIX + ATR cache)...")
            start_iron_condor_snapshot_scheduler()
            logger.info("✅ Iron Condor snapshot scheduler: STARTED (08:33 IST weekdays)")
        except Exception as e:
            logger.error(f"❌ Iron Condor snapshot scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Iron Condor snapshot scheduler")

        try:
            logger.info("Starting ATR(14)% nightly precompute scheduler...")
            start_atr_daily_precompute_scheduler()
            logger.info("✅ ATR daily precompute scheduler: STARTED (19:00 IST weekdays)")
        except Exception as e:
            logger.error(f"❌ ATR daily precompute scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without ATR daily precompute scheduler")

        try:
            logger.info("Starting arbitrage volatility grade scheduler (Friday 17:00 IST)...")
            start_arbitrage_volatility_grade_scheduler()
            logger.info("✅ Arbitrage volatility grade scheduler: STARTED (Friday 17:00 IST)")
        except Exception as e:
            logger.error(f"❌ Arbitrage volatility grade scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without arbitrage volatility grade scheduler")

        try:
            logger.info("Starting Analysis snapshot scheduler (17:00 IST weekdays)...")
            start_analysis_snapshot_scheduler()
            logger.info("✅ Analysis snapshot scheduler: STARTED (17:00 IST weekdays)")
        except Exception as e:
            logger.error(f"❌ Analysis snapshot scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Analysis snapshot scheduler")

        try:
            logger.info(
                "Starting Stock Options 2h EMA scheduler "
                "(11:15/13:15/15:15 + post-market 15:45 IST)..."
            )
            start_stock_option_scheduler()
            logger.info(
                "✅ Stock Options EMA scheduler: STARTED "
                "(11:15, 13:15, 15:15, post-market 15:45 IST)"
            )
        except Exception as e:
            logger.error(f"❌ Stock Options EMA scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Stock Options EMA scheduler")

        try:
            logger.info("Starting Commodities Div In-Trade LTP scheduler (WS + REST)...")
            start_commodities_div_ltp_scheduler()
            logger.info("✅ Commodities Div LTP scheduler: STARTED")
        except Exception as e:
            logger.error(f"❌ Commodities Div LTP scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Commodities Div LTP scheduler")

        try:
            logger.info("Starting Dhan token refresh scheduler (08:30 IST weekdays)...")
            start_dhan_token_scheduler()
            logger.info("✅ Dhan token scheduler: STARTED (08:30 IST weekdays)")
        except Exception as e:
            logger.error(f"❌ Dhan token scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Dhan token scheduler")

        try:
            logger.info("Starting Kosmic Tarang IV snapshot scheduler...")
            start_tarang_scheduler()
            logger.info("✅ Kosmic Tarang scheduler: STARTED (IV snapshots IST)")
        except Exception as e:
            logger.error(f"❌ Kosmic Tarang scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Kosmic Tarang scheduler")

        try:
            logger.info("Starting Crypto Options Report scheduler (IST straddles)...")
            start_crypto_options_scheduler()
            logger.info(
                "✅ Crypto Options Report scheduler: STARTED "
                "(18:15, 19:15, 23:15, 02:15, 07:15, 10:15, 17:45 IST)"
            )
        except Exception as e:
            logger.error(f"❌ Crypto Options Report scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Crypto Options Report scheduler")

        try:
            logger.info("Starting MomentX scheduler (15m scan + 5m EMA)...")
            start_momentx_scheduler()
            logger.info("✅ MomentX scheduler: STARTED (15m/5m IST market hours)")
        except Exception as e:
            logger.error(f"❌ MomentX scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without MomentX scheduler")

        try:
            logger.info("Starting Open Low High screener scheduler (WS 09:05, Phase A 09:20, Phase B 09:25)...")
            start_open_low_high_scheduler()
            logger.info("✅ Open Low High scheduler: STARTED (PDC/WS/Phase A+B timeline)")
        except Exception as e:
            logger.error(f"❌ Open Low High scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Open Low High scheduler")

        try:
            logger.info("Starting Camarilla Edge scheduler (5m scan, disabled by default)...")
            start_camarilla_edge_scheduler()
            logger.info("✅ Camarilla Edge scheduler: STARTED (signal-only; enable via Master Setup / config)")
        except Exception as e:
            logger.error(f"❌ Camarilla Edge scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Camarilla Edge scheduler")

        try:
            logger.info("Starting Active Futures scheduler (5m quotes 09:15–15:30 IST)...")
            start_active_futures_scheduler()
            logger.info("✅ Active Futures scheduler: STARTED")
        except Exception as e:
            logger.error(f"❌ Active Futures scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Active Futures scheduler")

        try:
            logger.info("Starting Safe Calendar scheduler (10:10 paper entry, 15:15 / P&L exits)...")
            start_safe_calendar_scheduler()
            logger.info("✅ Safe Calendar scheduler: STARTED")
        except Exception as e:
            logger.error(f"❌ Safe Calendar scheduler: FAILED - {e}", exc_info=True)
            logger.warning("⚠️ Continuing without Safe Calendar scheduler")

        try:
            logger.info("Starting TWCTO Kairos scheduler (09:14 priority WS arm, 1m momentum ticks)...")
            start_kairos_scheduler()
            logger.info("✅ TWCTO Kairos scheduler: STARTED")
            try:
                from backend.services.kairos.scheduler import get_scheduler_health

                _kh = get_scheduler_health()
                if not _kh.get("scheduler_running"):
                    logger.error(
                        "❌ CRITICAL: Kairos scheduler reported not running after start: %s",
                        _kh,
                    )
            except Exception:
                pass
        except Exception as e:
            logger.error(f"❌ CRITICAL: TWCTO Kairos scheduler FAILED - {e}", exc_info=True)
            logger.error(
                "❌ KAIROS Stage 2 live evaluation is NOT operational until scheduler starts successfully"
            )
            # Do not pretend Kairos is healthy; status/ops endpoints expose start_error.
            try:
                from backend.services.kairos import scheduler as _kairos_sched

                _kairos_sched._scheduler_meta["start_error"] = str(e)
                _kairos_sched._scheduler_meta["scheduler_running"] = False
            except Exception:
                pass

        try:
            from backend.services.kairos.exclusive_window import release_shared_market_data

            released = release_shared_market_data()
            logger.info("✅ KAIROS broker WS/API left shared: %s", released.get("ok"))
        except Exception as e:
            logger.error("❌ KAIROS shared market-data release failed: %s", e, exc_info=True)

        # Iron Condor: run DDL + instrument-key warm once per worker before traffic (avoids ~minute first picker load)
        try:
            from backend.services import iron_condor_service as _ic_warm

            logger.info("Warming Iron Condor (DDL + instruments/ISIN preload + universe equity keys, once per worker)...")
            await asyncio.to_thread(_ic_warm.warm_iron_condor_startup)
            logger.info("✅ Iron Condor startup warm finished")
        except Exception as e:
            logger.warning("⚠️ Iron Condor startup warm skipped: %s", e)

        try:
            from backend.services.rs_universe_score_snapshot import ensure_rs_universe_score_snapshot

            logger.info("Ensuring rs_universe_score_snapshot DDL (once per worker)...")
            await asyncio.to_thread(ensure_rs_universe_score_snapshot)
            logger.info("✅ rs_universe_score_snapshot ready")
        except Exception as e:
            logger.warning("⚠️ rs_universe_score_snapshot ensure skipped: %s", e)

        try:
            from backend.services.analysis_page.job import ensure_analysis_snapshot_table

            logger.info("Ensuring analysis_symbol_snapshot DDL (once per worker)...")
            await asyncio.to_thread(ensure_analysis_snapshot_table)
            logger.info("✅ analysis_symbol_snapshot ready")
        except Exception as e:
            logger.warning("⚠️ analysis_symbol_snapshot ensure skipped: %s", e)

        logger.info("=" * 60)
        logger.info("✅ STARTUP COMPLETE - All Services Active")
        logger.info("=" * 60)
        logger.info("✅ All services initialized and running")
        
        # Mark startup as completed
        startup_completed = True
        
        logger.info("✅ Lifespan startup completed successfully, entering yield phase...")
        
        try:
            yield  # Application runs here
            logger.info("✅ Lifespan yield completed normally")
        except GeneratorExit:
            logger.info("🛑 Lifespan generator exit - application shutting down")
            raise
        except Exception as e:
            # If there's an error during startup (like port binding), log it but don't run shutdown
            logger.error(f"❌ Error during application runtime: {e}")
            logger.error(f"❌ Traceback: {traceback.format_exc()}")
            if "address already in use" in str(e).lower() or "errno 98" in str(e).lower():
                logger.warning("Port 8000 is already in use. Another instance may be running. Skipping shutdown.")
                return
            raise
    except Exception as e:
        logger.error(f"❌ CRITICAL ERROR in lifespan startup: {e}")
        logger.error(f"❌ Traceback: {traceback.format_exc()}")
        startup_completed = False
        raise
    
    # SHUTDOWN - Only run if startup completed successfully
    if not startup_completed:
        logger.warning("Startup did not complete successfully. Skipping shutdown to avoid stopping other instance's schedulers.")
        return
        
    logger.info("🛑 Shutting down Trade Manthan API...")
    logger.info("🛑 Shutting down all services...")
    
    # Stop Smart Future Algo Scheduler (replaces all old schedulers)
    try:
        stop_smart_future_algo()
        logger.info("✅ Smart Future Algo Scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Smart Future Algo Scheduler: {e}", exc_info=True)

    try:
        stop_arbitrage_daily_setup_scheduler()
        logger.info("✅ Arbitrage Daily Setup Scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Arbitrage Daily Setup Scheduler: {e}", exc_info=True)

    try:
        stop_chartink_df_webhook_inbox_scheduler()
        logger.info("✅ ChartInk DF inbox cleanup scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping ChartInk DF inbox cleanup scheduler: {e}", exc_info=True)

    try:
        stop_iron_condor_snapshot_scheduler()
        logger.info("✅ Iron Condor snapshot scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Iron Condor snapshot scheduler: {e}", exc_info=True)

    try:
        stop_atr_daily_precompute_scheduler()
        logger.info("✅ ATR daily precompute scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping ATR daily precompute scheduler: {e}", exc_info=True)

    try:
        stop_arbitrage_volatility_grade_scheduler()
        logger.info("✅ Arbitrage volatility grade scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping arbitrage volatility grade scheduler: {e}", exc_info=True)

    try:
        stop_analysis_snapshot_scheduler()
        logger.info("✅ Analysis snapshot scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Analysis snapshot scheduler: {e}", exc_info=True)

    try:
        stop_stock_option_scheduler()
        logger.info("✅ Stock Options EMA scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Stock Options EMA scheduler: {e}", exc_info=True)

    try:
        stop_commodities_div_ltp_scheduler()
        logger.info("✅ Commodities Div LTP scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Commodities Div LTP scheduler: {e}", exc_info=True)

    try:
        stop_dhan_token_scheduler()
        logger.info("✅ Dhan token scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Dhan token scheduler: {e}", exc_info=True)

    try:
        stop_tarang_scheduler()
        logger.info("✅ Kosmic Tarang scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Kosmic Tarang scheduler: {e}", exc_info=True)

    try:
        stop_crypto_options_scheduler()
        logger.info("✅ Crypto Options Report scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Crypto Options Report scheduler: {e}", exc_info=True)

    try:
        stop_momentx_scheduler()
        logger.info("✅ MomentX scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping MomentX scheduler: {e}", exc_info=True)

    try:
        stop_open_low_high_scheduler()
        logger.info("✅ Open Low High scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Open Low High scheduler: {e}", exc_info=True)

    try:
        stop_camarilla_edge_scheduler()
        logger.info("✅ Camarilla Edge scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Camarilla Edge scheduler: {e}", exc_info=True)

    try:
        stop_kairos_scheduler()
        logger.info("✅ TWCTO Kairos scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping TWCTO Kairos scheduler: {e}", exc_info=True)

    try:
        stop_active_futures_scheduler()
        logger.info("✅ Active Futures scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Active Futures scheduler: {e}", exc_info=True)

    try:
        stop_safe_calendar_scheduler()
        logger.info("✅ Safe Calendar scheduler stopped")
    except Exception as e:
        logger.error(f"⚠️ Error stopping Safe Calendar scheduler: {e}", exc_info=True)

    logger.info("✅ Shutdown complete")

app = FastAPI(
    title="Trade Manthan API",
    description="Professional Algo Trading Platform API",
    version="1.0.0",
    lifespan=lifespan
)

# Note: log_file_obj is managed by the FileHandler and remains open during app lifetime

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://www.tradewithcto.com",
        "https://tradewithcto.com",
        "https://trademanthan.in",
        "https://www.trademanthan.in",
        "https://tradentical.com",
        "https://www.tradentical.com",
        "http://localhost:3000",
        "http://localhost:8000",
        "https://65.2.29.219",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include routers (auth mounted twice so both /auth/... and /api/auth/... work behind any nginx proxy)
app.include_router(auth.router)
app.include_router(auth.router, prefix="/api")
app.include_router(dashboard.router)
app.include_router(fear_greed.router)
app.include_router(fear_greed.router, prefix="/api")
app.include_router(strategy.router)
app.include_router(broker.router)
app.include_router(products.router)
app.include_router(algo.router)
app.include_router(scan.router)
app.include_router(cargpt.router)
app.include_router(arbitrage.router)
app.include_router(market_data_router.router, prefix="/api")
app.include_router(market_data_router.router)
app.include_router(nks_intraday.router, prefix="/api/nks-intraday")
app.include_router(nks_intraday.router, prefix="/nks-intraday")
app.include_router(btst_backtest.router, prefix="/api/btst-backtest")
app.include_router(btst_backtest.router, prefix="/btst-backtest")
app.include_router(divtest.router, prefix="/api/divtest")
app.include_router(divtest.router, prefix="/divtest")
app.include_router(fno_bullish.router, prefix="/api/fno-bullish")
app.include_router(fno_bullish.router, prefix="/fno-bullish")
app.include_router(daily_futures.router, prefix="/api")
app.include_router(daily_futures.router, prefix="")
app.include_router(daily_futures.bearish_router, prefix="/api")
app.include_router(daily_futures.bearish_router, prefix="")
app.include_router(futures_reports.router, prefix="/api")
app.include_router(iron_condor.router, prefix="/api")
app.include_router(iron_condor.router, prefix="")
app.include_router(volume_mismatch_futures.router, prefix="/api")
app.include_router(volume_mismatch_futures.router, prefix="")
app.include_router(volume_mismatch_backtest.router, prefix="/api")
app.include_router(volume_mismatch_backtest.router, prefix="")
app.include_router(open_low_15m_backtest.router, prefix="/api")
app.include_router(open_low_15m_backtest.router, prefix="")
app.include_router(ha_vwap.router)
app.include_router(trap_ce_live_webhook.router)
app.include_router(premium_futures_tv_webhook.router)
app.include_router(commodities_div_webhook.router)
app.include_router(dhan_webhook.router)
app.include_router(momentx_webhook.router)
app.include_router(commodities_div.router, prefix="/api/commodities-div")
app.include_router(commodities_div.router, prefix="/commodities-div")
app.include_router(tarang.router, prefix="/api/tarang")
app.include_router(tarang.router, prefix="/tarang")
app.include_router(stock_option.router)
app.include_router(stock_option.router, prefix="/api")
app.include_router(crypto_options_report.router)
app.include_router(crypto_options_report.router, prefix="/api")
app.include_router(multi_leg_options.router)
app.include_router(multi_leg_options.router, prefix="/api")
app.include_router(momentx.router, prefix="/api")
app.include_router(momentx.router, prefix="")
app.include_router(mtf_swing.router, prefix="/api")
app.include_router(mtf_swing.router, prefix="")
app.include_router(open_low_high.router, prefix="/api")
app.include_router(open_low_high.router, prefix="")
app.include_router(camarilla_edge.router, prefix="/api")
app.include_router(camarilla_edge.router, prefix="")
app.include_router(kairos.router, prefix="/api")
app.include_router(kairos.router, prefix="")
app.include_router(lunchedge.router, prefix="/api")
app.include_router(lunchedge.router, prefix="")
app.include_router(active_futures.router, prefix="/api")
app.include_router(active_futures.router, prefix="")
app.include_router(nk_vm_bull_backtest.router, prefix="/api")
app.include_router(nk_vm_bull_backtest.router, prefix="")
app.include_router(security_chart.router, prefix="/api")
app.include_router(security_chart.router, prefix="")
# Relative Strength Scanner — router already carries /api/dashboard prefix;
# also mount bare so it works whether or not nginx strips /api.
app.include_router(relative_strength.router)
app.include_router(relative_strength.router, prefix="/scan")
app.include_router(daily_checklist.router)
app.include_router(daily_checklist.router, prefix="/scan")
app.include_router(future_screener.router)
app.include_router(future_screener.router, prefix="/scan")
app.include_router(garuda_screener.router)
app.include_router(garuda_screener.router, prefix="/scan")
app.include_router(garuda_export.router)
app.include_router(garuda_export.router, prefix="/scan")
app.include_router(rs_confidence_divergence.router)
app.include_router(rs_confidence_divergence.router, prefix="/scan")
app.include_router(rs_journey.router)
app.include_router(rs_journey.router, prefix="/scan")
app.include_router(kavach_ignition_diagnostics.router, prefix="/api/kavach-ignition-diagnostics")
app.include_router(kavach_ignition_diagnostics.router, prefix="/kavach-ignition-diagnostics")
app.include_router(ready_shadow_review.router)
app.include_router(top10_vs_ready_now.router)
app.include_router(trade_log_journal.router)
app.include_router(kavach_bt_checkpoint.router)
app.include_router(ticker.router)
app.include_router(analysis_page_router.router)
app.include_router(left_menu_visibility.router, prefix="/api/left-menu")
app.include_router(left_menu_visibility.router, prefix="/left-menu")
app.include_router(footer_messages.router)

# Create/migrate tables in a daemon thread so import + uvicorn bind is not blocked by long DB locks
# (idle-in-transaction + migrations used to delay port 8000 for minutes → nginx 502).
def _create_tables_background() -> None:
    try:
        create_tables()
        from backend.services.ticker_live import ensure_ticker_tables
        from backend.services.open_low_high.persistence import ensure_tables as ensure_olh_tables
        from backend.services.kairos.persistence import ensure_tables as ensure_kairos_tables

        ensure_ticker_tables()
        try:
            ensure_olh_tables()
        except Exception as olh_exc:
            logger.warning("Open Low High tables ensure skipped: %s", olh_exc)
        try:
            ensure_kairos_tables()
        except Exception as kairos_exc:
            logger.warning("Kairos tables ensure skipped: %s", kairos_exc)
        logger.info("✅ Database tables created successfully (background)")
    except Exception as e:
        logger.warning(f"⚠️ Could not create database tables: {e}")
        logger.warning("Database will be initialized when first accessed")


threading.Thread(target=_create_tables_background, daemon=True, name="create_tables").start()


def get_database_info():
    """Get database connection information"""
    database_url = os.getenv("DATABASE_URL", "postgresql://trademanthan:trademanthan123@localhost/trademanthan")
    if "postgresql" in database_url:
        return "PostgreSQL connected", "production"
    else:
        return "Database connected", "development"

@app.get("/")
async def root():
    db_status, environment = get_database_info()
    return {
        "message": "Trade Manthan API is running!",
        "version": "1.0.0",
        "status": "active",
        "database": db_status,
        "environment": environment,
        "features": [
            "Algo Trading",
            "Portfolio Management", 
            "Real-time Data",
            "Google OAuth",
            "Broker Management",
            "Strategy Management",
            "Advanced Indicators",
            "Performance Analytics"
        ]
    }

def _health_payload() -> dict:
    """Shared JSON for /health and /api/health (nginx often proxies only /api/*)."""
    db_status, environment = get_database_info()
    return {
        "status": "healthy",
        "service": "Trade Manthan API",
        "database": db_status,
        "environment": environment,
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }


@app.get("/health")
async def health_check():
    return _health_payload()


@app.get("/api/health")
async def health_check_api():
    return _health_payload()

@app.get("/api/status")
async def api_status():
    db_status, environment = get_database_info()
    return {
        "api": "Trade Manthan",
        "version": "1.0.0",
        "status": "operational",
        "environment": environment,
        "database": db_status.split()[0],  # Just the database type
        "features": [
            "Algo Trading",
            "Portfolio Management",
            "Real-time Data",
            "Google OAuth",
            "Broker Management",
            "Strategy Management",
            "Advanced Indicators",
            "Performance Analytics"
        ]
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
