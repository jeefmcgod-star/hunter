"""Collect live trades from Hunter's configured Solana Tracker wallet roster."""

import asyncio
import json
import logging
import math
import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit

import websockets
from dotenv import load_dotenv

from app.db import DB_PATH, connect, run_write_transaction
from app.token_creation import is_solana_public_key
from app.providers.solana_tracker import configured_solana_tracker_api_keys


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_ROSTER_PATH = ROOT / "config" / "kol_wallets.json"
STREAM_URL = "wss://datastream.solanatracker.io/{}"
KOL_TRADE_ROOM = "v2:transaction:kol"
LOGGER = logging.getLogger(__name__)


class DatastreamSubscriptionError(Exception):
    """A Datastream room could not be confirmed as joined."""


def build_datastream_url(*, websocket_url=None, datastream_api_key=None, api_key=None):
    """Prefer the provider's full dashboard URL; retain legacy key settings."""
    load_dotenv(ROOT / ".env", override=False)
    configured_url = (
        websocket_url
        or os.getenv("SOLANA_TRACKER_WS_URL", "").strip()
        or os.getenv("SOLANA_TRACKER_DATASTREAM_URL", "").strip()
    )
    if configured_url:
        parsed = urlsplit(configured_url)
        if parsed.scheme != "wss" or not parsed.netloc or parsed.fragment:
            raise ValueError("Solana Tracker WebSocket URL must be a valid wss:// URL.")
        return configured_url

    key = (
        datastream_api_key
        or os.getenv("SOLANA_TRACKER_DATASTREAM_API_KEY", "").strip()
        or api_key
        or (configured_solana_tracker_api_keys() or (None,))[0]
    )
    if not isinstance(key, str) or not key.strip():
        raise ValueError(
            "Set SOLANA_TRACKER_WS_URL from the Datastream dashboard, or configure "
            "SOLANA_TRACKER_DATASTREAM_API_KEY."
        )
    return STREAM_URL.format(quote(key.strip(), safe=""))


def describe_datastream_error(error):
    """Summarize disconnects without exposing a credential-bearing URL."""
    if isinstance(error, DatastreamSubscriptionError):
        return str(error)[:240]
    if isinstance(error, websockets.exceptions.ConnectionClosed):
        reason = getattr(error, "reason", None)
        suffix = f", reason={reason!r}" if reason else ""
        return f"server closed WebSocket (code={error.code}{suffix})"
    response = getattr(error, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return f"WebSocket handshake rejected with HTTP {status}"
    if isinstance(error, OSError) and getattr(error, "errno", None) is not None:
        return f"{type(error).__name__} (errno={error.errno})"
    return type(error).__name__


async def reply_to_datastream_ping(websocket, message):
    """Reply to Solana Tracker's JSON heartbeat (distinct from WS ping frames)."""
    if isinstance(message, dict) and message.get("type") == "ping":
        await websocket.send(json.dumps({"type": "pong"}))
        return True
    return False


async def wait_for_datastream_join(websocket, room, *, timeout=15):
    """Wait for the provider to confirm the requested room subscription."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    pending_messages = []
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise DatastreamSubscriptionError(
                f"Datastream did not confirm joining {room} within {timeout}s."
            )
        try:
            raw = await asyncio.wait_for(websocket.recv(), timeout=remaining)
        except asyncio.TimeoutError as error:
            raise DatastreamSubscriptionError(
                f"Datastream did not confirm joining {room} within {timeout}s."
            ) from error
        try:
            message = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            continue
        if not isinstance(message, dict):
            continue
        if await reply_to_datastream_ping(websocket, message):
            continue
        if message.get("type") == "joined" and message.get("room") == room:
            return pending_messages
        if message.get("type") == "error":
            detail = message.get("message")
            if not isinstance(detail, str) or not detail.strip():
                detail = "provider returned an unspecified error"
            raise DatastreamSubscriptionError(
                f"Datastream rejected the {room} subscription: {detail[:180]}"
            )
        if message.get("type") == "message":
            pending_messages.append(message)


def load_wallet_roster(path=DEFAULT_ROSTER_PATH):
    """Load unique addresses from Hunter or Solana Tracker roster JSON."""
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"Could not load KOL wallet roster: {error}") from error
    if not isinstance(payload, list) or not payload:
        raise ValueError("KOL wallet roster must be a non-empty JSON list.")
    roster = {}
    for item in payload:
        if not isinstance(item, dict):
            raise ValueError("Every KOL roster entry must be an object.")
        address = item.get("address")
        if address is None:
            address = item.get("trackedWalletAddress")
        name = item.get("name")
        if not is_solana_public_key(address):
            raise ValueError(f"Invalid Solana wallet address in KOL roster: {address!r}")
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"KOL wallet {address} has no display name.")
        if address in roster:
            raise ValueError(f"Duplicate wallet in KOL roster: {address}")
        roster[address] = name.strip()
    return roster


def normalize_wallet_trade(message, *, expected_wallet=None):
    """Parse one Datastream trade; only infer side from mint direction."""
    if not isinstance(message, dict):
        return None
    data = message.get("data", message)
    if not isinstance(data, dict):
        return None
    wallet = data.get("wallet")
    if not is_solana_public_key(wallet) or (expected_wallet and wallet != expected_wallet):
        return None
    side = data.get("type")
    if side not in {"buy", "sell"}:
        return None
    token_value = data.get("token")
    if isinstance(token_value, str):
        mint = token_value
        token = {}
    else:
        mint = None
        token = token_value if isinstance(token_value, dict) else {}
    metadata = data.get("meta")
    metadata = metadata if isinstance(metadata, dict) else {}
    from_leg = data.get("from") or token.get("from") or metadata.get("from")
    to_leg = data.get("to") or token.get("to") or metadata.get("to")
    token_leg = {}
    if mint is None:
        if not isinstance(from_leg, dict) or not isinstance(to_leg, dict):
            return None
        from_mint = from_leg.get("address") or from_leg.get("mint")
        to_mint = to_leg.get("address") or to_leg.get("mint")
        if side == "buy":
            mint, token_leg = to_mint, to_leg
        else:
            mint, token_leg = from_mint, from_leg
        nested_token = token_leg.get("token")
        if isinstance(nested_token, dict):
            mint = nested_token.get("address") or mint
    mint = mint or data.get("mint")
    signature = data.get("tx")
    timestamp = data.get("time")
    if not is_solana_public_key(mint) or not isinstance(signature, str) or not signature:
        return None
    try:
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
            return None
        observed_at = datetime.fromtimestamp(
            timestamp / 1000.0 if timestamp > 10_000_000_000 else timestamp,
            timezone.utc,
        ).isoformat()
    except (OverflowError, OSError, ValueError):
        return None
    amount = token_leg.get("amount", data.get("amount"))
    amount = _finite_number(amount)
    volume = data.get("volumeUsd", data.get("volume"))
    volume_usd = volume.get("usd") if isinstance(volume, dict) else volume
    volume_usd = _finite_number(volume_usd)
    return {
        "mint": mint,
        "wallet": wallet,
        "side": side,
        "signature": signature,
        "provider_timestamp": observed_at,
        "token_amount": amount,
        "volume_usd": volume_usd,
        "raw_json": json.dumps(message, ensure_ascii=False, separators=(",", ":")),
    }


def normalize_kol_datastream_message(message, *, tracked_wallets):
    """Extract configured wallets from the provider's shared KOL trade room."""
    if not isinstance(message, dict):
        return []
    if message.get("type") != "message" or message.get("room") not in {
        KOL_TRADE_ROOM, "transaction:kol",
    }:
        return []
    payload = message.get("data")
    if isinstance(payload, dict):
        trades = payload.get("trades")
    else:
        trades = payload if isinstance(payload, list) else []
    if not isinstance(trades, list):
        return []
    normalized = []
    for item in trades:
        trade = normalize_wallet_trade(item)
        if trade is not None and trade["wallet"] in tracked_wallets:
            normalized.append(trade)
    return normalized


def _finite_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return value if math.isfinite(value) else None
    except (OverflowError, TypeError, ValueError):
        return None


class KolWalletTrackerWorker:
    """Subscribe to configured wallets using Solana Tracker Datastream."""

    def __init__(self, *, db_path=DB_PATH, stop_event=None, roster_path=DEFAULT_ROSTER_PATH,
                 api_key=None, datastream_api_key=None, websocket_url=None,
                 reconnect_max_seconds=60):
        if isinstance(reconnect_max_seconds, bool) or not isinstance(reconnect_max_seconds, int) or reconnect_max_seconds < 1:
            raise ValueError("reconnect_max_seconds must be a positive integer.")
        self.db_path = db_path
        self.stop_event = stop_event or threading.Event()
        self.roster_path = roster_path
        self.websocket_url = build_datastream_url(
            websocket_url=websocket_url,
            datastream_api_key=datastream_api_key,
            api_key=api_key,
        )
        self.reconnect_max_seconds = reconnect_max_seconds
        self._thread = None
        self._loop = None

    def _roster(self):
        roster = load_wallet_roster(self.roster_path)
        connection = connect(self.db_path)
        try:
            def sync():
                connection.execute("DELETE FROM tracked_kol_wallets")
                connection.executemany(
                    "INSERT INTO tracked_kol_wallets(address,name) VALUES (?,?)",
                    roster.items(),
                )
            run_write_transaction(connection, "sync_kol_wallet_roster", sync,
                                  component="kol_wallet_tracker")
        finally:
            connection.close()
        return roster

    def _set_state(self, status, *, connected_since=None, error=None):
        connection = connect(self.db_path)
        now = datetime.now(timezone.utc).isoformat()
        try:
            run_write_transaction(
                connection, "update_kol_wallet_stream_state",
                lambda: connection.execute(
                    """INSERT INTO kol_wallet_stream_state
                    (id,status,connected_since,updated_at,last_error) VALUES (1,?,?,?,?)
                    ON CONFLICT(id) DO UPDATE SET status=excluded.status,
                    connected_since=excluded.connected_since,
                    updated_at=excluded.updated_at,last_error=excluded.last_error""",
                    (status, connected_since, now, error),
                ), component="kol_wallet_tracker",
            )
        finally:
            connection.close()
        log = LOGGER.warning if status in {"reconnecting", "failed"} else LOGGER.info
        log(
            "Solana Tracker KOL wallet stream status=%s connected_since=%s "
            "error=%s",
            status,
            connected_since,
            error,
        )
        print(
            f"Solana Tracker KOL wallet stream status={status}"
            + (f" error={error[:240]}" if error else ""),
            flush=True,
        )

    def _persist_trade(self, trade):
        connection = connect(self.db_path)
        received_at = datetime.now(timezone.utc).isoformat()
        try:
            run_write_transaction(
                connection, "persist_kol_wallet_trade",
                lambda: connection.execute(
                    """INSERT OR IGNORE INTO kol_wallet_trade_observations
                    (mint,wallet,side,signature,provider_timestamp,received_at,
                     token_amount,volume_usd,raw_json) VALUES (?,?,?,?,?,?,?,?,?)""",
                    (trade["mint"], trade["wallet"], trade["side"], trade["signature"],
                     trade["provider_timestamp"], received_at, trade["token_amount"],
                     trade["volume_usd"], trade["raw_json"]),
                ), component="kol_wallet_tracker",
            )
        finally:
            connection.close()

    async def _process_stream_message(self, message, roster):
        for trade in normalize_kol_datastream_message(
            message, tracked_wallets=roster
        ):
            for attempt in range(3):
                try:
                    await asyncio.to_thread(self._persist_trade, trade)
                    break
                except sqlite3.Error:
                    if attempt == 2:
                        LOGGER.exception(
                            "Could not persist KOL trade for mint=%s signature=%s",
                            trade["mint"], trade["signature"],
                        )
                    else:
                        await asyncio.sleep(0.25 * (2 ** attempt))

    async def _consume(self):
        roster = self._roster()
        delay = 1
        while not self.stop_event.is_set():
            connected_since = datetime.now(timezone.utc).isoformat()
            connection_started = asyncio.get_running_loop().time()
            try:
                async with websockets.connect(
                    self.websocket_url, ping_interval=20, ping_timeout=20,
                    close_timeout=5, max_size=2 * 1024 * 1024,
                ) as websocket:
                    await websocket.send(json.dumps({
                        "type": "join", "room": KOL_TRADE_ROOM
                    }))
                    pending_messages = await wait_for_datastream_join(
                        websocket, KOL_TRADE_ROOM
                    )
                    self._set_state("connected", connected_since=connected_since)
                    for message in pending_messages:
                        await self._process_stream_message(message, roster)
                    while not self.stop_event.is_set():
                        try:
                            raw = await asyncio.wait_for(websocket.recv(), timeout=1)
                        except asyncio.TimeoutError:
                            continue
                        try:
                            message = json.loads(raw)
                        except (TypeError, json.JSONDecodeError):
                            continue
                        if await reply_to_datastream_ping(websocket, message):
                            continue
                        await self._process_stream_message(message, roster)
            except (
                OSError, websockets.exceptions.WebSocketException,
                asyncio.TimeoutError, DatastreamSubscriptionError,
            ) as error:
                connected_for = asyncio.get_running_loop().time() - connection_started
                if connected_for >= 30:
                    delay = 1
                error_summary = describe_datastream_error(error)
                LOGGER.warning(
                    "Solana Tracker KOL Datastream disconnected "
                    "connected_for_seconds=%.1f retry_in_seconds=%s error=%s",
                    connected_for,
                    delay,
                    error_summary,
                )
                self._set_state(
                    "reconnecting",
                    error=f"{error_summary}; retry_in={delay}s",
                )
                if self.stop_event.wait(delay):
                    break
                delay = min(delay * 2, self.reconnect_max_seconds)
        self._set_state("stopped")

    def _run(self):
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._consume())
        except Exception as error:
            LOGGER.exception("KOL wallet tracker stopped unexpectedly")
            try:
                self._set_state("failed", error=str(error)[:500])
            except Exception:
                LOGGER.exception("Could not persist KOL stream failure state")
        finally:
            self._loop.close()

    def start(self):
        if self._thread is not None:
            raise RuntimeError("KOL wallet tracker is already started.")
        self._thread = threading.Thread(target=self._run, name="kol-wallet-tracker", daemon=True)
        self._thread.start()

    def close(self):
        if self._thread is not None:
            self.stop_event.set()
            self._thread.join(timeout=30)
            return not self._thread.is_alive()
        return True
