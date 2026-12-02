import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from app.kol_wallet_tracker import (
    DEFAULT_ROSTER_PATH,
    DatastreamSubscriptionError,
    KolWalletTrackerWorker,
    KOL_TRADE_ROOM,
    build_datastream_url,
    load_wallet_roster,
    normalize_kol_datastream_message,
    normalize_wallet_trade,
    reply_to_datastream_ping,
    wait_for_datastream_join,
)


class KolWalletTrackerTests(unittest.TestCase):
    WALLET = "5o5P6jK1suNxykvh8Rj8JLYCPTi5HRNrpTvRmHw9iZsC"
    MINT = "So11111111111111111111111111111111111111112"

    def test_imported_roster_contains_all_unique_valid_source_wallets(self):
        roster = load_wallet_roster()
        payload = json.loads(DEFAULT_ROSTER_PATH.read_text(encoding="utf-8"))
        addresses = [entry["trackedWalletAddress"] for entry in payload]
        self.assertEqual(len(roster), len(payload))
        self.assertEqual(set(roster), set(addresses))
        self.assertEqual(len(set(roster)), len(payload))
        self.assertEqual(roster[addresses[0]], payload[0]["name"])

    def test_load_wallet_roster_accepts_solana_tracker_export_field(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "kol_wallets.json"
            path.write_text(
                json.dumps([{
                    "trackedWalletAddress": self.WALLET,
                    "name": "Nosh",
                    "highlightColor": None,
                }]),
                encoding="utf-8",
            )
            self.assertEqual(
                load_wallet_roster(path),
                {self.WALLET: "Nosh"},
            )

    def test_dashboard_websocket_url_is_preferred_and_validated(self):
        isolated_config = {
            "SOLANA_TRACKER_WS_URL": "",
            "SOLANA_TRACKER_DATASTREAM_URL": "",
            "SOLANA_TRACKER_DATASTREAM_API_KEY": "",
        }
        with patch.dict(os.environ, isolated_config), patch(
            "app.kol_wallet_tracker.load_dotenv"
        ):
            self.assertEqual(
                build_datastream_url(
                    websocket_url="wss://stream.example/key?auth=secret"
                ),
                "wss://stream.example/key?auth=secret",
            )
            self.assertEqual(
                build_datastream_url(datastream_api_key="key/with space"),
                "wss://datastream.solanatracker.io/key%2Fwith%20space",
            )
            with self.assertRaisesRegex(ValueError, "valid wss://"):
                build_datastream_url(websocket_url="https://stream.example/key")

        with patch.dict(
            os.environ,
            {**isolated_config, "SOLANA_TRACKER_WS_URL": "wss://env.example/key"},
        ), patch("app.kol_wallet_tracker.load_dotenv"):
            self.assertEqual(
                build_datastream_url(websocket_url="wss://explicit.example/key"),
                "wss://explicit.example/key",
            )

    def test_json_ping_gets_pong_reply(self):
        class FakeSocket:
            def __init__(self):
                self.sent = []

            async def send(self, message):
                self.sent.append(message)

        socket = FakeSocket()
        was_ping = asyncio.run(reply_to_datastream_ping(socket, {"type": "ping"}))
        self.assertTrue(was_ping)
        self.assertEqual(socket.sent, ['{"type": "pong"}'])
        self.assertFalse(asyncio.run(reply_to_datastream_ping(socket, {"type": "message"})))

    def test_waits_for_room_join_ack_and_answers_json_ping(self):
        class FakeSocket:
            def __init__(self):
                self.messages = [
                    '{"type":"ping"}',
                    '{"type":"joined","room":"v2:transaction:kol"}',
                ]
                self.sent = []

            async def recv(self):
                return self.messages.pop(0)

            async def send(self, message):
                self.sent.append(message)

        socket = FakeSocket()
        pending = asyncio.run(
            wait_for_datastream_join(socket, "v2:transaction:kol")
        )
        self.assertEqual(socket.sent, ['{"type": "pong"}'])
        self.assertEqual(pending, [])

    def test_room_join_rejection_is_reported(self):
        class FakeSocket:
            async def recv(self):
                return '{"type":"error","message":"room unavailable"}'

            async def send(self, message):
                self.fail("no ping was received")

        with self.assertRaisesRegex(
            DatastreamSubscriptionError, "room unavailable"
        ):
            asyncio.run(
                wait_for_datastream_join(FakeSocket(), "v2:transaction:kol")
            )

    def test_normalizes_exact_mint_buy_and_sell_without_treating_transfers_as_buys(self):
        buy = {
            "type": "message",
            "data": {
                "wallet": self.WALLET, "type": "buy", "tx": "buy-signature",
                "time": 1792100000000,
                "from": {"address": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"},
                "to": {"address": self.MINT, "amount": 10,
                       "token": {"address": self.MINT}},
                "volume": {"usd": 50},
            },
        }
        sell = {
            **buy,
            "data": {
                **buy["data"], "type": "sell", "tx": "sell-signature",
                "from": {"address": self.MINT, "amount": 5,
                         "token": {"address": self.MINT}},
                "to": {"address": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"},
            },
        }
        self.assertEqual(normalize_wallet_trade(buy, expected_wallet=self.WALLET)["mint"], self.MINT)
        self.assertEqual(normalize_wallet_trade(sell)["side"], "sell")
        self.assertIsNone(normalize_wallet_trade(buy, expected_wallet="11111111111111111111111111111111"))
        self.assertIsNone(normalize_wallet_trade({"data": {**buy["data"], "type": "transfer"}}))

    def test_normalizes_v2_kol_room_batch_and_filters_to_configured_wallets(self):
        message = {
            "type": "message",
            "room": KOL_TRADE_ROOM,
            "data": {
                "trades": [
                    {
                        "tx": "kol-buy-signature",
                        "type": "buy",
                        "wallet": self.WALLET,
                        "time": 1792100000000,
                        "amount": 10,
                        "volumeUsd": 50,
                        "token": self.MINT,
                    },
                    {
                        "tx": "untracked-buy-signature",
                        "type": "buy",
                        "wallet": "11111111111111111111111111111111",
                        "time": 1792100000000,
                        "token": self.MINT,
                    },
                    {
                        "tx": "kol-sell-signature",
                        "type": "sell",
                        "wallet": self.WALLET,
                        "time": 1792100000000,
                        "amount": 5,
                        "volumeUsd": 25,
                        "token": self.MINT,
                    },
                ],
            },
        }
        trades = normalize_kol_datastream_message(
            message, tracked_wallets={self.WALLET}
        )
        self.assertEqual(len(trades), 2)
        self.assertEqual(trades[0]["mint"], self.MINT)
        self.assertEqual(trades[0]["wallet"], self.WALLET)
        self.assertEqual(trades[0]["volume_usd"], 50)
        self.assertEqual(trades[1]["side"], "sell")
        self.assertEqual(trades[1]["mint"], self.MINT)
        self.assertEqual(
            normalize_kol_datastream_message(
                {**message, "room": "wallet:" + self.WALLET},
                tracked_wallets={self.WALLET},
            ),
            [],
        )

    def test_stream_state_clears_connected_since_after_disconnect(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "hunter.db"
            worker = KolWalletTrackerWorker(db_path=db_path, api_key="test-key")
            worker._set_state(
                "connected", connected_since="2026-12-02T13:47:04+00:00"
            )
            worker._set_state("reconnecting", error="server closed WebSocket")
            connection = sqlite3.connect(db_path)
            state = connection.execute(
                "SELECT status,connected_since FROM kol_wallet_stream_state WHERE id=1"
            ).fetchone()
            connection.close()
            self.assertEqual(state, ("reconnecting", None))

    def test_persists_wallet_roster_and_deduplicates_trade_signatures(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "hunter.db"
            worker = KolWalletTrackerWorker(db_path=db_path, api_key="test-key")
            worker._roster()
            connection = sqlite3.connect(db_path)
            connection.execute(
                "INSERT INTO tracked_kol_wallets(address,name) VALUES (?,?)",
                ("stale-wallet", "Stale KOL"),
            )
            connection.commit()
            connection.close()

            roster = worker._roster()
            self.assertGreater(len(roster), 0)
            event = {
                "type": "message",
                "data": {
                    "wallet": self.WALLET, "type": "buy", "tx": "dedupe-signature",
                    "time": 1792100000000,
                    "from": {"address": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"},
                    "to": {"address": self.MINT, "amount": 1,
                           "token": {"address": self.MINT}},
                    "volume": {"usd": 5},
                },
            }
            trade = normalize_wallet_trade(event)
            worker._persist_trade(trade)
            worker._persist_trade(trade)
            connection = sqlite3.connect(db_path)
            self.assertEqual(connection.execute(
                "SELECT COUNT(*) FROM kol_wallet_trade_observations"
            ).fetchone()[0], 1)
            self.assertEqual(connection.execute(
                "SELECT COUNT(*) FROM tracked_kol_wallets"
            ).fetchone()[0], len(roster))
            self.assertEqual(connection.execute(
                "SELECT COUNT(*) FROM tracked_kol_wallets WHERE address='stale-wallet'"
            ).fetchone()[0], 0)
            connection.close()


if __name__ == "__main__":
    unittest.main()
