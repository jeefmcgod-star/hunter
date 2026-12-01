import asyncio
import os
import socket
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import aiohttp
import discord
from aiohttp.client_reqrep import ConnectionKey

from scripts import run_discord_bot


class DiscordDnsRecoveryTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def dns_error():
        key = ConnectionKey(
            "gateway.discord.gg", 443, True, True, None, None, None
        )
        return aiohttp.ClientConnectorDNSError(
            key, OSError(11001, "getaddrinfo failed")
        )

    async def test_doh_fallback_resolves_via_https_after_system_dns_failure(self):
        class FakeSystemResolver:
            async def resolve(self, *_args):
                raise socket.gaierror(11001, "getaddrinfo failed")

            async def close(self):
                return None

        class FakeResponse:
            status = 200

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return None

            async def json(self, **_kwargs):
                return {
                    "Status": 0,
                    "Answer": [{"type": 1, "data": "203.0.113.10"}],
                }

        class FakeSession:
            def __init__(self):
                self.request = None

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return None

            def get(self, url, **kwargs):
                self.request = (url, kwargs)
                return FakeResponse()

        session = FakeSession()
        resolver = run_discord_bot.DiscordFallbackResolver(
            system_resolver=FakeSystemResolver(),
            doh_session_factory=lambda **_kwargs: session,
        )

        with self.assertLogs("hunter.discord", level="WARNING"):
            result = await resolver.resolve("discord.com", 443, socket.AF_INET)

        self.assertEqual(result[0]["host"], "203.0.113.10")
        url, request = session.request
        self.assertTrue(url.startswith("https://1.1.1.1/"))
        self.assertEqual(request["server_hostname"], "cloudflare-dns.com")
        self.assertEqual(request["headers"]["host"], "cloudflare-dns.com")
        await resolver.close()

    async def test_fallback_resolver_recovers_after_system_dns_failure(self):
        system_resolver = Mock()
        system_resolver.resolve = AsyncMock(
            side_effect=socket.gaierror(11001, "getaddrinfo failed")
        )
        system_resolver.close = AsyncMock()
        fallback_result = [{"host": "162.159.136.232", "port": 443}]
        resolver = run_discord_bot.DiscordFallbackResolver(
            system_resolver=system_resolver,
        )
        resolver._resolve_over_doh = AsyncMock(return_value=fallback_result)

        with self.assertLogs("hunter.discord", level="WARNING"):
            result = await resolver.resolve("discord.com", 443, socket.AF_UNSPEC)
        await resolver.close()

        self.assertEqual(result, fallback_result)
        resolver._resolve_over_doh.assert_awaited_once_with(
            "discord.com", 443, socket.AF_UNSPEC
        )

    async def test_bot_installs_fallback_resolver_before_discord_login(self):
        bot = run_discord_bot.HunterBot(
            command_prefix="!", intents=discord.Intents.none()
        )
        with patch.object(discord.Client, "login", new=AsyncMock()):
            await bot.login("test-token")

        connector = bot.http.connector
        self.assertIsInstance(connector, aiohttp.TCPConnector)
        self.assertIsInstance(
            connector._resolver, run_discord_bot.DiscordFallbackResolver
        )
        await connector.close()
        await bot._dns_resolver.close()
        bot._dns_resolver = None

    async def test_callout_dns_failure_is_requeued_as_safe_to_retry(self):
        callout = {
            "id": 17,
            "created_at": "2026-10-24T10:00:00+00:00",
        }
        bot = run_discord_bot.HunterBot(
            command_prefix="!", intents=discord.Intents.none()
        )
        bot.callout_channel = Mock()
        bot.callout_channel.send = AsyncMock(
            side_effect=self.dns_error()
        )
        bot.wait_until_ready = AsyncMock()
        bot.is_closed = Mock(return_value=False)
        with (
            patch.object(run_discord_bot, "get_queued_callouts", return_value=[callout]),
            patch.object(
                run_discord_bot, "get_queued_test_only_callouts",
                return_value=[],
            ),
            patch.object(run_discord_bot, "_callout_embed", return_value=object()),
            patch.object(run_discord_bot, "mark_callout_sending", return_value=True),
            patch.object(run_discord_bot, "mark_callout_delivery_error") as mark_error,
            patch.object(run_discord_bot, "get_pending_callout_outcome_updates", return_value=[]),
            patch.object(run_discord_bot, "get_pending_callout_thesis_message_updates", return_value=[]),
            patch.object(
                run_discord_bot.asyncio,
                "sleep",
                new=AsyncMock(side_effect=asyncio.CancelledError),
            ),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await bot._callout_dispatch_loop()

        mark_error.assert_called_once()
        self.assertEqual(mark_error.call_args.args[0], 17)
        self.assertIn("before delivery", mark_error.call_args.args[1])
        self.assertTrue(mark_error.call_args.args[2])

    async def test_test_only_callout_uses_its_separate_channel(self):
        callout = {"id": 29}
        bot = run_discord_bot.HunterBot(
            command_prefix="!", intents=discord.Intents.none()
        )
        bot.test_only_callout_channel = Mock()
        bot.test_only_callout_channel.send = AsyncMock(
            return_value=Mock(id=98765)
        )
        with (
            patch.object(
                run_discord_bot,
                "get_queued_test_only_callouts",
                return_value=[callout],
            ),
            patch.object(run_discord_bot, "_callout_embed", return_value=object()),
            patch.object(
                run_discord_bot,
                "mark_test_only_callout_sending",
                return_value=True,
            ) as mark_sending,
            patch.object(
                run_discord_bot,
                "mark_test_only_callout_sent",
                return_value=True,
            ) as mark_sent,
            patch.object(
                run_discord_bot, "TEST_ONLY_CALLOUT_CHANNEL_ID", 654321
            ),
        ):
            await bot._dispatch_test_only_callouts()

        bot.test_only_callout_channel.send.assert_awaited_once()
        mark_sending.assert_called_once_with(29, 654321)
        mark_sent.assert_called_once_with(29, 98765)

    async def test_inaccessible_callout_channel_is_logged_and_retried_slowly(self):
        response = Mock(status=403, reason="Forbidden")
        forbidden = discord.Forbidden(
            response, {"message": "Missing Access", "code": 50001}
        )
        bot = run_discord_bot.HunterBot(
            command_prefix="!", intents=discord.Intents.none()
        )
        bot.wait_until_ready = AsyncMock()
        bot.is_closed = Mock(return_value=False)
        bot.get_channel = Mock(return_value=None)
        bot.fetch_channel = AsyncMock(side_effect=forbidden)
        with (
            patch.object(run_discord_bot, "get_queued_callouts", return_value=[]),
            patch.object(
                run_discord_bot, "get_queued_test_only_callouts",
                return_value=[],
            ),
            patch.object(
                run_discord_bot.asyncio,
                "sleep",
                new=AsyncMock(side_effect=asyncio.CancelledError),
            ) as sleep,
            self.assertLogs("hunter.discord", level="ERROR") as captured,
        ):
            with self.assertRaises(asyncio.CancelledError):
                await bot._callout_dispatch_loop()

        self.assertIn("queued callouts are preserved", captured.output[0])
        self.assertIn("View Channel permission", captured.output[0])
        bot.fetch_channel.assert_awaited_once_with(
            run_discord_bot.CALLOUT_CHANNEL_ID
        )
        sleep.assert_awaited_once_with(
            run_discord_bot.CALLOUT_CHANNEL_ACCESS_RETRY_SECONDS
        )

    def test_gateway_dns_failure_returns_supervisor_retry_exit_code(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            lock_path = Path(temp_dir) / "discord.lock"
            connector_error = self.dns_error()
            with (
                patch.dict(os.environ, {
                    "DISCORD_BOT_TOKEN": "test-token",
                    "HUNTER_CALLOUT_CHANNEL_ID": "123456",
                    "HUNTER_TEST_ONLY_CALLOUT_CHANNEL_ID": "654321",
                }),
                patch.object(run_discord_bot, "_configure_logging"),
                patch.object(run_discord_bot, "runtime_lock_path", return_value=lock_path),
                patch.object(run_discord_bot, "record_runtime_process"),
                patch.object(run_discord_bot.bot, "run", side_effect=connector_error),
            ):
                with self.assertRaises(SystemExit) as exit_error:
                    run_discord_bot.main()

        self.assertEqual(exit_error.exception.code, 75)


if __name__ == "__main__":
    unittest.main()
