import tempfile
import unittest
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from app import collector
from scripts import run_collector


class ServiceShutdownTests(unittest.TestCase):
    def test_collector_does_not_create_orphan_log_handler(self):
        root_logger = run_collector.logging.getLogger()
        handler = run_collector.logging.NullHandler()
        root_logger.addHandler(handler)
        try:
            with tempfile.TemporaryDirectory() as directory, patch.object(
                run_collector, "RotatingFileHandler"
            ) as file_handler, patch.object(
                run_collector, "runtime_lock_path",
                return_value=Path(directory) / "collector.lock",
            ), patch.object(
                run_collector, "record_runtime_process"
            ), patch.object(
                run_collector, "os", SimpleNamespace(name="posix")
            ), patch.object(
                run_collector.signal, "signal"
            ), patch.object(
                collector, "run_forever"
            ):
                run_collector.main()

            file_handler.assert_not_called()
        finally:
            root_logger.removeHandler(handler)

    def test_collector_waits_for_pumpportal_subscriptions_before_ready(self):
        stop_event = threading.Event()
        events = []

        class FakeWorker:
            enabled = True

            def __init__(self, *args, **kwargs):
                pass

            def start(self):
                return None

            def wake_for_new_token(self):
                return None

            def close(self):
                return True

            def wait_until_connected(self, timeout=None):
                return True

        class FakePumpPortalWorker(FakeWorker):
            enabled = True

            def wait_until_connected(self):
                events.append("subscriptions-accepted")
                stop_event.set()
                return True

        class FakeKolWalletTrackerWorker(FakeWorker):
            def start(self):
                events.append("kol-tracker-started")

        connection = collector.sqlite3.connect(":memory:")
        with patch.object(
            collector, "load_market_feature_config", return_value={}
        ), patch.object(
            collector, "load_market_data_provider", return_value="solana_tracker"
        ), patch.object(
            collector, "load_kol_wallet_tracker_enabled", return_value=True
        ), patch.object(
            collector, "configured_solana_tracker_api_keys",
            return_value=("fixture-key",),
        ), patch.object(
            collector, "connect", return_value=connection
        ), patch.object(
            collector, "SnapshotWorker", FakeWorker
        ), patch.object(
            collector, "PumpPortalMigrationWorker", FakePumpPortalWorker
        ), patch.object(
            collector, "SolanaTrackerRpcMigrationWorker", FakeWorker
        ), patch.object(
            collector, "MintAuthorityWorker", FakeWorker
        ), patch.object(
            collector, "KolWalletTrackerWorker", FakeKolWalletTrackerWorker
        ), patch.object(
            collector, "SolanaTrackerCollectionWorker", FakeWorker
        ), patch.object(
            collector, "_safe_print",
            side_effect=lambda message, **_kwargs: events.append(message),
        ):
            collector._run_forever(stop_event)

        self.assertLess(
            events.index("subscriptions-accepted"),
            events.index("Collector ready."),
        )
        self.assertLess(
            events.index("kol-tracker-started"),
            events.index("subscriptions-accepted"),
        )

    def test_collector_early_startup_sigint_and_entrypoint_ctrl_break(self):
        registered_collector_handlers = {}

        def capture_collector_handler(signum, handler):
            registered_collector_handlers[signum] = handler

        def shutdown_during_config_load():
            registered_collector_handlers[collector.signal.SIGINT](None, None)
            return {}

        with patch.object(collector.signal, "getsignal", return_value=None), patch.object(
            collector.signal, "signal", side_effect=capture_collector_handler
        ), patch.object(
            collector, "load_market_feature_config",
            side_effect=shutdown_during_config_load,
        ), patch.object(
            collector, "configured_solana_tracker_api_keys",
            return_value=("fixture-key",),
        ), patch.object(collector, "connect") as connect:
            collector.run_forever()
        connect.assert_not_called()

        entrypoint_handlers = {}

        def capture_entrypoint_handler(signum, handler):
            entrypoint_handlers[signum] = handler

        def stop_collector(stop_event):
            entrypoint_handlers[run_collector.signal.SIGBREAK](None, None)
            self.assertTrue(stop_event.is_set())

        with tempfile.TemporaryDirectory() as directory, patch.object(
            run_collector, "os", SimpleNamespace(name="posix")
        ), patch.object(
            run_collector.signal, "getsignal", return_value=None
        ), patch.object(
            run_collector.signal, "signal",
            side_effect=capture_entrypoint_handler,
        ), patch.object(
            collector, "run_forever", side_effect=stop_collector
        ), patch.object(
            run_collector, "record_runtime_process"
        ), patch.object(
            run_collector, "runtime_lock_path",
            return_value=Path(directory) / "collector.lock",
        ):
            run_collector.main()

        self.assertIn(run_collector.signal.SIGBREAK, entrypoint_handlers)


if __name__ == "__main__":
    unittest.main()
