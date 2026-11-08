import unittest
from types import SimpleNamespace
from unittest.mock import patch

from app import collector
from scripts import run_collector


class ServiceShutdownTests(unittest.TestCase):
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

        with patch.object(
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
        ):
            run_collector.main()

        self.assertIn(run_collector.signal.SIGBREAK, entrypoint_handlers)


if __name__ == "__main__":
    unittest.main()
