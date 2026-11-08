import logging
import re
import tempfile
import unittest
from pathlib import Path

from app.db import (
    connect,
    coordinate_database_writes,
    run_write_transaction,
)


class AdvisoryLockDiagnosticTests(unittest.TestCase):
    def test_schema_initialization_logs_process_id_and_duration(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "hunter.db"
            with self.assertLogs("app.db", level=logging.INFO) as captured:
                connection = connect(path)
            try:
                schema_event = next(
                    event for event in captured.output
                    if "sqlite_schema_write_complete" in event
                )
                self.assertRegex(schema_event, r"pid=\d+")
                self.assertRegex(schema_event, r"duration_ms=\d+\.\d+")
                self.assertIn(
                    "component=database_schema "
                    "operation=initialize_connection_schema",
                    schema_event,
                )
            finally:
                connection.close()

    def test_transaction_and_lock_events_share_acquisition_id_and_release(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "hunter.db"
            connection = connect(path)
            try:
                with coordinate_database_writes(
                    connection,
                    component="test_schema",
                    operation="create_sample_table",
                ):
                    connection.execute("CREATE TABLE sample (value INTEGER)")
                    connection.commit()
                with self.assertLogs("app.db", level=logging.INFO) as captured:
                    run_write_transaction(
                        connection,
                        "persist_rugcheck_observation",
                        lambda: connection.execute(
                            "INSERT INTO sample(value) VALUES (1)"
                        ),
                        component="rugcheck",
                    )
                events = "\n".join(captured.output)
                acquired = re.search(
                    r"hunter_advisory_writer_lock_acquired .*lock_id=([0-9a-f]+)",
                    events,
                )
                completed = re.search(
                    r"sqlite_write_complete .*advisory_lock_id=([0-9a-f]+)",
                    events,
                )
                released = re.search(
                    r"hunter_advisory_writer_lock_released .*lock_id=([0-9a-f]+)",
                    events,
                )
                self.assertIsNotNone(acquired)
                self.assertIsNotNone(completed)
                self.assertIsNotNone(released)
                self.assertEqual(acquired.group(1), completed.group(1))
                self.assertEqual(acquired.group(1), released.group(1))
                self.assertIn("outcome=success", events)
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM sample").fetchone()[0],
                    1,
                )
                lock_path = Path(f"{path.resolve()}.hunter-write.lock")
                self.assertEqual(lock_path.stat().st_size, 1)
            finally:
                connection.close()


if __name__ == "__main__":
    unittest.main()
