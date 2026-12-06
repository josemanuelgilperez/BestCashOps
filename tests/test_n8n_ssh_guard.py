import importlib.util
from pathlib import Path
import sys
import unittest

PATH = Path(__file__).resolve().parents[1] / "tools/maintenance/n8n_ssh_guard.py"
SPEC = importlib.util.spec_from_file_location("n8n_ssh_guard", PATH)
guard = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = guard
SPEC.loader.exec_module(guard)


class GuardTest(unittest.TestCase):
    def rows(self, extra="", count=256, source="212.227.110.239", queue=0):
        transport = f'ESTAB {queue} 0 82.223.203.117:22 {source}:57408 users:(("sshd",pid=123,fd=4))\n'
        leaked = ''.join(
            f'CLOSE-WAIT 1 0 127.0.0.1:{40000+i} 127.0.0.1:3306 users:(("sshd",pid=123,fd={i+5}))\n'
            for i in range(count))
        return guard.parse_ss(transport + leaked + extra)

    def test_recycles_only_idle_leaked_session(self):
        self.assertTrue(guard.eligible(self.rows(), 123, "212.227.110.239", 256))

    def test_active_forward_blocks_recycling(self):
        active = 'ESTAB 0 0 127.0.0.1:55555 127.0.0.1:3306 users:(("sshd",pid=123,fd=500))\n'
        self.assertFalse(guard.eligible(self.rows(active), 123, "212.227.110.239", 256))

    def test_wrong_source_healthy_session_and_pending_requests_are_preserved(self):
        for rows in (self.rows(source="192.0.2.1"), self.rows(count=10), self.rows(queue=50)):
            self.assertFalse(guard.eligible(rows, 123, "212.227.110.239", 256))

    def test_other_database_or_listener_blocks_recycling(self):
        for extra in (
            'CLOSE-WAIT 1 0 127.0.0.1:55555 127.0.0.1:5432 users:(("sshd",pid=123,fd=500))\n',
            'LISTEN 0 128 127.0.0.1:8888 0.0.0.0:* users:(("sshd",pid=123,fd=500))\n',
        ):
            self.assertFalse(guard.eligible(self.rows(extra), 123, "212.227.110.239", 256))

    def test_other_process_connections_do_not_count(self):
        rows = self.rows(count=1)
        rows += guard.parse_ss('CLOSE-WAIT 1 0 127.0.0.1:44444 127.0.0.1:3306 users:(("sshd",pid=999,fd=5))')
        self.assertFalse(guard.eligible(rows, 123, "212.227.110.239", 2))

    def test_unknown_output_fails_closed(self):
        with self.assertRaises(ValueError):
            guard.parse_ss("unrecognised output")

    def test_time_wait_without_owner_is_accepted(self):
        rows = guard.parse_ss("TIME-WAIT 0 0 127.0.0.1:59554 127.0.0.1:3003")
        self.assertEqual(rows[0].pids, frozenset())


if __name__ == "__main__":
    unittest.main()
