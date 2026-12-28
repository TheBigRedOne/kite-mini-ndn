#!/usr/bin/env python3
"""Targeted tests for Abilene NFD ownership checks and cleanup."""

import os
import signal
import unittest
from pathlib import Path

from nfd_setup import identity_matches, parse_pid, stop_owned_nfd, wait_for_nfd_identity


class FakeProcessTable(object):
    def __init__(self):
        self.procs = {}
        self.signals = []

    def add(self, pid, exe, cmdline, starttime="100"):
        self.procs[pid] = {
            "pid": pid,
            "exe": exe,
            "cmdline": cmdline,
            "starttime": starttime,
        }

    def read(self, pid):
        return self.procs.get(pid)

    def kill(self, pid, sig):
        self.signals.append((pid, sig))
        if pid not in self.procs:
            raise ProcessLookupError(pid)
        if sig in (signal.SIGTERM, getattr(signal, "SIGKILL", 9)):
            del self.procs[pid]


class NfdLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.table = FakeProcessTable()
        self.record = {
            "node": "Seattle",
            "pid": 4242,
            "binary": "/opt/nfd",
            "conf": "/tmp/minindn-kite-abilene-kite/Seattle/nfd.conf",
            "starttime": "100",
        }
        self.table.add(
            4242,
            os.path.realpath("/opt/nfd"),
            "/opt/nfd --config /tmp/minindn-kite-abilene-kite/Seattle/nfd.conf",
        )

    def test_parse_pid(self):
        self.assertEqual(parse_pid("12345\n"), 12345)
        self.assertEqual(parse_pid("[1] 14899\n14899\n"), 14899)
        self.assertIsNone(parse_pid("no pid here"))

    def test_identity_match_and_mismatch(self):
        identity = self.table.read(4242)
        self.assertTrue(identity_matches(self.record, identity))
        mismatched = dict(identity)
        mismatched["cmdline"] = "/opt/nfd --config /tmp/other/nfd.conf"
        self.assertFalse(identity_matches(self.record, mismatched))
        reused = dict(identity)
        reused["starttime"] = "999"
        self.assertFalse(identity_matches(self.record, reused))

    def test_cleanup_terminates_owned_process(self):
        stop_owned_nfd(
            [self.record],
            timeout_s=0.2,
            kill_timeout_s=0.2,
            read_identity=self.table.read,
            send_signal=self.table.kill,
            sleeper=lambda _dt: None,
        )
        self.assertEqual(self.table.signals, [(4242, signal.SIGTERM)])
        self.assertIsNone(self.table.read(4242))

    def test_already_exited_is_idempotent(self):
        self.table.procs.clear()
        stop_owned_nfd(
            [self.record],
            timeout_s=0.2,
            kill_timeout_s=0.2,
            read_identity=self.table.read,
            send_signal=self.table.kill,
            sleeper=lambda _dt: None,
        )
        self.assertEqual(self.table.signals, [])

    def test_mismatched_identity_is_not_signalled(self):
        self.table.procs[4242]["cmdline"] = "/usr/bin/other --config /tmp/other.conf"
        with self.assertRaises(RuntimeError):
            stop_owned_nfd(
                [self.record],
                timeout_s=0.2,
                kill_timeout_s=0.2,
                read_identity=self.table.read,
                send_signal=self.table.kill,
                sleeper=lambda _dt: None,
            )
        self.assertEqual(self.table.signals, [])
        self.assertIn(4242, self.table.procs)

    def test_sigkill_after_sigterm_timeout(self):
        def stubborn_kill(pid, sig):
            self.table.signals.append((pid, sig))
            if sig == getattr(signal, "SIGKILL", 9):
                self.table.procs.pop(pid, None)

        stop_owned_nfd(
            [self.record],
            timeout_s=0.0,
            kill_timeout_s=0.2,
            read_identity=self.table.read,
            send_signal=stubborn_kill,
            sleeper=lambda _dt: None,
        )
        self.assertEqual(
            self.table.signals,
            [(4242, signal.SIGTERM), (4242, getattr(signal, "SIGKILL", 9))],
        )


class StartupIdentityTest(unittest.TestCase):
    def setUp(self):
        self.record = {
            "node": "Atlanta",
            "pid": 14899,
            "binary": "/opt/nfd",
            "conf": "/tmp/minindn-kite-abilene-kite/Atlanta/nfd.conf",
            "starttime": None,
        }
        self.nfd_exe = os.path.realpath("/opt/nfd")
        self.nfd_cmd = "/opt/nfd --config /tmp/minindn-kite-abilene-kite/Atlanta/nfd.conf"
        self.now = 0.0

    def clock(self):
        return self.now

    def sleeper(self, dt):
        self.now += dt

    def test_immediate_identity_success(self):
        table = {
            14899: {
                "pid": 14899,
                "exe": self.nfd_exe,
                "cmdline": self.nfd_cmd,
                "starttime": "100",
            }
        }
        identity = wait_for_nfd_identity(
            self.record,
            timeout_s=0.2,
            poll_s=0.05,
            read_identity=table.get,
            is_alive=lambda pid: pid in table,
            sleeper=self.sleeper,
            clock=self.clock,
        )
        self.assertEqual(identity["exe"], self.nfd_exe)
        self.assertEqual(self.record["starttime"], "100")
        self.assertEqual(self.now, 0.0)

    def test_shell_to_nfd_exec_transition(self):
        states = [
            {
                "pid": 14899,
                "exe": os.path.realpath("/bin/bash"),
                "cmdline": "bash -c /opt/nfd --config /tmp/minindn-kite-abilene-kite/Atlanta/nfd.conf",
                "starttime": "100",
            },
            {
                "pid": 14899,
                "exe": self.nfd_exe,
                "cmdline": self.nfd_cmd,
                "starttime": "100",
            },
        ]

        def read(_pid):
            return states[0] if states else None

        def sleeper(dt):
            self.now += dt
            if len(states) > 1:
                states.pop(0)

        identity = wait_for_nfd_identity(
            self.record,
            timeout_s=0.5,
            poll_s=0.05,
            read_identity=read,
            is_alive=lambda _pid: bool(states),
            sleeper=sleeper,
            clock=self.clock,
        )
        self.assertEqual(identity["cmdline"], self.nfd_cmd)
        self.assertEqual(self.record["starttime"], "100")

    def test_early_process_exit(self):
        with self.assertRaises(RuntimeError) as ctx:
            wait_for_nfd_identity(
                self.record,
                timeout_s=0.2,
                poll_s=0.05,
                read_identity=lambda _pid: None,
                is_alive=lambda _pid: False,
                sleeper=self.sleeper,
                clock=self.clock,
            )
        self.assertIn("exited before identity confirmation", str(ctx.exception))

    def test_persistent_incorrect_identity_times_out(self):
        table = {
            14899: {
                "pid": 14899,
                "exe": os.path.realpath("/bin/bash"),
                "cmdline": "bash",
                "starttime": "100",
            }
        }
        with self.assertRaises(RuntimeError) as ctx:
            wait_for_nfd_identity(
                self.record,
                timeout_s=0.1,
                poll_s=0.05,
                read_identity=table.get,
                is_alive=lambda pid: pid in table,
                sleeper=self.sleeper,
                clock=self.clock,
            )
        self.assertIn("identity confirmation timed out", str(ctx.exception))
        self.assertIsNone(self.record["starttime"])

    def test_changed_starttime_is_rejected(self):
        states = [
            {
                "pid": 14899,
                "exe": os.path.realpath("/bin/bash"),
                "cmdline": "bash",
                "starttime": "100",
            },
            {
                "pid": 14899,
                "exe": self.nfd_exe,
                "cmdline": self.nfd_cmd,
                "starttime": "200",
            },
        ]

        def read(_pid):
            return states[0]

        def sleeper(dt):
            self.now += dt
            if len(states) > 1:
                states.pop(0)

        with self.assertRaises(RuntimeError) as ctx:
            wait_for_nfd_identity(
                self.record,
                timeout_s=0.5,
                poll_s=0.05,
                read_identity=read,
                is_alive=lambda _pid: True,
                sleeper=sleeper,
                clock=self.clock,
            )
        self.assertIn("PID 14899 was replaced during startup", str(ctx.exception))
        self.assertIsNone(self.record["starttime"])


class RunPilotCleanupIntegrationTest(unittest.TestCase):
    def test_cleanup_runs_before_minindn_stop_on_all_paths(self):
        source = Path(__file__).with_name("run_pilot.py").read_text(encoding="utf-8")
        self.assertIn("owned_nfd = []", source)
        self.assertIn("start_nfd(host, binaries, kite_iir, owned_nfd)", source)
        finally_idx = source.index("    finally:")
        cleanup_idx = source.index("stop_owned_nfd(owned_nfd)")
        stop_idx = source.index("ndn.stop()")
        self.assertLess(finally_idx, cleanup_idx)
        self.assertLess(cleanup_idx, stop_idx)
        self.assertIn("except Exception as exc:\n        experiment_error = exc", source)
        self.assertIn('if variant not in ("kite", "kite-nr")', source)
        self.assertIn("KITE_VARIANT", source)


if __name__ == "__main__":
    unittest.main()
