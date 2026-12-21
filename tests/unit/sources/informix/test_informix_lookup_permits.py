"""Tests of the per-host cap on catalog-lookup connections.

A catalog lookup (registration, a flow's schema, reader setup) takes no Lakebase slot, so a
pipeline's startup is never queued behind running reads. Each host lets at most
max.concurrent.connections of them be connected at once per Informix endpoint: a permit is
an exclusive flock on one of that many lock files in a directory of this user's, held for
the session's life. A lookup connect refused is tried again three times, the wait doubling.
"""

from __future__ import annotations

import gc
import hashlib
import os
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

import informix_modules
from informix_test_support import _OfflineLakebase, _sleeps_of_this_thread, informix_module

OPTIONS = {
    "hostname": "localhost",
    "database": "demo",
    "user": "informix",
    "password": "secret",
    "server": "demo_on",
    "lakebase.password": "test-state-password",
}


class _Sessions:
    """Counts the lookup sessions connected at once."""

    def __init__(self):
        self.lock = threading.Lock()
        self.open = 0
        self.most = 0

    def opened(self):
        with self.lock:
            self.open += 1
            self.most = max(self.most, self.open)

    def closed(self):
        with self.lock:
            self.open -= 1


class _Transport:
    """A transport whose connect is refused ``refusals`` times, then fails with ``error``
    if one is given, else connects (held ``hold`` seconds into the session's count)."""

    def __init__(self, sessions=None, refusals=0, error=None, hold=0.0):
        self.sessions, self.refusals, self.error, self.hold = sessions, refusals, error, hold
        self.connects = 0
        self.connected = False

    def connect(self):
        self.connects += 1
        if self.refusals:
            self.refusals -= 1
            raise ConnectionRefusedError(111, "Connection refused")
        if self.error is not None:
            raise self.error
        self.connected = True
        if self.sessions is not None:
            self.sessions.opened()
        if self.hold:
            time.sleep(self.hold)

    def close(self):
        if self.connected and self.sessions is not None:
            self.sessions.closed()
        self.connected = False


class LookupPermitTests(unittest.TestCase):
    def setUp(self):
        self._lakebase = _OfflineLakebase().install(self)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        patch = mock.patch.object(tempfile, "tempdir", folder.name)
        patch.start()
        self.addCleanup(patch.stop)
        informix_module._LOOKUP_PERMITS_UNAVAILABLE.clear()
        self.addCleanup(informix_module._LOOKUP_PERMITS_UNAVAILABLE.clear)

    def _bridge(self, transport, *, lookup=True, **options):
        bridge = informix_module.PurePythonInformixBridge({**OPTIONS, **options})
        bridge.transport = transport
        bridge._database_locale_checked = True
        bridge._call_context = types.SimpleNamespace(bypass_capacity=lookup)
        return bridge

    def _permit_file(self, bridge, index=0):
        key = hashlib.sha256(bridge._connection_identity().encode()).hexdigest()[:24]
        return os.path.join(informix_module._lookup_permit_directory(), f"{key}.{index}.lock")

    def test_lookups_on_a_host_never_connect_more_than_the_limit(self):
        # And every one gets its turn: a permit a finished lookup kept stranded the rest.
        sessions = _Sessions()
        failures, done = [], []
        options = {"max.concurrent.connections": "3", "connection.wait.timeout.seconds": "20"}

        def lookup():
            try:
                bridge = self._bridge(_Transport(sessions, hold=0.15), **options)
                bridge._ensure_connected()
                time.sleep(0.05)
                bridge.release_connection()
                done.append(True)
            except Exception as error:  # noqa: BLE001 - reported below
                failures.append(error)

        threads = [threading.Thread(target=lookup) for _ in range(9)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(60)
        self.assertEqual(failures, [])
        self.assertEqual(len(done), 9)
        self.assertEqual(sessions.most, 3)
        self.assertEqual(sessions.open, 0)

    def test_a_permit_is_given_back_with_the_session_and_kept_across_a_reconnect(self):
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.3"}
        first = self._bridge(_Transport(), **options)
        first._ensure_connected()
        waiting = self._bridge(_Transport(), **options)
        with self.assertRaisesRegex(
            informix_module.ConnectionCapacityUnavailable, "one of this host's 1 Informix"
        ):
            waiting._ensure_connected()
        # A reconnect in place keeps the session's permit.
        first.reset_transport()
        first._ensure_connected()
        with self.assertRaises(informix_module.ConnectionCapacityUnavailable):
            waiting._ensure_connected()
        first.release_connection()
        waiting._ensure_connected()
        waiting.release_connection()
        # A connect that fails gives its permit back too.
        failing = self._bridge(_Transport(error=TimeoutError("timed out")), **options)
        with self.assertRaises(TimeoutError):
            failing._ensure_connected()
        waiting._ensure_connected()
        waiting.release_connection()

    def test_a_permit_another_process_holds_waits_until_that_process_ends(self):
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.5"}
        bridge = self._bridge(_Transport(), **options)
        holder = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import fcntl, os, sys, time\n"
                "fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT, 0o600)\n"
                "fcntl.flock(fd, fcntl.LOCK_EX)\n"
                "print('held', flush=True)\n"
                "time.sleep(60)\n",
                self._permit_file(bridge),
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(holder.kill)
        self.assertEqual(holder.stdout.readline().strip(), "held")
        with self.assertRaises(informix_module.ConnectionCapacityUnavailable):
            bridge._ensure_connected()
        holder.kill()
        holder.wait(10)
        bridge._ensure_connected()
        bridge.release_connection()

    def test_endpoints_do_not_share_permits(self):
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.3"}
        held = self._bridge(_Transport(), **options)
        held._ensure_connected()
        self.addCleanup(held.release_connection)
        other = self._bridge(_Transport(), port="9089", **options)
        other._ensure_connected()
        other.release_connection()

    def test_a_connect_that_holds_a_slot_takes_no_permit(self):
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.3"}
        lookup = self._bridge(_Transport(), **options)
        lookup._ensure_connected()
        self.addCleanup(lookup.release_connection)
        read = self._bridge(_Transport(), lookup=False, **options)
        read._ensure_connected()
        read.release_connection()

    def test_a_refused_lookup_connect_is_tried_again_after_a_growing_wait(self):
        transport = _Transport(refusals=2)
        bridge = self._bridge(transport)
        sleep, slept = _sleeps_of_this_thread()
        with mock.patch.object(informix_module.time, "sleep", side_effect=sleep):
            bridge._ensure_connected()
        self.addCleanup(bridge.release_connection)
        self.assertEqual(transport.connects, 3)
        self.assertEqual(len(slept), 2)
        self.assertTrue(0.5 <= slept[0] <= 1.5, slept)
        self.assertTrue(1.0 <= slept[1] <= 3.0, slept)

    def test_a_lookup_refused_every_time_fails_saying_so_and_gives_its_permit_back(self):
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.3"}
        bridge = self._bridge(_Transport(refusals=10), **options)
        sleep, slept = _sleeps_of_this_thread()
        with (
            mock.patch.object(informix_module.time, "sleep", side_effect=sleep),
            self.assertRaises(ConnectionRefusedError) as raised,
        ):
            bridge._ensure_connected()
        self.assertEqual(len(slept), 3)
        self.assertIn(
            "refused on each of 4 attempts", " ".join(getattr(raised.exception, "__notes__", []))
        )
        after = self._bridge(_Transport(), **options)
        after._ensure_connected()
        after.release_connection()

    def test_other_failures_and_slot_connects_are_not_tried_again(self):
        sleep, slept = _sleeps_of_this_thread()
        for transport, lookup in (
            (_Transport(error=TimeoutError("timed out")), True),
            (_Transport(refusals=1), False),
        ):
            with self.subTest(lookup=lookup, error=type(transport.error).__name__):
                bridge = self._bridge(transport, lookup=lookup)
                with (
                    mock.patch.object(informix_module.time, "sleep", side_effect=sleep),
                    self.assertRaises(OSError),
                ):
                    bridge._ensure_connected()
                self.assertEqual(transport.connects, 1)
        self.assertEqual(slept, [])

    def test_without_a_directory_of_its_own_the_lookups_go_uncapped(self):
        # Another user's, or one anyone can write: no permit is kept there, and one warning
        # says the lookups aren't capped. The lookups still connect.
        directory = os.path.join(tempfile.gettempdir(), f"informix-connect-permits-{os.getuid()}")
        os.makedirs(directory)
        os.chmod(directory, 0o777)
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.3"}
        with informix_modules.patched_loggers("warning") as warning:
            for _ in range(2):
                bridge = self._bridge(_Transport(), **options)
                bridge._ensure_connected()
                self.addCleanup(bridge.release_connection)
        self.assertEqual(warning.call_count, 1)
        self.assertIn("not capped", str(warning.call_args.args[0]))

    def test_a_bridge_dropped_unreleased_gives_its_permit_back(self):
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.3"}
        dropped = self._bridge(_Transport(), **options)
        dropped._ensure_connected()
        del dropped
        gc.collect()
        after = self._bridge(_Transport(), **options)
        after._ensure_connected()
        after.release_connection()

    def test_a_read_after_a_lookup_reset_in_place_holds_its_slot_alone(self):
        # Reset in place, a lookup's session keeps its permit for the reconnect; the read
        # that connects the bridge instead claims a slot, and the permit goes.
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.3"}
        bridge = self._bridge(_Transport(), **options)
        bridge._ensure_connected()
        bridge.reset_transport()
        bridge._call_context = types.SimpleNamespace(bypass_capacity=False)
        bridge._ensure_connected()
        self.addCleanup(bridge.release_connection)
        lookup = self._bridge(_Transport(), **options)
        lookup._ensure_connected()
        lookup.release_connection()

    def test_the_wait_for_a_permit_ends_at_its_timeout(self):
        options = {"max.concurrent.connections": "1", "connection.wait.timeout.seconds": "0.15"}
        held = self._bridge(_Transport(), **options)
        held._ensure_connected()
        self.addCleanup(held.release_connection)
        waiting = self._bridge(_Transport(), **options)
        with mock.patch.object(informix_module, "_LOOKUP_PERMIT_POLL_SECONDS", (0.6, 0.6)):
            started = time.monotonic()
            with self.assertRaises(informix_module.ConnectionCapacityUnavailable):
                waiting._ensure_connected()
        self.assertLess(time.monotonic() - started, 0.45)


if __name__ == "__main__":
    unittest.main()
