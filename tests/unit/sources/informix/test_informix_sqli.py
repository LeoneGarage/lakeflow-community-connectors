"""Tests of sqli.py: the SQLI socket and message primitives."""

from __future__ import annotations

from unittest import mock

from informix_test_support import (
    LakeflowContractCase,
    PurePythonInformixBridge,
    informix_module,
)


class SqliContractTests(LakeflowContractCase):
    """The contract suite's tests of sqli: run against the in-memory bridge."""

    def test_a_non_ansi_database_is_probed_once(self):
        for is_ansi, probes in ((0, 1), (1, 2)):
            with self.subTest(is_ansi=is_ansi):
                bridge = object.__new__(PurePythonInformixBridge)
                bridge.options = {}
                bridge.config = {"database": "demo"}
                bridge.transport = mock.Mock(spec=["execute", "execute_command"])
                bridge.transport.execute.return_value = [{"is_ansi": is_ansi}]
                for _ in range(2):
                    with bridge._repeatable_read_transaction():
                        pass

                # An ANSI database keeps its probe: it opens the implicit transaction
                # that the following COMMIT WORK ends.
                self.assertEqual(bridge.transport.execute.call_count, probes)

    def test_a_socket_timeout_set_as_the_socket_closes_is_kept_for_the_next(self):
        # Read twice, the socket an abrupt close cleared between the check and the call
        # raised AttributeError; one closed under the call raised OSError. Either way the
        # timeout is the next connection's, and the closing socket needs none.
        client = object.__new__(informix_module.InformixSqliClient)
        client._socket = mock.Mock(spec=["settimeout"])
        client._socket.settimeout.side_effect = OSError(9, "Bad file descriptor")
        client.set_socket_timeout(60.0)
        self.assertEqual(client.socket_timeout, 60.0)

        class Clearing:
            def settimeout(self, _timeout):
                client._socket = None
                raise OSError(9, "Bad file descriptor")

        client._socket = Clearing()
        client.set_socket_timeout(45.0)
        self.assertEqual(client.socket_timeout, 45.0)
