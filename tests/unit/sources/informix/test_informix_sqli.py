"""Tests of sqli.py: the SQLI socket and message primitives."""

from __future__ import annotations

from unittest import mock

from informix_test_support import (
    LakeflowContractCase,
    PurePythonInformixBridge,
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
