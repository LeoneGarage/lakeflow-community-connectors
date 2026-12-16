"""Tests of deferred change decoding.

A CDC poll that must read past a commit it served already (``after``) reads again every
transaction committed since its restart, and drops those at or below that commit whole. It
leaves its changes' values undecoded until their COMMIT (decode_frame's ``defer_rows``), so
it never decodes those of a transaction it drops, and decodes the rest as before.
"""

from __future__ import annotations

import struct
import unittest

from informix_test_support import (
    FakeCdcTransport,
    InformixError,
    PurePythonInformixBridge,
    _committed_transactions,
    informix_module,
)

CAPTURE = {
    "identity": "demo:app.orders",
    "logical_identity": "demo.app.orders",
    "columns": ["id", "note"],
    "descriptors": [
        {"name": "id", "type_name": "INTEGER"},
        {"name": "note", "type_name": "VARCHAR"},
    ],
}
COLUMNS = {
    1: (
        informix_module.ColumnDescriptor("id", "INTEGER"),
        informix_module.ColumnDescriptor("note", "VARCHAR"),
    )
}
INSERT, BEFORE, AFTER = 40, 42, 43


def _frame(kind, header, payload=b""):
    return struct.pack(">IIII", 16 + len(header), len(payload), 0, kind) + header + payload


def _begin(lsn, tx):
    return _frame(1, struct.pack(">Qiqi", lsn, tx, 1_700_000_000, 0))


def _commit(lsn, tx):
    return _frame(2, struct.pack(">Qiq", lsn, tx, 1_700_000_000))


def _timeout(lsn):
    return _frame(201, struct.pack(">Q", lsn))


def _change(kind, lsn, tx, key, note):
    payload = struct.pack(">i", key) + bytes([len(note)]) + note.encode()
    return _frame(kind, struct.pack(">Qii", lsn, tx, 1), payload)


def _discard(lsn, tx):
    # A rollback to a savepoint: it takes back the transaction's changes from ``lsn`` on.
    return _frame(62, struct.pack(">Qi", lsn, tx))


def _undecodable(kind, lsn, tx):
    # A VARCHAR that claims five bytes and holds two: decoding it fails.
    return _frame(kind, struct.pack(">Qii", lsn, tx, 1), struct.pack(">i", 1) + b"\x05ab")


def _poll(frames, after=None, on_chunk=None, options=None, max_records=256):
    bridge = object.__new__(PurePythonInformixBridge)
    bridge.options = dict(options or {})
    bridge.transport = FakeCdcTransport([b"".join(frames)])
    return bridge.read_changes_with_frontier(
        [CAPTURE], 90, 1, max_records, after=after, on_chunk=on_chunk
    )


def _stream(frames, after, **poll):
    # A shard's session over ``frames``: the committed transactions it hands over by ID, and
    # the tables of the transactions open at each hand-over.
    emitted, opens = [], []

    def on_chunk(committed, buffer, *_):
        emitted.extend(committed)
        opens.append(
            {
                tx_id: [
                    record.get("table")
                    for record in [*tx.records, tx.pending_before]
                    if record is not None
                ]
                for tx_id, tx in buffer.open.items()
            }
        )
        return True

    _poll(frames, after=after, on_chunk=on_chunk, **poll)
    return {tx.tx_id: tx for tx in emitted}, opens


def _positions(records):
    return [(record["op"], record.get("lsn")) for record in records]


class DeferredDecodeTests(unittest.TestCase):
    def test_a_served_transaction_is_dropped_without_decoding_its_changes(self):
        # Transaction 1 committed at the commit the poll must read past: its change, which
        # fails to decode, is never decoded. Transaction 2 is kept and 3 is still open: both
        # decode, as they would have as they came.
        frames = [
            _begin(100, 1),
            _undecodable(INSERT, 110, 1),
            _commit(120, 1),
            _begin(130, 2),
            _change(INSERT, 140, 2, 2, "b"),
            _commit(150, 2),
            _begin(160, 3),
            _change(INSERT, 170, 3, 3, "c"),
            _timeout(180),
        ]
        records = _poll(frames, after=120).records
        self.assertEqual(
            _positions(records),
            [
                ("BEGIN", 100),
                ("COMMIT", 120),
                ("BEGIN", 130),
                ("INSERT", 140),
                ("COMMIT", 150),
                ("BEGIN", 160),
                ("INSERT", 170),
                ("TIMEOUT", 180),
            ],
        )
        rows = {record["lsn"]: record["row"] for record in records if record["op"] == "INSERT"}
        self.assertEqual(rows, {140: {"id": 2, "note": "b"}, 170: {"id": 3, "note": "c"}})
        self.assertFalse(any(informix_module.DEFERRED_ROW in record for record in records))
        # Without a commit to read past, every change is decoded as it comes.
        with self.assertRaises(InformixError):
            _poll(frames)

    def test_a_kept_transaction_decodes_as_it_would_have_as_it_came(self):
        frames = [
            _begin(100, 1),
            _change(INSERT, 110, 1, 1, "a"),
            _change(BEFORE, 112, 1, 1, "a"),
            _change(AFTER, 114, 1, 1, "z"),
            _commit(120, 1),
            _begin(130, 2),
            _change(INSERT, 140, 2, 2, "b"),
            _timeout(180),
        ]
        # A commit to read past below every one: nothing is dropped, and nothing differs.
        self.assertEqual(_poll(frames, after=95).records, _poll(frames).records)

    def test_a_kept_transaction_whose_change_fails_to_decode_fails_the_poll_as_before(self):
        frames = [
            _begin(100, 1),
            _change(INSERT, 110, 1, 1, "a"),
            _commit(120, 1),
            _begin(130, 2),
            _undecodable(INSERT, 140, 2),
            _commit(150, 2),
            _timeout(180),
        ]
        with self.assertRaises(InformixError) as deferred:
            _poll(frames, after=120)
        with self.assertRaises(InformixError) as decoded:
            _poll(frames)
        self.assertEqual(str(deferred.exception), str(decoded.exception))

    def test_a_streamed_session_pairs_an_update_once_its_images_are_decoded(self):
        # A shard's session hands over committed transactions as it reads. Transaction 1,
        # served already, goes with no changes; 2's UPDATE is the one the images make; 3,
        # open at the TIMEOUT, still shows the table its before-image is of, which the
        # restart floors are kept by (_note_open_state).
        frames = [
            _begin(100, 1),
            _change(BEFORE, 105, 1, 1, "a"),
            _change(AFTER, 108, 1, 1, "b"),
            _commit(120, 1),
            _begin(130, 2),
            _change(BEFORE, 135, 2, 2, "x"),
            _change(AFTER, 140, 2, 2, "y"),
            _commit(150, 2),
            _begin(160, 3),
            _change(BEFORE, 165, 3, 3, "p"),
            _timeout(180),
        ]
        deferred, opens = _stream(frames, 120)
        decoded, _ = _stream(frames, None)
        self.assertEqual(deferred[1].records, ())
        self.assertEqual(len(decoded[1].records), 1)
        self.assertEqual(deferred[2].records, decoded[2].records)
        (update,) = deferred[2].records
        self.assertEqual(
            (update["op"], update["before"], update["after"], update["before_lsn"]),
            ("UPDATE", {"id": 2, "note": "x"}, {"id": 2, "note": "y"}, 135),
        )
        self.assertEqual(opens, [{3: ["demo.app.orders"]}])

    def test_a_transaction_id_past_the_signed_range_is_resolved_and_stripped_as_any(self):
        # Informix transaction IDs are unsigned 32-bit; a CDC header carries one signed, so a
        # high one arrives negative, and the buffer keys it unsigned (_strict_tx_id).
        frames = [
            _begin(100, -5),
            _change(BEFORE, 105, -5, 1, "a"),
            _change(AFTER, 108, -5, 1, "b"),
            _commit(120, -5),
            _begin(130, -6),
            _change(BEFORE, 135, -6, 2, "x"),
            _change(AFTER, 140, -6, 2, "y"),
            _commit(150, -6),
            _timeout(180),
        ]
        served, kept = (1 << 32) - 5, (1 << 32) - 6
        deferred, _ = _stream(frames, 120)
        decoded, _ = _stream(frames, None)
        self.assertEqual(deferred[served].records, ())
        self.assertEqual(deferred[kept].records, decoded[kept].records)
        (update,) = deferred[kept].records
        self.assertEqual(
            (update["tx_id"], update["before"], update["after"]),
            (kept, {"id": 2, "note": "x"}, {"id": 2, "note": "y"}),
        )

    def test_a_shard_session_counts_its_changes_against_the_poll_bytes_as_before(self):
        # Under cdc.max.poll.bytes a shard's session hands over what it read and reads on.
        # Counted with their whole layout, or kept counted once decoded and handed over, the
        # deferred changes ended the session early.
        frames = []
        for index in range(200):
            lsn = 100 + 10 * index
            frames += [
                _begin(lsn, index + 1),
                _change(INSERT, lsn + 1, index + 1, index, "n" * 20),
                _commit(lsn + 2, index + 1),
            ]
        frames.append(_timeout(5000))

        def committed(after):
            emitted, _ = _stream(
                frames, after, options={"cdc.max.poll.bytes": "20000"}, max_records=5
            )
            return sorted(emitted)

        self.assertEqual(len(committed(None)), 200)
        self.assertEqual(committed(95), committed(None))

    def test_a_change_a_savepoint_rollback_takes_back_is_never_decoded(self):
        frames = [
            _begin(100, 1),
            _change(INSERT, 110, 1, 1, "a"),
            _undecodable(INSERT, 115, 1),
            _discard(115, 1),
            _commit(150, 1),
            _timeout(180),
        ]
        records = _poll(frames, after=95).records
        self.assertEqual(
            _positions(records),
            [("BEGIN", 100), ("INSERT", 110), ("DISCARD", 115), ("COMMIT", 150), ("TIMEOUT", 180)],
        )
        # Decodable, it is taken back all the same: the transactions are as before.
        decodable = [*frames[:2], _change(INSERT, 115, 1, 2, "b"), *frames[3:]]
        self.assertEqual(
            [tx.records for tx in _committed_transactions(_poll(decodable, after=95).records)],
            [tx.records for tx in _committed_transactions(_poll(decodable).records)],
        )

    def test_a_shard_session_does_not_decode_a_transaction_it_never_hands_over(self):
        # Transaction 2 is still open when the session ends: a shard takes only its tables
        # (_note_open_state), and reads it again whole once it commits.
        frames = [
            _begin(100, 1),
            _change(INSERT, 110, 1, 1, "a"),
            _commit(120, 1),
            _begin(130, 2),
            _undecodable(INSERT, 140, 2),
            _timeout(180),
        ]
        handed, opens = _stream(frames, 95)
        self.assertEqual(sorted(handed), [1])
        self.assertEqual(opens, [{2: ["demo.app.orders"]}])
        # A poll whose records are read decodes it, as it would have as it came.
        with self.assertRaises(InformixError):
            _poll(frames, after=95)

    def test_the_transaction_buffer_holds_undecoded_changes_until_resolved(self):
        def records(defer):
            items = [
                _change(INSERT, 110, 7, 1, "a"),
                _change(BEFORE, 112, 7, 1, "a"),
                _change(AFTER, 114, 7, 1, "z"),
            ]
            return [
                {
                    **informix_module.decode_frame(frame, COLUMNS, defer_rows=defer),
                    "table": "demo.app.orders",
                }
                for frame in items
            ]

        def committed(changes, settle):
            buffer = informix_module.TransactionBuffer()
            buffer.feed({"op": "BEGIN", "tx_id": 7, "lsn": 100})
            for change in changes:
                buffer.feed(change)
            settle(buffer, changes)
            return buffer.feed({"op": "COMMIT", "tx_id": 7, "lsn": 120})

        def resolve(buffer, changes):
            for change in changes:
                informix_module.decode_deferred(change)
            buffer.resolve(7)

        expected = committed(records(False), lambda *_: None)
        self.assertEqual(committed(records(True), resolve).records, expected.records)
        stripped = committed(records(True), lambda buffer, _: buffer.strip(7))
        self.assertEqual(stripped.records, ())

    def test_a_deferred_change_decodes_to_what_decode_frame_gives(self):
        header = struct.pack(">Qii", 9, 4, 3)
        cases = [
            (
                struct.pack(">hi", 12, 34) + b"\x03abc" + b"\x00\x01",
                (
                    informix_module.ColumnDescriptor("s", "SMALLINT"),
                    informix_module.ColumnDescriptor("i", "INTEGER"),
                    informix_module.ColumnDescriptor("v", "VARCHAR"),
                    informix_module.ColumnDescriptor("b", "BOOLEAN"),
                ),
                "keep",
            ),
            *(
                (
                    b"\x03a\x00z" + b"\x02ab",
                    (
                        informix_module.ColumnDescriptor("k", "VARCHAR"),
                        informix_module.ColumnDescriptor("v", "VARCHAR"),
                    ),
                    mode,
                )
                for mode in ("empty", "null", "keep")
            ),
        ]
        for payload, columns, mode in cases:
            with self.subTest(mode=mode, columns=[column.name for column in columns]):
                frame = _frame(40, header, payload)
                record = informix_module.decode_frame(
                    frame, {3: columns}, null_byte=mode, defer_rows=True
                )
                self.assertNotIn("row", record)
                informix_module.decode_deferred(record)
                self.assertEqual(
                    record, informix_module.decode_frame(frame, {3: columns}, null_byte=mode)
                )
        # A record without undecoded values is left as it is.
        plain = {"op": "BEGIN", "lsn": 1}
        self.assertIs(informix_module.decode_deferred(plain), plain)
        self.assertEqual(plain, {"op": "BEGIN", "lsn": 1})


if __name__ == "__main__":
    unittest.main()
