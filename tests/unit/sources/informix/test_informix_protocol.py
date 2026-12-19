"""Source-local golden tests for bytecode-verified protocol layouts."""

import base64
import codecs
import inspect
import io
import socket
import ssl
import struct
import threading
import time
import types
import unittest
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import Mock, patch

import databricks.labs.community_connector.sources.informix.sqli as _sqli
from databricks.labs.community_connector.sources.informix.cdc_protocol import (
    CdcFrameParser,
    CdcProtocolError,
    ColumnDescriptor,
    OpenTransactionRecords,
    apply_null_byte,
    cdc_routine,
    decode_frame,
    decode_interval,
    decode_value,
    interval_layout,
    metadata_column_names,
    validate_snapshot_arity,
)
from databricks.labs.community_connector.sources.informix.sqli import (
    SQ_EOT,
    SQ_EXIT,
    ConnectionState,
    InformixDatetimeLiteral,
    InformixSqliClient,
    PasswordAuthenticationProvider,
    ResultColumn,
    ResultDescription,
    SqliDescriptorNotImplemented,
    SqliProtocolError,
    SqliRedirect,
    SqliSessionRejected,
    SqliTransportError,
    SqliUnsupportedAuthentication,
    _connector_sql,
    _DeadlineReader,
    _decode_result_value,
    _fixed_result_size,
    _statement_keyword,
    datetime_order_preserving_cast,
    decode_asc_accept,
    encode_asc_char,
    encode_asc_environment,
    encode_char,
    encode_close_release,
    encode_cursor_open,
    encode_fetch,
    encode_fixed_open_fetch,
    encode_lodata_read,
    encode_normal_auth_prefix,
    encode_normal_auth_request,
    encode_pam_response,
    encode_prepare,
    encode_protocol_offer,
    encode_secondary_info,
    encode_session_packet,
    encode_simple_command,
    encode_variable_fetch,
    parse_redirect_detail,
    redirect_host_key,
    read_session_packet,
)


def _frame(kind, header=b"", payload=b""):
    header_size = 16 + len(header)
    return struct.pack(">IIII", header_size, len(payload), 0, kind) + header + payload


class _FakeClock:
    # Docstring: time.monotonic and time.sleep for a test: a sleep moves the clock on.

    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class FrameTests(unittest.TestCase):
    def test_cdc_routines_are_cross_database_qualified(self):
        self.assertEqual(cdc_routine("cdc_opensess"), "syscdcv1:informix.cdc_opensess")
        with self.assertRaises(CdcProtocolError):
            cdc_routine("cdc_opensess); DROP DATABASE testdb")

    def test_partial_and_multiple_frames(self):
        first = _frame(201, struct.pack(">q", 17))
        second = _frame(2, struct.pack(">qiq", 22, 4, 123))
        parser = CdcFrameParser(1024)
        self.assertEqual(parser.feed(first[:7]), [])
        frames = parser.feed(first[7:] + second)
        self.assertEqual(frames, [first, second])
        self.assertEqual(decode_frame(first, {})["lsn"], 17)

    def test_lsn_uses_full_unsigned_64_bit_wire_domain(self):
        lsn = (1 << 63) + 17
        record = decode_frame(_frame(201, struct.pack(">Q", lsn)), {})
        self.assertEqual(record["lsn"], lsn)

    def test_metadata_tolerates_ibm_header_extension(self):
        record = decode_frame(_frame(200, struct.pack(">i", 7) + bytes(16), b"integer id"), {})
        self.assertEqual(record["label"], 7)
        self.assertEqual(record["metadata"], b"integer id")

    def test_metadata_column_order_ignores_type_argument_commas(self):
        self.assertEqual(
            metadata_column_names(b"id serial, amount decimal(12,2), name varchar(60,0)\0"),
            ("id", "amount", "name"),
        )

    def test_metadata_uses_negotiated_client_encoding(self):
        self.assertEqual(
            metadata_column_names("café varchar(20)".encode("iso8859-1"), "iso8859-1"),
            ("café",),
        )

    def test_operation_primitive_row(self):
        header = struct.pack(">qii", 99, 7, 3)
        payload = struct.pack(">hi", 12, 34) + b"\x03abc" + b"\x00\x01"
        columns = {
            3: (
                ColumnDescriptor("s", "SMALLINT"),
                ColumnDescriptor("i", "INTEGER"),
                ColumnDescriptor("v", "VARCHAR"),
                ColumnDescriptor("b", "BOOLEAN"),
            )
        }
        record = decode_frame(_frame(40, header, payload), columns)
        self.assertEqual(record["row"], {"s": 12, "i": 34, "v": "abc", "b": True})

    def test_a_change_names_the_columns_string_null_byte_changed(self):
        # An index-ordered snapshot places a change by its index values: one changed is not
        # the value Informix sorts, so the record names its columns (see "nul").
        header = struct.pack(">Qii", 9, 4, 3)
        payload = b"\x03a\x00z" + b"\x02ab"
        columns = {3: (ColumnDescriptor("k", "VARCHAR"), ColumnDescriptor("v", "VARCHAR"))}
        for mode, row, named in (
            ("empty", {"k": "az", "v": "ab"}, ["k"]),
            ("null", {"k": None, "v": "ab"}, ["k"]),
            ("keep", {"k": "a\x00z", "v": "ab"}, None),
        ):
            with self.subTest(mode=mode):
                record = decode_frame(_frame(40, header, payload), columns, null_byte=mode)
                self.assertEqual(record["row"], row)
                self.assertEqual(record.get("nul"), named)

    def test_bounds_reject_oversize(self):
        parser = CdcFrameParser(32)
        with self.assertRaises(CdcProtocolError):
            parser.feed(struct.pack(">IIII", 16, 17, 0, 201))

    def test_truncate_preserves_wire_user_id_and_capture_interpretation(self):
        record = decode_frame(_frame(119, struct.pack(">qii", 9, 4, 7)), {})
        self.assertEqual(record["user_id"], 7)
        self.assertEqual(record["capture_label"], 7)
        self.assertNotIn("label", record)

    def test_null_sentinels_and_lvarchar_flags(self):
        self.assertEqual(
            decode_value(memoryview(struct.pack(">h", -32768)), ColumnDescriptor("s", "SMALLINT")),
            (None, 2),
        )
        self.assertEqual(
            decode_value(memoryview(b"\x00\x01\x01"), ColumnDescriptor("v", "LVARCHAR")),
            (None, 3),
        )
        column = ColumnDescriptor("v", "LVARCHAR")
        self.assertEqual(decode_value(memoryview(b"\x00\x01\x00"), column), ("", 3))
        self.assertEqual(decode_value(memoryview(b"\x00\x03\x00ab"), column), ("ab", 5))
        # Frames no LVARCHAR has: no room for the flag, a NULL with a payload, and an
        # unknown flag on a value with none.
        # The frames a live server sent for 'hello', forty characters, '', and a NULL.
        self.assertEqual(
            decode_value(memoryview(bytes.fromhex("00060068656c6c6f")), column), ("hello", 8)
        )
        self.assertEqual(
            decode_value(memoryview(bytes.fromhex("002900") + b"x" * 40), column), ("x" * 40, 43)
        )
        for frame in (b"\x00\x00\x00", b"\x00\x03\x01ab", b"\x00\x01\x07", b"\x00\x03\x07ab"):
            with self.assertRaises(CdcProtocolError):
                decode_value(memoryview(frame), column)
        self.assertEqual(
            decode_value(memoryview(b"\x01\x00"), ColumnDescriptor("v", "VARCHAR")),
            (None, 2),
        )
        self.assertEqual(
            decode_value(memoryview(b"\x01\x00"), ColumnDescriptor("b", "BOOLEAN")),
            (None, 2),
        )
        with self.assertRaisesRegex(CdcProtocolError, "boolean null flag"):
            decode_value(memoryview(b"\x02\x00"), ColumnDescriptor("b", "BOOLEAN"))
        self.assertEqual(
            decode_value(memoryview(b"\xff" * 8), ColumnDescriptor("f", "FLOAT")),
            (None, 8),
        )

    def test_informix_date_epoch_is_1899_12_31(self):
        self.assertEqual(
            decode_value(memoryview(struct.pack(">i", 0)), ColumnDescriptor("d", "DATE")),
            (datetime(1899, 12, 31).date(), 4),
        )

    def test_packed_decimal_positive_negative_and_null(self):
        column = ColumnDescriptor("d", "DECIMAL", precision=4, scale=2)
        self.assertEqual(decode_value(memoryview(b"\xc1\x0c\x22"), column), (Decimal("12.34"), 3))
        self.assertEqual(decode_value(memoryview(b"\x3e\x57\x42"), column), (Decimal("-12.34"), 3))
        self.assertEqual(
            decode_value(
                memoryview(b"\xc2\x02\x32\x00\x00\x00"),
                ColumnDescriptor("amount", "DECIMAL", precision=10, scale=2),
            ),
            (Decimal("250.00"), 6),
        )
        self.assertEqual(decode_value(memoryview(b"\0\0\0"), column), (None, 3))

    def test_a_sql_string_holding_a_nul_names_the_way_round(self):
        # A key or bound value holding one, under string.null.byte=keep: the read failed
        # with no word of what to change.
        # Not string.null.byte=empty, which changes the value paged on (see _unaltered).
        with self.assertRaisesRegex(ValueError, "set snapshot.scan=cursor"):
            _sqli._connector_sql("SELECT 1 WHERE k > ?", ("a\x00b",))

    def test_a_packed_decimal_past_its_type_is_refused(self):
        # The wire has room for digits the type doesn't hold: the exponent byte past the
        # integer digits, the last byte past the scale. Rounded, or let through to fail in
        # Spark, a record a reused log replays was not told by its decode (message 11).
        # Informix stores none: a DECIMAL(4) of 1.23456 is 1.235 (live-checked).
        for packed, precision, scale, fits in (
            ("c20100", 4, 2, None),  # 100.00 in a DECIMAL(4,2)
            ("d40c22", 4, 2, None),  # 12 x 100^19 and more
            ("c10c22", 4, 2, Decimal("12.34")),
            ("c00c2263", 5, 2, None),  # 0.123499: digits below the scale
            ("c00c0000", 5, 2, Decimal("0.12")),
            ("c10c2233", 5, 3, None),  # 12.3451
            ("c10c2232", 5, 3, Decimal("12.345")),
            ("ff636363", 4, 0xFF, None),  # six digits in a DECIMAL(4)
            ("c10c2232", 4, 0xFF, None),  # 12.345
            ("c10c2200", 4, 0xFF, Decimal("12.34")),
            ("3e5742", 4, 2, Decimal("-12.34")),
            # A zero fits whatever its exponent: a DECIMAL(p,p) has no integer digits for
            # an exponent past them to be read as.
            ("c3000000", 5, 5, Decimal("0.00000")),
            ("c0000000", 5, 5, Decimal("0.00000")),
        ):
            with self.subTest(packed=packed, precision=precision, scale=scale):
                column = ColumnDescriptor("d", "DECIMAL", precision=precision, scale=scale)
                raw = bytes.fromhex(packed)
                if fits is None:
                    with self.assertRaisesRegex(CdcProtocolError, "exceeds DECIMAL"):
                        decode_value(memoryview(raw), column)
                    with self.assertRaisesRegex(SqliProtocolError, "result column 'd'"):
                        result = ResultColumn("d", 0, 5, 0, precision << 8 | scale)
                        _decode_result_value(raw, result, "utf-8")
                else:
                    self.assertEqual(decode_value(memoryview(raw), column), (fits, len(raw)))

    def test_ordinary_decimal_with_omitted_scale_accepts_null(self):
        column = ResultColumn("prefix", 0, 5, 0, 0x05FF)

        self.assertIsNone(_decode_result_value(b"\0" * 4, column, "utf-8"))

    def test_variable_scale_decimal_preserves_native_exponent(self):
        self.assertEqual(
            decode_value(
                memoryview(b"\xc1\x0c\x22\x00"),
                ColumnDescriptor("amount", "DECIMAL", precision=4, scale=0xFF),
            ),
            (Decimal("12.34"), 4),
        )

    def test_open_record_bound_excludes_committed_and_handles_interleaving(self):
        tracker = OpenTransactionRecords()
        tracker.begin(1)
        tracker.append(1, 10)
        tracker.begin(2)
        tracker.append(2, 11)
        tracker.append(2, 12)
        self.assertEqual(tracker.buffered, 3)
        tracker.finish(1)
        self.assertEqual(tracker.buffered, 2)
        tracker.discard(2, 12)
        self.assertEqual(tracker.buffered, 1)
        tracker.finish(2)
        self.assertEqual(tracker.buffered, 0)
        self.assertFalse(tracker)

    def test_open_record_bound_rejects_duplicate_begin(self):
        tracker = OpenTransactionRecords()
        tracker.begin(1)
        with self.assertRaisesRegex(CdcProtocolError, "duplicate CDC BEGIN"):
            tracker.begin(1)

    def test_snapshot_continuation_arity(self):
        validate_snapshot_arity([1, 2], ["a", "b"])
        with self.assertRaises(CdcProtocolError):
            validate_snapshot_arity([1], ["a", "b"])

    def test_int8_signed_magnitude_and_datetime_year_to_fraction5(self):
        int8 = ColumnDescriptor("i", "INT8")
        self.assertEqual(decode_value(memoryview(struct.pack(">hII", -1, 7, 0)), int8), (-7, 10))
        self.assertEqual(decode_value(memoryview(b"\0" * 10), int8), (None, 10))
        with self.assertRaises(CdcProtocolError):
            decode_value(memoryview(struct.pack(">hII", 2, 1, 0)), int8)
        snapshot_int8 = ResultColumn("i", 0, 17, 0, 10)
        snapshot_serial8 = ResultColumn("s", 0, 18, 0, 10)
        self.assertEqual(
            _decode_result_value(struct.pack(">hII", -1, 7, 0), snapshot_int8, "utf-8"),
            -7,
        )
        self.assertIsNone(_decode_result_value(b"\0" * 10, snapshot_serial8, "utf-8"))
        temporal = ColumnDescriptor("t", "DATETIME", length=0x000F)
        raw = bytes([0xC7, 20, 24, 1, 2, 3, 4, 5, 12, 34, 50])
        self.assertEqual(
            decode_value(memoryview(raw), temporal),
            (datetime(2024, 1, 2, 3, 4, 5, 123450), 11),
        )
        time_only = ColumnDescriptor("t", "DATETIME", length=0x060A)
        self.assertEqual(
            decode_value(memoryview(bytes([0xC3, 12, 34, 56])), time_only),
            ("12:34:56", 4),
        )
        time_fraction = ColumnDescriptor("t", "DATETIME", length=0x060F)
        self.assertEqual(
            decode_value(memoryview(bytes([0xC2, 33, 11, 31, 77, 30, 0])), time_fraction),
            ("00:33:11.31773", 7),
        )

    def test_datetime_sub_unit_fraction_has_negative_exponent(self):
        # A time whose whole fields AND first fraction group are all zero -- e.g.
        # 00:00:00.00042 in a HOUR TO FRACTION(5) column -- normalizes to a *negative*
        # base-100 exponent (the leading zero groups are stripped, like any DECIMAL).
        # The mantissa [04, 20, 0, 0, 0, 0] with exponent -1 (header 0x80 | (63)) must
        # reconstruct rather than being rejected as "exceeds its qualifier width".
        time_fraction = ColumnDescriptor("t", "DATETIME", length=0x060F)
        self.assertEqual(
            decode_value(memoryview(bytes([0xBF, 4, 20, 0, 0, 0, 0])), time_fraction),
            ("00:00:00.00042", 7),
        )
        # And 00:00:00.00001 -> exponent -2: the fraction "00001" pads to groups
        # [00, 00, 10], whose only significant group (10) sits in the last slot, so the
        # normalized mantissa is [10, ...] at exponent -2 (header 0x80 | 62).
        self.assertEqual(
            decode_value(memoryview(bytes([0xBE, 10, 0, 0, 0, 0, 0])), time_fraction),
            ("00:00:00.00001", 7),
        )

    def test_datetime_precision_beyond_qualifier_is_rejected(self):
        # A sub-unit value against a fraction-less qualifier (HOUR TO SECOND) would need
        # precision the qualifier cannot hold -- reject it clearly rather than silently
        # dropping the significant group.
        hour_to_second = ColumnDescriptor("t", "DATETIME", length=0x060A)
        with self.assertRaisesRegex(CdcProtocolError, "more precision than"):
            decode_value(memoryview(bytes([0xBF, 5, 0, 0])), hour_to_second)

    def test_datetime_exponent_above_qualifier_still_rejected(self):
        # More integer groups than the qualifier admits remains a true overflow.
        hour_to_second = ColumnDescriptor("t", "DATETIME", length=0x060A)
        with self.assertRaisesRegex(CdcProtocolError, "exceeds its qualifier width"):
            decode_value(memoryview(bytes([0xC4, 1, 2, 3])), hour_to_second)

    def test_year_one_datetime_is_utc_aware(self):
        # 0001-01-01 00:00:00.00000 sits adjacent to datetime.min; a naive value
        # overflows PySpark's internal astimezone() on TimestampType conversion, so the
        # decoder attaches UTC (a no-op for astimezone(UTC)) to let it pass through.
        temporal = ColumnDescriptor("t", "DATETIME", length=0x000F)
        raw = bytes([0xC7, 0, 1, 1, 1, 0, 0, 0, 0, 0, 0])
        self.assertEqual(
            decode_value(memoryview(raw), temporal),
            (datetime(1, 1, 1, tzinfo=timezone.utc), 11),
        )
        # A normal year stays a naive wall-clock value (no session-timezone shift).
        normal = bytes([0xC7, 20, 24, 1, 2, 3, 4, 5, 12, 34, 50])
        decoded, _ = decode_value(memoryview(normal), temporal)
        self.assertIsNone(decoded.tzinfo)

    def test_year_9999_datetime_is_utc_aware(self):
        # 9999-12-31, the usual end-of-time sentinel, sits as close to datetime.max: naive,
        # astimezone(UTC) in a zone behind UTC (America/Los_Angeles) raised "year must be in
        # 1..9999, not 10000", failing the read. Tagged UTC as a year-1 value is.
        temporal = ColumnDescriptor("t", "DATETIME", length=0x000F)
        raw = bytes([0xC7, 99, 99, 12, 31, 23, 59, 59, 99, 99, 90])
        self.assertEqual(
            decode_value(memoryview(raw), temporal),
            (datetime(9999, 12, 31, 23, 59, 59, 999990, tzinfo=timezone.utc), 11),
        )

    def test_datetime_partial_qualifiers(self):
        cases = (
            (0x060A, bytes([0xC3, 12, 34, 56]), "12:34:56"),
            (0x0408, bytes([0xC3, 12, 3, 4]), "DAY=12:HOUR=03:MINUTE=04"),
            (0x0002, bytes([0xC3, 20, 24, 1]), "YEAR=2024:MONTH=01"),
            (0x080F, bytes([0xC2, 34, 56, 12, 34, 50]), "MINUTE=34:SECOND=56:FRACTION(5)=12345"),
        )
        for qualifier, raw, expected in cases:
            with self.subTest(qualifier=qualifier):
                self.assertEqual(
                    decode_value(
                        memoryview(raw), ColumnDescriptor("t", "DATETIME", length=qualifier)
                    ),
                    (expected, len(raw)),
                )

    def test_a_datetime_digit_below_an_odd_fraction_is_refused(self):
        # FRACTION(1), (3) and (5) leave the low digit of their last base-100 group unused:
        # one set there was cut, 12:34:56.78 read as 12:34:56.7, where a finer group failed.
        column = ColumnDescriptor("t", "DATETIME", length=0x060B)  # HOUR TO FRACTION(1)
        self.assertEqual(
            decode_value(memoryview(bytes([0xC3, 12, 34, 56, 70])), column), ("12:34:56.7", 5)
        )
        for qualifier, raw in (
            (0x060B, bytes([0xC3, 12, 34, 56, 78])),
            (0x060D, bytes([0xC3, 12, 34, 56, 12, 31])),  # FRACTION(3)
            (0x080F, bytes([0xC2, 34, 56, 12, 34, 51])),  # FRACTION(5)
        ):
            with self.subTest(qualifier=qualifier), self.assertRaisesRegex(
                CdcProtocolError, "more precision than"
            ):
                decode_value(memoryview(raw), ColumnDescriptor("t", "DATETIME", length=qualifier))

    def test_datetime_partial_qualifiers_reject_out_of_range_fields(self):
        cases = (
            (0x060A, bytes([0xC3, 24, 0, 0])),
            (0x080A, bytes([0xC2, 60, 0])),
            (0x0A0A, bytes([0xC1, 60])),
            (0x0204, bytes([0xC2, 13, 1])),
            (0x0404, bytes([0xC1, 32])),
        )
        for qualifier, raw in cases:
            with self.subTest(qualifier=qualifier):
                with self.assertRaisesRegex(CdcProtocolError, "invalid DATETIME field"):
                    decode_value(
                        memoryview(raw),
                        ColumnDescriptor("t", "DATETIME", length=qualifier),
                    )

    def test_partial_month_day_uses_calendar_bounds(self):
        descriptor = ColumnDescriptor("t", "DATETIME", length=0x0204)
        with self.assertRaisesRegex(CdcProtocolError, "calendar fields"):
            decode_value(memoryview(bytes([0xC2, 2, 30])), descriptor)
        self.assertEqual(
            decode_value(memoryview(bytes([0xC2, 2, 29])), descriptor),
            ("MONTH=02:DAY=29", 3),
        )

    def test_ordinary_datetime_uses_extended_id_qualifier(self):
        # SQL result encoded_length is packed storage metadata, not the
        # start/end qualifier. The latter must survive from extended_id.
        column = ResultColumn("t", 0, 10, 0x060A, 0x0603)
        self.assertEqual(
            _decode_result_value(bytes([0xC3, 12, 34, 56]), column, "utf-8"),
            "12:34:56",
        )

    def test_live_ordinary_datetime_uses_encoded_length_qualifier_fallback(self):
        column = ResultColumn("updated_at", 0, 266, 0, 0x130F)
        raw = bytes([0xC7, 20, 26, 7, 19, 12, 34, 56, 12, 34, 50])
        self.assertEqual(
            _decode_result_value(raw, column, "utf-8"),
            datetime(2026, 7, 19, 12, 34, 56, 123450),
        )

    def test_native_boolean_and_bigint_result_ids(self):
        boolean = ResultColumn("enabled", 0, 45, 0, 1)
        bigint = ResultColumn("count", 0, 52, 0, 8)
        bigserial = ResultColumn("serial", 0, 53, 0, 8)
        self.assertTrue(_decode_result_value(b"\x01", boolean, "utf-8"))
        self.assertEqual(_decode_result_value(struct.pack(">q", 1 << 40), bigint, "utf-8"), 1 << 40)
        self.assertEqual(_decode_result_value(struct.pack(">q", 123), bigserial, "utf-8"), 123)

    def test_char_result_decodes_with_client_locale_codeset(self):
        # A CHAR value the server transmitted in the client's Latin-1 codeset must
        # decode with that codeset, not be forced through UTF-8.
        latin1 = "café".encode("iso8859-1")
        column = ResultColumn("owner", 0, 0, 0, len(latin1))
        self.assertEqual(_decode_result_value(latin1, column, "iso8859-1"), "café")

    def test_char_result_codeset_mismatch_raises_actionable_error(self):
        # A lone 0xE9 ('é' in Latin-1) is not valid UTF-8. Decoding it as UTF-8
        # must raise a diagnostic that points at DB_LOCALE, the codeset text is decoded
        # in, rather than a bare UnicodeDecodeError.
        column = ResultColumn("owner", 0, 0, 0, 4)
        with self.assertRaisesRegex(SqliProtocolError, "the codeset of DB_LOCALE"):
            _decode_result_value(b"caf\xe9", column, "utf-8")

    def test_ordinary_boolean_null_and_marker_validation(self):
        one_byte = ResultColumn("enabled", 0, 45, 0, 1)
        two_byte = ResultColumn("enabled", 0, 45, 0, 2)
        self.assertIsNone(_decode_result_value(b"\xff", one_byte, "utf-8"))
        self.assertIsNone(_decode_result_value(b"\x00\xff", two_byte, "utf-8"))
        # A null flag first, as a change record has: 01 00 read as False, the stream's NULL.
        self.assertIsNone(_decode_result_value(b"\x01\x00", two_byte, "utf-8"))
        self.assertIs(_decode_result_value(b"\x00\x01", two_byte, "utf-8"), True)
        self.assertIs(_decode_result_value(b"\x00\x00", two_byte, "utf-8"), False)
        for data in (b"\xff\x01", b"\x00\x00\x01"):
            with self.subTest(data=data), self.assertRaises(SqliProtocolError):
                _decode_result_value(data, two_byte, "utf-8")
        self.assertIs(_decode_result_value(b"t", one_byte, "utf-8", True), True)
        self.assertIs(_decode_result_value(b"f", one_byte, "utf-8", True), False)
        with self.assertRaisesRegex(SqliProtocolError, "invalid BOOLEAN"):
            _decode_result_value(b"\x02", one_byte, "utf-8")
        enveloped = ResultColumn("enabled", 0, 45, 0, 1)
        self.assertTrue(
            _decode_result_value(b"\x00" + struct.pack(">i", 1) + b"\x01", enveloped, "utf-8")
        )
        self.assertIsNone(_decode_result_value(b"\x01" + struct.pack(">i", 0), enveloped, "utf-8"))
        with self.assertRaises(SqliDescriptorNotImplemented):
            _decode_result_value(
                b"\x00" + struct.pack(">i", 1) + b"\x01",
                ResultColumn("collection", 0, 23, 0, 1),
                "utf-8",
            )

    def test_ordinary_char_strips_only_space_padding(self):
        column = ResultColumn("value", 0, 0, 0, 4)
        self.assertEqual(_decode_result_value(b"a\t  ", column, "utf-8"), "a\t")

    def test_snapshot_and_cdc_char_use_the_same_padding_normalization(self):
        column = ColumnDescriptor("value", "CHAR", length=4)
        self.assertEqual(decode_value(memoryview(b"a   "), column), ("a", 4))

    def test_nchar_decodes_as_char_on_both_paths(self):
        # NCHAR differs from CHAR only in collating by locale: it is fixed width and blank
        # padded in the database code set on the SQLI wire (type 15) and in CDC images.
        result = ResultColumn("value", 0, 15, 0, 5)
        self.assertEqual(_fixed_result_size(result), 5)
        self.assertEqual(_decode_result_value(b"ab   ", result, "utf-8"), "ab")
        column = ColumnDescriptor("value", "NCHAR", length=5)
        self.assertEqual(decode_value(memoryview(b"ab   "), column), ("ab", 5))

    def test_ordinary_varchar_null_sentinel(self):
        for type_code in (13, 16):
            with self.subTest(type_code=type_code):
                column = ResultColumn("value", 0, type_code, 0, 20)
                self.assertIsNone(_decode_result_value(b"\x01\x00", column, "utf-8"))

    def test_ordinary_lvarchar_value_null_and_validation(self):
        column = ResultColumn("value", 0, 43, 0, 100)
        self.assertEqual(
            _decode_result_value(b"\x00" + struct.pack(">i", 5) + b"hello", column, "utf-8"),
            "hello",
        )
        self.assertIsNone(_decode_result_value(b"\x01" + struct.pack(">i", 0), column, "utf-8"))
        with self.assertRaisesRegex(SqliProtocolError, "length"):
            _decode_result_value(b"\x00" + struct.pack(">i", 4) + b"short", column, "utf-8")


# (qualifier, packed bytes, Informix's text) read from a live Informix 14.10 table: the
# bytes from the SQLI snapshot and CDC decoders alike, the text from CAST(... AS
# VARCHAR) with its padding trimmed.
_LIVE_INTERVALS = (
    (0x0602, "c6010200", "1-02"),  # YEAR TO MONTH
    (0x0602, "39626200", "-1-02"),
    (0x0802, "c80c22380b", "123456-11"),  # YEAR(6) TO MONTH
    (0x0322, "c60117", "123"),  # MONTH(3) TO MONTH
    (0x0322, "3a5f00", "-5"),
    (0x084A, "c402000001", "2 00:00:01"),  # DAY TO SECOND
    (0x084A, "3b62616060", "-1 02:03:04"),
    (0x0C4D, "3b57565554622800", "-12 13:14:15.016"),  # DAY(3) TO FRACTION(3)
    (0x0C4D, "405a000000000000", "-0 00:00:00.001"),
    (0x0468, "c30a1e", "10:30"),  # HOUR TO MINUTE
    (0x0468, "3d6300", "-0:01"),
    (0x078A, "c401172d38", "12345:56"),  # MINUTE(5) TO SECOND
    (0x0BAF, "c30c22380c2232", "123456.12345"),  # SECOND(6) TO FRACTION(5)
    (0x0BAF, "415a0000000000", "-0.00001"),
    (0x144F, "c801172d4359173b3b63635a", "123456789 23:59:59.99999"),  # DAY(9) TO FRACTION(5)
    (0x144F, "3b6300000000000000000000", "-1 00:00:00.00000"),
    (0x0346, "c40506", "5 06"),  # DAY(1) TO HOUR
    (0x0346, "3b5a4d", "-9 23"),
    (0x086B, "c401172d3b5a", "123:45:59.9"),  # HOUR(3) TO FRACTION(1)
    (0x086B, "3f5a00000000", "-0:00:00.1"),
    (0x0100, "c607", "7"),  # YEAR(1) TO YEAR
    (0x0100, "395d", "-7"),
    (0x0602, "80000000", "0-00"),
    (0x01CB, "c032", ".5"),  # FRACTION TO FRACTION(1)
    (0x01CB, "3f32", "-.5"),
    (0x01CB, "8000", ".0"),
    (0x03CD, "c0013c", ".016"),  # FRACTION TO FRACTION(3)
    (0x03CD, "3f6228", "-.016"),
    (0x03CD, "c00100", ".010"),
    (0x03CD, "000000", None),
    (0x05CF, "c0011728", ".01234"),  # FRACTION TO FRACTION(5)
    (0x05CF, "3f624c3c", "-.01234"),
    (0x05CF, "c063635a", ".99999"),
    (0x05CF, "80000000", ".00000"),
    (0x0C4D, "8000000000000000", "0 00:00:00.000"),
    (0x0602, "00000000", None),
    (0x144F, "000000000000000000000000", None),
)


class IntervalTests(unittest.TestCase):
    """INTERVAL decodes to Informix's own literal text on the CDC and SQLI paths."""

    def test_live_intervals_decode_to_informix_text(self):
        for qualifier, packed, expected in _LIVE_INTERVALS:
            with self.subTest(qualifier=hex(qualifier), packed=packed):
                raw = bytes.fromhex(packed)
                self.assertEqual(decode_interval(memoryview(raw), qualifier), (expected, len(raw)))
                column = ColumnDescriptor("i", "INTERVAL", length=qualifier)
                decoded = decode_value(memoryview(raw + b"\xff"), column)
                self.assertEqual(decoded, (expected, len(raw)))
                result = ResultColumn("i", 0, 14, 0, qualifier)
                self.assertEqual(_fixed_result_size(result), len(raw))
                self.assertEqual(_decode_result_value(raw, result, "utf-8"), expected)

    def test_interval_layouts(self):
        self.assertEqual(interval_layout(0x0C4D), ((4, 6, 8, 10), 3, 3))
        self.assertEqual(interval_layout(0x0602), ((0, 2), 4, 0))
        self.assertEqual(interval_layout(0x0100), ((0,), 1, 0))
        self.assertEqual(interval_layout(0x01CB), ((), 0, 1))  # FRACTION TO FRACTION(1)
        self.assertEqual(interval_layout(0x05CF), ((), 0, 5))
        for qualifier in (0x0624, 0x03BD, 0x02CB, 0x01CA, 0x0202, 0x0C02, 0x0420, 0x0642):
            # MONTH TO DAY mixes classes; FRACTION never starts at code 11; FRACTION TO
            # FRACTION(1) with two digits, or ending at SECOND; too few digits for YEAR TO
            # MONTH; a ten-digit leading field; MONTH TO YEAR and DAY TO MONTH run backwards.
            with self.subTest(hex(qualifier)):
                self.assertIsNone(interval_layout(qualifier))
        with self.assertRaises(CdcProtocolError):
            decode_interval(memoryview(b"\x00\x00"), 0x0624)

    def test_corrupt_intervals_are_rejected(self):
        for qualifier, packed, message in (
            (0x0468, "c30a3c", "field 8 holds 60"),  # HOUR TO MINUTE, minute 60
            (0x0602, "c6010c00", "field 2 holds 12"),  # YEAR TO MONTH, month 12
            (0x0468, "c20a1e", "below its last field"),  # seconds in HOUR TO MINUTE
            (0x0346, "c50100", "exceeds 1 digits"),  # DAY(1) TO HOUR, 100 days
            (0x03CD, "c1013c", "above its fraction"),  # FRACTION TO FRACTION(3), 1.016
            # SECOND(4) TO SECOND holding 12.60: rounded, it read as 13.
            (0x04AA, "c10c3c", "below its fraction"),
            (0x01CB, "c033", "below its fraction"),  # FRACTION TO FRACTION(1), .51
        ):
            with self.subTest(packed):
                raw = bytes.fromhex(packed)
                with self.assertRaisesRegex(CdcProtocolError, message):
                    decode_interval(memoryview(raw), qualifier)


class LoDataTests(unittest.TestCase):
    def test_verified_read_body(self):
        self.assertEqual(
            encode_lodata_read(9, 32000), struct.pack(">hhhih", 97, 0, 9, 32000, 32000)
        )


class SqliPacketTests(unittest.TestCase):
    def test_unbounded_execute_skips_decoded_byte_accounting(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        output = io.BytesIO()

        with (
            patch.object(client, "_require_open", return_value=(io.BytesIO(), output)),
            patch.object(client, "_read_query_group", return_value=(None, [], False)),
            patch(
                "databricks.labs.community_connector.sources.informix.sqli._retained_size",
                side_effect=AssertionError("must not account"),
            ),
        ):
            self.assertEqual(client.execute("SELECT 1 FROM systables"), [])

    def test_a_result_past_its_byte_bound_is_not_retried_by_a_reconnect(self):
        # snapshot.max.bytes and metadata.max.bytes bound a statement's result. Taken for a
        # broken stream, the overflow reconnected and ran the same statement again, five
        # times with backoff, outgrowing the bound each time.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        with (
            patch.object(client, "_require_open", return_value=(io.BytesIO(), io.BytesIO())),
            patch.object(
                client, "_read_query_group", return_value=(None, [{"v": "x" * 1000}], False)
            ),
            self.assertRaisesRegex(_sqli.SqliProtocolError, "max_result_bytes=10") as raised,
        ):
            client.execute("SELECT v FROM t", max_result_bytes=10)
        self.assertIsInstance(raised.exception, _sqli.SqliResultLimitExceeded)
        self.assertFalse(_sqli.reconnectable_error(raised.exception))

    def test_a_sqli_socket_keeps_its_connection_alive_to_a_silent_peer(self):
        # A path that drops packets without a reset left a CDC read blocked for its whole
        # socket timeout, which grows to cdc.timeout for each record a read waits for.
        raw = Mock()
        raw.makefile.side_effect = OSError("stop after the socket options")
        client = InformixSqliClient("host", 9088, "db", "user", "password", tls=False)
        with (
            patch("socket.create_connection", return_value=raw),
            self.assertRaisesRegex(OSError, "stop after the socket options"),
        ):
            client._connect_once("host", 9088, "server", time.monotonic() + 30)
        options = {call.args for call in raw.setsockopt.call_args_list}
        self.assertIn((socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1), options)
        idle = getattr(socket, "TCP_KEEPIDLE", None) or getattr(socket, "TCP_KEEPALIVE")
        self.assertIn((socket.IPPROTO_TCP, idle, 15), options)
        raw.close.assert_called_once_with()

    def test_a_page_consumer_failure_is_its_own_and_spares_a_released_session(self):
        # A page consumer stages to the Volume or the Files API. Its TimeoutError or
        # ConnectionResetError was raised as a lost SQLI connection, and one on the last
        # page, after the statement was released, poisoned a sound session.
        description = types.SimpleNamespace(statement_id=1)
        for failing, poisoned in ((0, True), (1, False)):
            with self.subTest(failing=failing):
                client = InformixSqliClient("host", 9088, "db", "user", "password")
                client.state = ConnectionState.DATABASE_OPEN
                pages = []

                def consumer(page, failing=failing, pages=pages):
                    pages.append(page)
                    if len(pages) == failing + 1:
                        raise ConnectionResetError("Files API reset the connection")

                with (
                    patch.object(
                        client, "_require_open", return_value=(io.BytesIO(), io.BytesIO())
                    ),
                    patch.object(client, "_variable_tuples", return_value=False),
                    patch.object(
                        client,
                        "_read_query_group",
                        side_effect=[
                            (description, [], False),
                            (None, [{"v": 1}, {"v": 2}, {"v": 3}], True),
                            (None, [], True),
                            (None, [], True),
                        ],
                    ),
                    patch.object(client, "close"),
                    self.assertRaises(ConnectionResetError) as raised,
                ):
                    client.execute_pages("SELECT v FROM t", (), 2, consumer)
                self.assertNotIsInstance(raised.exception, _sqli.SqliTransportError)
                self.assertEqual(client.state == ConnectionState.POISONED, poisoned)

    def test_text_after_login_goes_both_ways_in_the_database_codeset(self):
        # Informix converts no text between the client's locale and the database's (probed
        # on 14.10): a Latin-1 database's text arrives as Latin-1 bytes whatever
        # CLIENT_LOCALE says, and a statement's text is stored as sent. So statements go
        # out, and results are decoded, in DB_LOCALE's codeset; the login keeps the
        # client's.
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "password",
            db_locale="en_US.819",
            client_locale="en_US.utf8",
        )
        self.assertEqual(codecs.lookup(client._text_encoding).name, "iso8859-1")
        self.assertEqual(codecs.lookup(client._encoding).name, "utf-8")
        output = io.BytesIO()
        with (
            patch.object(client, "_require_open", return_value=(io.BytesIO(), output)),
            patch.object(client, "_read_status_group"),
        ):
            client.execute_command("INSERT INTO t VALUES ('é')")
        self.assertIn("'é'".encode("latin-1"), output.getvalue())
        self.assertNotIn("é".encode("utf-8"), output.getvalue())
        column = ResultColumn("v", 0, 0, 0, 4)
        self.assertEqual(
            _sqli._decode_result_value(b"\xe9   ", column, client._text_encoding, False, "keep"),
            "é",
        )

    def test_a_string_literal_is_bounded_as_it_is_sent(self):
        # In the database codeset, quotes doubled: in UTF-8 a Latin-1 database's accented
        # value counted twice its size, and a value of quotes half of it.
        accented = "é" * 20000
        self.assertTrue(
            _sqli._connector_sql("SELECT ?", (accented,), "iso8859-1").startswith("SELECT 'é")
        )
        with self.assertRaises(ValueError):
            _sqli._connector_sql("SELECT ?", (accented,), "utf-8")
        with self.assertRaises(ValueError):
            _sqli._connector_sql("SELECT ?", ("'" * 20000,), "iso8859-1")

    def test_the_login_survives_a_host_name_or_directory_it_cannot_spell(self):
        with (
            patch("os.getcwd", side_effect=FileNotFoundError("gone")),
            patch("socket.gethostname", return_value="hôte-€"),
        ):
            packet = _sqli.encode_normal_auth_request(
                "user", "secret", "server", "db", {}, encoding="iso8859-1"
            )
        self.assertIn("hôte-?".encode("latin-1"), packet)

    def test_execute_routes_non_row_statements_to_command_path(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        with patch.object(client, "execute_command") as execute_command:
            self.assertEqual(client.execute("UPDATE app.orders SET state = ?", ("done",)), [])

        execute_command.assert_called_once_with("UPDATE app.orders SET state = 'done'")

    def test_execute_routes_commented_non_row_statements_to_command_path(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        with patch.object(client, "execute_command") as execute_command:
            client.execute("/* mutation */\n-- owned SQL\nUPDATE t SET value = ?", (1,))
        execute_command.assert_called_once_with(
            "/* mutation */\n-- owned SQL\nUPDATE t SET value = 1"
        )

    def test_a_null_char_in_a_change_record_is_a_null_under_every_null_byte_mode(self):
        # As a live server sent them: 00 20 20 20 for a NULL CHAR(4), spaces for an empty
        # one, the text padded with spaces otherwise.
        column = ColumnDescriptor("nc", "CHAR", 4)
        for mode in ("null", "empty", "keep"):
            self.assertEqual(
                decode_value(memoryview(bytes.fromhex("00202020")), column, null_byte=mode),
                (None, 4),
            )
            self.assertEqual(
                decode_value(memoryview(bytes.fromhex("20202020")), column, null_byte=mode), ("", 4)
            )
            self.assertEqual(
                decode_value(memoryview(bytes.fromhex("78202020")), column, null_byte=mode),
                ("x", 4),
            )

    def test_a_padded_varchar_is_read_by_its_length_byte(self):
        # What a live server sent for a VARCHAR(10) with IFX_PAD_VARCHAR on: a slot of one
        # length byte and ten more, the value followed by spaces. A NULL is length 1 and
        # a NUL; an empty value is length 0. Read as ten bytes of text, the value came
        # back with its length byte in front and without its last character.
        column = ResultColumn("v", 0, 13, 0, 10)
        for frame, value in (
            ("0100000000000000000000", None),
            ("0020202020202020202020", ""),
            ("0261622020202020202020", "ab"),
            ("0361622020202020202020", "ab "),
            ("0a30313233343536373839", "0123456789"),
        ):
            self.assertEqual(
                _decode_result_value(bytes.fromhex(frame), column, "utf-8", True, "null"), value
            )

    def test_pad_varchar_asks_the_server_to_pad(self):
        # The fixed layout padVarchar reads is sent only to a session that asks for it.
        import databricks.labs.community_connector.sources.informix.sqli as sqli_module

        source = inspect.getsource(sqli_module.InformixSqliClient)
        self.assertIn('properties["IFX_PAD_VARCHAR"] = "1"', source)

    def test_a_null_char_is_a_null_under_every_null_byte_mode(self):
        # Informix sends a NULL CHAR as a NUL followed by spaces (probed live: 00 20 20
        # ... for CHAR(8)) and an empty one as spaces. Left to the NUL sanitizer, the NULL
        # was one only under string.null.byte=null: an empty string under "empty" and a
        # lone NUL under "keep".
        column = ResultColumn("client", 0, 0, 0, 8)
        for mode in ("null", "empty", "keep"):
            self.assertIsNone(
                _decode_result_value(b"\x00" + b" " * 7, column, "utf-8", null_byte=mode)
            )
            self.assertEqual(_decode_result_value(b" " * 8, column, "utf-8", null_byte=mode), "")
            self.assertEqual(
                _decode_result_value(b"C0000001", column, "utf-8", null_byte=mode), "C0000001"
            )

    def test_connector_sql_renders_a_decimal_within_informixs_32_digits(self):
        # A DECIMAL(p) with no scale decodes with the zeros of its unused digits: 0 would
        # be 164 characters long. The literal is the number without them.
        for value, literal in (
            ("0E-134", "0"),
            ("-0.0", "0"),
            ("1." + "0" * 32, "1"),
            ("12345678901234567890123456789012", "12345678901234567890123456789012"),
            ("1E+120", "1E+120"),
            ("-2.50", "-2.5"),
        ):
            self.assertEqual(
                _connector_sql("SELECT 1 FROM t WHERE k > ?", (Decimal(value),)),
                f"SELECT 1 FROM t WHERE k > {literal}",
            )

    def test_connector_sql_pads_the_year_of_a_datetime(self):
        # strftime's %Y leaves a year below 1000 unpadded on Linux.
        self.assertEqual(
            _connector_sql("SELECT 1 FROM t WHERE t > ?", (datetime(1, 1, 1, 2, 3, 4, 500000),)),
            "SELECT 1 FROM t WHERE t > DATETIME(0001-01-01 02:03:04.50000) YEAR TO FRACTION(5)",
        )

    def test_an_abrupt_close_shuts_the_socket_down_first_and_writes_nothing(self):
        # Closing under an operation another thread still has in flight (a lost
        # connection-slot lease). That reader holds the buffered stream's lock while it
        # waits on the socket, so closing the stream first would wait out its timeout;
        # shutting the socket down ends the read at once. And no goodbye is written into
        # the middle of its statement.
        calls = []

        class Stream:
            def __init__(self, name):
                self.name = name

            def write(self, data):
                calls.append((self.name, "write"))

            def flush(self):
                calls.append((self.name, "flush"))

            def close(self):
                calls.append((self.name, "close"))

        class Socket:
            def shutdown(self, how):
                calls.append(("socket", "shutdown"))

            def close(self):
                calls.append(("socket", "close"))

        for abrupt, expected in (
            (
                True,
                [("socket", "shutdown"), ("in", "close"), ("out", "close"), ("socket", "close")],
            ),
            (
                False,
                [
                    ("out", "write"),
                    ("out", "flush"),
                    ("in", "close"),
                    ("out", "close"),
                    ("socket", "close"),
                ],
            ),
        ):
            calls.clear()
            client = InformixSqliClient("host", 9088, "db", "user", "password")
            client._input, client._output, client._socket = Stream("in"), Stream("out"), Socket()
            client.state = ConnectionState.DATABASE_OPEN
            client.close(abrupt=abrupt)
            self.assertEqual(calls, expected)
            self.assertEqual(client.state, ConnectionState.CLOSED)

    def test_a_stream_that_refuses_to_close_leaves_the_socket_closed_still(self):
        # A buffered stream another thread is still in can refuse a close with a
        # ValueError or a RuntimeError: out of close(), the socket was never closed.
        for refusal in (ValueError("I/O operation on closed file"), RuntimeError("reentrant")):
            with self.subTest(type(refusal).__name__):
                stream, sock = Mock(), Mock()
                stream.close.side_effect = refusal
                client = InformixSqliClient("host", 9088, "db", "user", "password")
                client._input, client._output, client._socket = stream, Mock(), sock
                client.state = ConnectionState.DATABASE_OPEN
                client.close(abrupt=True)
                sock.close.assert_called_once_with()
                self.assertIsNone(client._socket)
                self.assertEqual(client.state, ConnectionState.CLOSED)

    def test_connector_sql_renders_a_boolean_as_its_informix_literal(self):
        # Informix has no cast from an integer to a BOOLEAN: its literals are 't' and 'f'.
        self.assertEqual(
            _connector_sql("SELECT * FROM t WHERE a = ? AND b = ? AND n = ?", (True, False, 1)),
            "SELECT * FROM t WHERE a = 't' AND b = 'f' AND n = 1",
        )

    def test_connector_sql_ignores_question_marks_in_literals_and_comments(self):
        sql = "SELECT '?' AS literal /* ? */ FROM t -- ?\nWHERE id = ?"
        self.assertEqual(
            _connector_sql(sql, (7,)),
            "SELECT '?' AS literal /* ? */ FROM t -- ?\nWHERE id = 7",
        )
        self.assertEqual(_statement_keyword("/* note */ -- note\n UPDATE t SET x=1"), "UPDATE")

    def test_connector_sql_renders_date_and_datetime_pagination_values(self):
        self.assertEqual(
            _connector_sql(
                "SELECT * FROM t WHERE d > ? AND ts > ?",
                (date(2026, 7, 24), datetime(2026, 7, 24, 1, 2, 3, 123450)),
            ),
            "SELECT * FROM t WHERE d > MDY(7,24,2026) AND ts > "
            "DATETIME(2026-07-24 01:02:03.12345) YEAR TO FRACTION(5)",
        )
        # A decoded year-1 DATETIME carries UTC, so that Spark can take it: as a key
        # bound it is its wall clock. Any other zone is not the connector's.
        self.assertEqual(
            _connector_sql(
                "SELECT * FROM t WHERE ts > ?", (datetime(1, 1, 1, tzinfo=timezone.utc),)
            ),
            "SELECT * FROM t WHERE ts > DATETIME(0001-01-01 00:00:00.00000) YEAR TO FRACTION(5)",
        )
        with self.assertRaisesRegex(ValueError, "timezone-free"):
            _connector_sql(
                "SELECT * FROM t WHERE ts > ?",
                (datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=10))),),
            )

        self.assertEqual(
            _connector_sql(
                "SELECT * FROM t WHERE t > ?",
                (InformixDatetimeLiteral("13:03:36.93100", 0x060F),),
            ),
            "SELECT * FROM t WHERE t > " "DATETIME(13:03:36.93100) HOUR TO FRACTION(5)",
        )

    def test_connector_sql_renders_bounded_finite_decimal_pagination_values(self):
        self.assertEqual(
            _connector_sql(
                "SELECT * FROM t WHERE amount > ?",
                (Decimal("123.4500"),),
            ),
            "SELECT * FROM t WHERE amount > 123.45",
        )
        with self.assertRaisesRegex(ValueError, "must be finite"):
            _connector_sql("SELECT * FROM t WHERE amount > ?", (Decimal("NaN"),))

    def test_non_row_command_uses_sq_command_execute_release_path(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        output = io.BytesIO()
        transcript = (
            struct.pack(">hhhh", 99, 1, 2, 1)
            + struct.pack(">hhiii", 15, 0, 0, 0, 0)
            + struct.pack(">h", 12)
        )
        client._input = io.BytesIO(transcript)

        with patch.object(client, "_require_open", return_value=(client._input, output)):
            client.execute_command("BEGIN WORK")

        self.assertEqual(
            output.getvalue(),
            encode_simple_command("BEGIN WORK", "utf-8", long_sql_length=False),
        )
        self.assertEqual(client._input.tell(), len(transcript))

    def test_a_command_after_a_query_leaves_the_columns_it_changed(self):
        # Reset by every statement, the COMMIT WORK ending a read cleared them before the
        # caller could check the rows' keys (see _ScanReads); a query's own rows reset them.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.state = _sqli.ConnectionState.DATABASE_OPEN
        client._output = io.BytesIO()
        client._input = io.BytesIO(
            struct.pack(">hhhh", 99, 1, 2, 1) + struct.pack(">hhiii", 15, 0, 0, 0, 0)
            + struct.pack(">h", 12)
        )
        client.altered = {"value"}
        client.execute_command("COMMIT WORK")
        self.assertEqual(client.altered, {"value"})
        client._input = io.BytesIO(struct.pack(">h", SQ_EOT))
        client._read_query_group(None)
        self.assertEqual(client.altered, set())

    def test_a_statement_error_is_not_retried_as_a_lost_connection(self):
        # An SQ_ERR was a bare SqliProtocolError, which the reconnect loops took for a lost
        # connection: a missing table or a filter's syntax error was reconnected and failed
        # again before the read did. A locked row's is still retried on a new session.
        # Nor a locale the database does not match or the server cannot load, or a user or
        # password it does not know: each was reconnected through every backoff.
        for code, retried in (
            (-206, False),
            (-201, False),
            (-272, False),
            (-23197, False),
            (-23101, False),
            (-951, False),
            (-952, False),
            (-244, True),
        ):
            with self.subTest(code=code):
                error = _sqli._sql_error((code, -111, 7, "text"))
                self.assertIsInstance(error, _sqli.SqliProtocolError)
                self.assertEqual(str(error), f"Informix SQL error {code}/-111 at 7: text")
                self.assertEqual(_sqli.reconnectable_error(error), retried)

    def test_a_closed_session_has_no_transaction_left_to_commit(self):
        # Closing it, a reset or a poisoning included, ends its transaction on the server:
        # still marked uncommitted, the bridge's COMMIT WORK failed on the closed client.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.uncommitted = True
        client.close()
        self.assertFalse(client.uncommitted)

    def test_the_client_knows_whether_a_statement_is_uncommitted(self):
        # In an ANSI database each statement opens a transaction, which the bridge ends
        # after its operations (see _end_ansi_transaction); SET and BEGIN open none here.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.state = _sqli.ConnectionState.DATABASE_OPEN
        done = (
            struct.pack(">hhhh", 99, 1, 2, 1) + struct.pack(">hhiii", 15, 0, 0, 0, 0)
            + struct.pack(">h", 12)
        )
        for sql, uncommitted in (
            ("SET ISOLATION TO COMMITTED READ", False),
            ("EXECUTE PROCEDURE ifx_allow_newline('t')", True),
            ("SET ISOLATION TO REPEATABLE READ", True),
            ("COMMIT WORK", False),
        ):
            client._output, client._input = io.BytesIO(), io.BytesIO(done)
            client.execute_command(sql)
            self.assertEqual(client.uncommitted, uncommitted, sql)
        client._input = io.BytesIO(struct.pack(">h", SQ_EOT))
        client._read_query_group(None)
        self.assertTrue(client.uncommitted)

    def test_non_row_command_consumes_zero_column_description(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        output = io.BytesIO()
        transcript = (
            struct.pack(">hhhihhi", 8, 0, 7, 0, 0, 0, 0)
            + struct.pack(">hhiii", 15, 0, 0, 0, 0)
            + struct.pack(">h", 12)
        )
        client._input = io.BytesIO(transcript)

        with patch.object(client, "_require_open", return_value=(client._input, output)):
            client.execute_command("SET ISOLATION TO REPEATABLE READ")

        self.assertEqual(client._input.tell(), len(transcript))

    def test_an_operation_interrupted_by_a_base_exception_poisons_the_client(self):
        # Only an Exception poisoned it: a KeyboardInterrupt or an async exception mid-reply
        # left the client open with the reply's unread bytes, and the next statement read
        # them, or a failed connect kept its socket open.
        class Interrupting(io.BytesIO):
            def read(self, *args):
                raise KeyboardInterrupt

        calls = {
            "execute": lambda client: client.execute("SELECT value FROM t"),
            "execute_command": lambda client: client.execute_command("COMMIT WORK"),
            "read_lodata": lambda client: client.read_lodata(1, 10),
            "connect": lambda client: client.connect(),
        }
        for name, call in calls.items():
            with self.subTest(operation=name):
                client = InformixSqliClient(
                    "host", 9088, "db", "user", "password", server_name="informix"
                )
                with (
                    patch.object(
                        client, "_require_open", return_value=(Interrupting(), io.BytesIO())
                    ),
                    patch.object(client, "_read_query_group", side_effect=KeyboardInterrupt),
                    patch.object(client, "_read_status_group", side_effect=KeyboardInterrupt),
                    patch.object(client, "_connect_once", side_effect=KeyboardInterrupt),
                    patch.object(client, "_poison") as poison,
                    self.assertRaises(KeyboardInterrupt),
                ):
                    call(client)
                poison.assert_called_once()

    def test_a_connection_lost_mid_operation_is_a_transport_error(self):
        # A reset, a close without TLS close_notify, or a read timeout raises an OSError
        # from the socket, not the truncated-stream error a clean end gives: the readers'
        # reconnect loops, which catch SqliProtocolError, let it fail the read. It is a
        # transport error now, with the socket's error as its cause.
        import ssl

        for lost in (
            ConnectionResetError(104, "Connection reset by peer"),
            ssl.SSLEOFError(8, "EOF occurred in violation of protocol"),
            TimeoutError("The read operation timed out"),
        ):
            with self.subTest(lost=type(lost).__name__):
                client = InformixSqliClient("host", 9088, "db", "user", "password")
                with (
                    patch.object(
                        client, "_require_open", return_value=(io.BytesIO(), io.BytesIO())
                    ),
                    patch.object(client, "_read_query_group", side_effect=lost),
                    patch.object(client, "_poison") as poison,
                    self.assertRaises(SqliTransportError) as raised,
                ):
                    client.execute("SELECT value FROM t")
                self.assertIs(raised.exception.__cause__, lost)
                poison.assert_called_once()
        # Anything else is raised as it was.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        with (
            patch.object(client, "_require_open", return_value=(io.BytesIO(), io.BytesIO())),
            patch.object(client, "_read_query_group", side_effect=ValueError("bad")),
            patch.object(client, "_poison"),
            self.assertRaises(ValueError),
        ):
            client.execute("SELECT value FROM t")

    def test_execute_enforces_incremental_decoded_result_byte_bound(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        description = ResultDescription(2, 7, 4, (ResultColumn("value", 0, 2, 0, 4),))
        responses = (
            (description, [], False),
            (description, [{"value": 1}], True),
        )
        output = io.BytesIO()

        with (
            patch.object(client, "_require_open", return_value=(io.BytesIO(), output)),
            patch.object(client, "_read_query_group", side_effect=responses),
            patch.object(client, "_poison"),
            self.assertRaisesRegex(SqliProtocolError, "max_result_bytes=1"),
        ):
            client.execute("SELECT value FROM t", max_result_bytes=1)

    def test_a_fetch_reply_with_no_row_and_no_end_fails_rather_than_fetching_forever(self):
        # Each reply that carried neither a tuple nor the cursor's end sent another fetch,
        # for good, with the client's lock, the operation's and a slot held.
        description = ResultDescription(2, 7, 4, (ResultColumn("value", 0, 2, 0, 4),))
        replies = []

        def empty(_description):
            replies.append(True)
            if len(replies) > 50:
                raise AssertionError("still fetching")
            return description, [], False

        for name, call in (
            ("execute", lambda client: client.execute("SELECT value FROM t")),
            (
                "execute_pages",
                lambda client: client.execute_pages("SELECT value FROM t", (), 10, lambda _: None),
            ),
        ):
            with self.subTest(name):
                replies.clear()
                client = InformixSqliClient("host", 9088, "db", "user", "password")
                streams = (io.BytesIO(), io.BytesIO())
                with (
                    patch.object(client, "_require_open", return_value=streams),
                    patch.object(client, "_read_query_group", side_effect=empty),
                    patch.object(client, "_poison"),
                    self.assertRaisesRegex(SqliProtocolError, "neither a row nor"),
                ):
                    call(client)
                self.assertLess(len(replies), 5)

    def test_login_deadline_reader_recomputes_remaining_time_per_read(self):
        connection = Mock()
        reader = _DeadlineReader(io.BytesIO(b"ab"), connection, deadline=10.0, maximum=30.0)

        with patch(
            "databricks.labs.community_connector.sources.informix.sqli.time.monotonic",
            side_effect=(2.0, 7.0),
        ):
            self.assertEqual(reader.read(1), b"a")
            self.assertEqual(reader.read(1), b"b")

        self.assertEqual(connection.settimeout.call_args_list[0].args, (8.0,))
        self.assertEqual(connection.settimeout.call_args_list[1].args, (3.0,))
        reader.finish()
        self.assertEqual(connection.settimeout.call_args.args, (30.0,))

    def test_close_sends_graceful_sqli_exit_for_open_database(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        output = Mock()
        client._input = Mock()
        client._output = output
        client.state = ConnectionState.DATABASE_OPEN

        client.close()

        output.write.assert_called_once_with(struct.pack(">hh", SQ_EXIT, SQ_EOT))
        output.flush.assert_called_once_with()
        self.assertEqual(client.state, ConnectionState.CLOSED)

    def test_a_poisoned_client_shuts_its_socket_without_a_goodbye(self):
        # A client is poisoned when a call failed or timed out: the goodbye then went to a
        # socket that had just failed, and a full send buffer held the close for up to two
        # socket timeouts, under the client's locks and with its connection slot.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        output, sock = Mock(), Mock()
        client._input, client._output, client._socket = Mock(), output, sock
        client.state = ConnectionState.DATABASE_OPEN

        client._poison()

        output.write.assert_not_called()
        output.flush.assert_not_called()
        sock.shutdown.assert_called_once()
        self.assertEqual(client.state, ConnectionState.POISONED)

    def test_close_preserves_poisoned_state(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.state = ConnectionState.POISONED

        client.close()

        self.assertEqual(client.state, ConnectionState.POISONED)

    def test_login_deadline_reader_fails_after_absolute_deadline(self):
        reader = _DeadlineReader(io.BytesIO(b"a"), Mock(), deadline=10.0, maximum=30.0)
        with (
            patch(
                "databricks.labs.community_connector.sources.informix.sqli.time.monotonic",
                return_value=10.0,
            ),
            self.assertRaisesRegex(SqliUnsupportedAuthentication, "deadline exceeded"),
        ):
            reader.read(1)

    def test_informix_locale_codec_aliases_are_strict(self):
        client = InformixSqliClient(
            "host", 9088, "db", "user", "password", client_locale="en_US.819"
        )
        self.assertEqual(client._encoding, "iso8859-1")
        client.client_locale = "en_US.57372"
        self.assertEqual(client._encoding, "utf-8")
        client.client_locale = "en_US.unknown"
        with self.assertRaises(SqliProtocolError):
            _ = client._encoding

    def test_pam_static_frames_and_bounds(self):
        self.assertEqual(encode_pam_response("1234"), struct.pack(">hh", 130, 4) + b"1234\0\x0c")
        with self.assertRaises(SqliUnsupportedAuthentication):
            encode_pam_response("x" * 513)

    def test_pam_multiround_information_and_accept(self):
        wire = (
            struct.pack(">hhh", 129, 4, 4)
            + b"info"
            + struct.pack(">h", 12)
            + struct.pack(">hhh", 129, 1, 9)
            + b"Password:\0"
            + struct.pack(">h", 12)
            + struct.pack(">hh", 127, 12)
        )
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "secret",
            client_locale="en_US.utf8",
            authentication_mode="pam",
            authentication_provider=PasswordAuthenticationProvider("secret"),
        )
        client._input, client._output = io.BytesIO(wire), io.BytesIO()
        client._authenticate_pam(float("inf"))
        self.assertEqual(
            client._output.getvalue(),
            struct.pack(">hh", 128, 12) + encode_pam_response("secret"),
        )

    def test_pam_fail_closed_states(self):
        cases = (
            (struct.pack(">hhh", 129, 1, 513), SqliProtocolError),
            (struct.pack(">hhh", 129, 1, 1) + b"x\0" + struct.pack(">h", 99), SqliProtocolError),
            (struct.pack(">hh", 56, 12), SqliUnsupportedAuthentication),
        )
        for wire, error in cases:
            client = InformixSqliClient(
                "host",
                9088,
                "db",
                "user",
                "secret",
                client_locale="en_US.utf8",
                authentication_mode="pam",
                authentication_provider=PasswordAuthenticationProvider("secret"),
            )
            client._input, client._output = io.BytesIO(wire), io.BytesIO()
            with self.assertRaises(error):
                client._authenticate_pam(float("inf"))

    def test_pam_encoded_response_bound_and_round_limit(self):
        wire = struct.pack(">hhh", 129, 1, 1) + b"x\0" + struct.pack(">h", 12)
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "x" * 513,
            client_locale="en_US.utf8",
            authentication_mode="pam",
            authentication_provider=PasswordAuthenticationProvider("x" * 513),
            pam_max_rounds=1,
        )
        client._input, client._output = io.BytesIO(wire), io.BytesIO()
        with self.assertRaises(SqliUnsupportedAuthentication):
            client._authenticate_pam(float("inf"))

    def test_a_pam_rejection_stays_one_when_the_server_already_closed(self):
        # The goodbye written after Informix rejected the login failed on a socket the
        # server had closed: a broken pipe, which the readers retry as a lost connection,
        # where a rejection is not retried.
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "secret",
            authentication_mode="pam",
            authentication_provider=PasswordAuthenticationProvider("secret"),
        )
        client._input = io.BytesIO(struct.pack(">h", SQ_EXIT))
        client._output = io.BytesIO()
        writes = []

        def first_then_closed(data):
            writes.append(data)
            if len(writes) > 1:
                raise BrokenPipeError(32, "Broken pipe")
            return len(data)

        client._output.write = first_then_closed
        with self.assertRaisesRegex(SqliUnsupportedAuthentication, "rejected PAM"):
            client._authenticate_pam(float("inf"))

    def test_an_abrupt_close_racing_the_workers_own_close_raises_nothing(self):
        # The heartbeat's abrupt close checked the socket and read it again: the worker's
        # close in between left None there, and the shutdown raised AttributeError.
        class Client(InformixSqliClient):
            # Open when checked, gone when read again: the worker's close in between.
            looks = 0

            @property
            def _socket(self):
                self.looks += 1
                return Mock() if self.looks == 1 else None

            @_socket.setter
            def _socket(self, value):
                pass

        Client("host", 9088, "db", "user", "password").close(abrupt=True)

    def test_the_login_deadline_bounds_each_receive_of_a_read(self):
        # A buffered read of n bytes receives until it has them, each receive waiting the
        # whole timeout set once for the read: a peer trickling bytes held a login for up
        # to n times the deadline.
        class Trickle(io.BytesIO):
            def read(self, size=-1):
                raise AssertionError("one receive per timeout")

            def read1(self, size=-1):
                return super().read(min(size, 1))

        connection = Mock()
        reader = _DeadlineReader(Trickle(b"abcd"), connection, deadline=10.0, maximum=30.0)
        with patch(
            "databricks.labs.community_connector.sources.informix.sqli.time.monotonic",
            side_effect=(1.0, 2.0, 3.0, 4.0),
        ):
            self.assertEqual(reader.read(4), b"abcd")
        self.assertEqual(
            [call.args for call in connection.settimeout.call_args_list],
            [(9.0,), (8.0,), (7.0,), (6.0,)],
        )

    def test_redirect_allowlist(self):
        self.assertEqual(
            parse_redirect_detail("redirect:x:srv:db.example:9089", {("db.example", 9089)}),
            ("srv", "db.example", 9089),
        )
        with self.assertRaises(SqliUnsupportedAuthentication):
            parse_redirect_detail("redirect:x:srv:evil:9089", {("db.example", 9089)})
        for unsafe in ("label=srv|db.example|service", "label=srv|db.example|9089|extra"):
            with self.assertRaises(SqliUnsupportedAuthentication):
                parse_redirect_detail(unsafe, {("db.example", 9089)})

    def test_a_redirect_port_is_ascii_digits(self):
        # Unicode digits passed the check: '²' then failed int() with a ValueError that
        # skipped the connection's poisoning, and '٩٠٨٨' was taken for port 9088.
        for port in ("\u00b2", "\u0669\u0660\u0668\u0668"):
            with self.subTest(port=port), self.assertRaises(SqliUnsupportedAuthentication):
                parse_redirect_detail(f"redirect:x:srv:db.example:{port}", {("db.example", 9088)})

    def test_a_redirect_matches_its_allowlist_entry_in_any_case(self):
        # DNS names are case-insensitive: a Connection Manager naming IFX-HDR.CORP.INTERNAL
        # was refused against an entry written in lower case.
        allowlist = {("ifx-hdr.corp.internal", 9088)}
        self.assertEqual(
            parse_redirect_detail("redirect:x:srv:IFX-HDR.CORP.INTERNAL:9088", allowlist),
            ("srv", "IFX-HDR.CORP.INTERNAL", 9088),
        )
        self.assertEqual(redirect_host_key(" IFX-HDR.Corp.Internal. "), "ifx-hdr.corp.internal")
        self.assertEqual(redirect_host_key("[FD00::0001]"), "fd00::1")
        self.assertEqual(redirect_host_key("010.1.2.3"), "010.1.2.3")  # not an address
        with self.assertRaises(SqliUnsupportedAuthentication):  # an IPv6 redirect itself
            parse_redirect_detail("redirect:x:srv:fd00::1:9088", {("fd00::1", 9088)})

    def test_a_redirect_to_a_private_ipv6_address_needs_its_bracketed_entry(self):
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target.example", 9088)}),
        )
        resolved = [(10, 1, 6, "", ("fd00::1", 9088, 0, 0))]
        with patch("socket.getaddrinfo", return_value=resolved):
            with self.assertRaises(SqliUnsupportedAuthentication):
                client._validate_redirect_destination("Target.Example", 9088, True)
        # As _redirect_allowlist reads "target.example:9088,[FD00:0::1]:9088".
        client.redirect_allowlist = frozenset({("target.example", 9088), ("fd00::1", 9088)})
        with patch("socket.getaddrinfo", return_value=resolved):
            client._validate_redirect_destination("Target.Example", 9088, True)

    def test_a_redirect_to_a_multicast_or_embedded_private_address_is_refused(self):
        # Python takes multicast, site-local and NAT64 addresses for global ones: a name
        # allow-listed for its public address that resolved to one passed, NAT64 carrying a
        # link-local or private IPv4 address (the instance metadata endpoint, say) too.
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target.example", 9088)}),
        )
        # SIIT's IPv4-translated (::ffff:0:a.b.c.d) and the old IPv4-compatible (::a.b.c.d)
        # addresses carry an IPv4 address too, and Python takes them for global as well.
        for value in (
            "224.0.0.1",
            "ff0e::1",
            "fec0::1",
            "64:ff9b::a9fe:a9fe",
            "64:ff9b::a00:1",
            "::ffff:0:a9fe:a9fe",
            "::ffff:0:7f00:1",
            "::a9fe:a9fe",
            "::a00:1",
        ):
            with self.subTest(value):
                with self.assertRaisesRegex(SqliUnsupportedAuthentication, "non-public"):
                    client._validate_redirect_destination("target.example", 9088, True, (value,))
        for value in ("8.8.8.8", "64:ff9b::808:808", "::ffff:0:808:808", "2001:4860:4860::8888"):
            client._validate_redirect_destination("target.example", 9088, True, (value,))

    def test_redirect_resolution_is_stable_and_private_requires_ip_allowlist(self):
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target", 9088)}),
        )
        with patch(
            "socket.getaddrinfo",
            return_value=[
                (2, 1, 6, "", ("203.0.113.1", 9088)),
                (2, 1, 6, "", ("203.0.113.2", 9088)),
            ],
        ):
            with self.assertRaises(SqliUnsupportedAuthentication):
                client._validate_redirect_destination("target", 9088, True)
        with patch(
            "socket.getaddrinfo",
            return_value=[
                (2, 1, 6, "", ("127.0.0.1", 9088)),
            ],
        ):
            with self.assertRaises(SqliUnsupportedAuthentication):
                client._validate_redirect_destination("target", 9088, True)
        client.redirect_allowlist = frozenset({("target", 9088), ("127.0.0.1", 9088)})
        with patch(
            "socket.getaddrinfo",
            return_value=[
                (2, 1, 6, "", ("127.0.0.1", 9088)),
            ],
        ):
            client._validate_redirect_destination("target", 9088, True)

    def test_redirect_uses_one_validated_dns_result_for_connection(self):
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            server_name="origin",
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target", 9089)}),
        )
        with (
            patch.object(
                client,
                "_connect_once",
                side_effect=(SqliRedirect("redirect:x:srv:target:9089"), None),
            ) as connect_once,
            patch(
                "socket.getaddrinfo",
                return_value=[(2, 1, 6, "", ("8.8.8.8", 9089))],
            ) as resolve,
        ):
            client.connect()

        self.assertEqual(resolve.call_count, 1)
        self.assertEqual(connect_once.call_args_list[-1].args[-1], "8.8.8.8")

    def test_a_redirected_client_reconnects_from_its_configured_endpoint(self):
        # A reconnect on the same client must start at the endpoint it was configured
        # with. Remembering the redirect's target as its own, the next connect went
        # straight there: the target was no longer validated as a redirect, and a
        # connection manager could not name a new one after a failover.
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            server_name="origin",
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target", 9089)}),
        )
        for _attempt in range(2):
            with (
                patch.object(
                    client,
                    "_connect_once",
                    side_effect=(SqliRedirect("redirect:x:srv:target:9089"), None),
                ) as connect_once,
                patch("socket.getaddrinfo", return_value=[(2, 1, 6, "", ("8.8.8.8", 9089))]),
            ):
                client.connect()
            self.assertEqual(connect_once.call_args_list[0].args[:2], ("origin", 9088))
            self.assertEqual(
                (client.hostname, client.port, client.server_name), ("origin", 9088, "origin")
            )
            self.assertEqual((client.connected_hostname, client.connected_port), ("target", 9089))

    def test_redirect_retries_each_validated_dns_address(self):
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            server_name="origin",
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target", 9089)}),
        )
        with (
            patch.object(
                client,
                "_connect_once",
                side_effect=(
                    SqliRedirect("redirect:x:srv:target:9089"),
                    SqliTransportError("first address closed during SQLI negotiation"),
                    None,
                ),
            ) as connect_once,
            patch(
                "socket.getaddrinfo",
                return_value=[
                    (2, 1, 6, "", ("8.8.8.8", 9089)),
                    (2, 1, 6, "", ("8.8.4.4", 9089)),
                ],
            ),
        ):
            client.connect()

        self.assertEqual(
            [call.args[-1] for call in connect_once.call_args_list],
            [None, "8.8.4.4", "8.8.8.8"],
        )

    def test_redirect_preserves_protocol_failure_when_all_addresses_fail(self):
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            server_name="origin",
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target", 9089)}),
        )
        protocol_error = SqliTransportError("truncated SQLI response")
        with (
            patch.object(
                client,
                "_connect_once",
                side_effect=(
                    SqliRedirect("redirect:x:srv:target:9089"),
                    protocol_error,
                    OSError("second address unavailable"),
                ),
            ),
            patch(
                "socket.getaddrinfo",
                return_value=[
                    (2, 1, 6, "", ("8.8.8.8", 9089)),
                    (2, 1, 6, "", ("8.8.4.4", 9089)),
                ],
            ),
        ):
            with self.assertRaisesRegex(SqliTransportError, "truncated SQLI response") as raised:
                client.connect()

        self.assertTrue(
            any(
                "second address unavailable" in note
                for note in getattr(raised.exception, "__notes__", ())
            )
        )

    def test_redirect_does_not_retry_permanent_protocol_failure(self):
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            server_name="origin",
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target", 9089)}),
        )
        with (
            patch.object(
                client,
                "_connect_once",
                side_effect=(
                    SqliRedirect("redirect:x:srv:target:9089"),
                    SqliProtocolError("Informix SQL error -951"),
                ),
            ) as connect_once,
            patch(
                "socket.getaddrinfo",
                return_value=[
                    (2, 1, 6, "", ("8.8.8.8", 9089)),
                    (2, 1, 6, "", ("8.8.4.4", 9089)),
                ],
            ),
        ):
            with self.assertRaisesRegex(SqliProtocolError, "-951"):
                client.connect()

        self.assertEqual(connect_once.call_count, 2)

    def test_redirect_shared_address_space_requires_exact_ip_allowlist(self):
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            redirect_allowlist=frozenset({("target", 9088)}),
        )
        with self.assertRaises(SqliUnsupportedAuthentication):
            client._validate_redirect_destination("target", 9088, True, ("100.64.0.1",))
        client.redirect_allowlist = frozenset({("target", 9088), ("100.64.0.1", 9088)})
        client._validate_redirect_destination("target", 9088, True, ("100.64.0.1",))

    def test_tls_handshake_failure_closes_raw_socket(self):
        raw = Mock()
        context = Mock()
        context.wrap_socket.side_effect = OSError("TLS failed")
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "secret",
            server_name="server",
            ssl_context=context,
        )
        with patch("socket.create_connection", return_value=raw):
            with self.assertRaisesRegex(OSError, "TLS failed"):
                client._connect_once("host", 9088, "server", float("inf"))
        raw.close.assert_called_once_with()

    def test_tls_socket_cleanup_does_not_mask_handshake_failure(self):
        raw = Mock()
        raw.close.side_effect = OSError("close failed")
        context = Mock()
        context.wrap_socket.side_effect = ValueError("handshake failed")
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "secret",
            server_name="server",
            ssl_context=context,
        )
        with patch("socket.create_connection", return_value=raw):
            with self.assertRaisesRegex(ValueError, "handshake failed") as raised:
                client._connect_once("host", 9088, "server", float("inf"))
        self.assertTrue(
            any("close failed" in note for note in getattr(raised.exception, "__notes__", ()))
        )

    def test_makefile_failure_after_tls_wrap_closes_wrapped_socket(self):
        raw = Mock()
        wrapped = Mock()
        wrapped.makefile.side_effect = OSError("makefile failed")
        context = Mock()
        context.wrap_socket.return_value = wrapped
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "secret",
            server_name="server",
            ssl_context=context,
        )
        with patch("socket.create_connection", return_value=raw):
            with self.assertRaisesRegex(OSError, "makefile failed"):
                client._connect_once("host", 9088, "server", float("inf"))
        # The wrapped socket owns the raw fd after a successful handshake, so it is
        # the one that must be closed; closing raw would leak the TLS session.
        wrapped.close.assert_called_once_with()
        raw.close.assert_not_called()

    def test_a_failed_ca_file_read_is_retried_for_30_seconds_before_the_socket_opens(self):
        # ssl.ca.file on a Volume is read through its FUSE mount, which refuses reads now and
        # then, at times for over 15 s (EPERM, ENOTCONN on serverless). The read is tried
        # again, waits growing by half a second to 2 s, until 30 s after the first, before
        # any socket is opened; a CA file whose contents don't load fails at once.
        module = "databricks.labs.community_connector.sources.informix.sqli"
        refused = PermissionError(1, "Operation not permitted")
        context = Mock()
        context.wrap_socket.side_effect = RuntimeError("stop after the TLS wrap")
        client = InformixSqliClient(
            "host", 9088, "db", "user", "secret", server_name="server", ca_file="/v/ca.pem"
        )

        def connect(created):
            clock = _FakeClock()
            with (
                patch(f"{module}.time.monotonic", side_effect=clock.monotonic),
                patch(f"{module}.time.sleep", side_effect=clock.sleep),
                patch("ssl.create_default_context", side_effect=created) as create_context,
                patch("socket.create_connection", return_value=Mock()) as open_socket,
            ):
                try:
                    client._connect_once("host", 9088, "server", float("inf"))
                except Exception as error:  # noqa: BLE001 - returned for the assertions
                    return error, create_context, open_socket, clock.sleeps
            raise AssertionError("connect unexpectedly succeeded")

        # A mount that refuses reads for 20 s: the read after it, 21 s in, succeeds.
        error, create_context, open_socket, sleeps = connect([refused] * 12 + [context])
        self.assertRegex(str(error), "stop after the TLS wrap")
        self.assertEqual(create_context.call_count, 13)
        create_context.assert_called_with(cafile="/v/ca.pem")
        self.assertEqual(sleeps[:4], [0.5, 1.0, 1.5, 2.0])
        self.assertEqual(sum(sleeps), 21.0)
        open_socket.assert_called_once()
        error, create_context, open_socket, sleeps = connect(refused)
        # A read still failing 30 s on fails as configuration, which no reconnect loop or
        # partitioned reader lookup retries: as a transport loss, each of their reconnects
        # waited the 30 s out again.
        self.assertIsInstance(error, _sqli.SqliInvalidCaFile)
        self.assertRegex(str(error), r"could not be read for 30 s: PermissionError")
        self.assertIs(error.__cause__, refused)
        self.assertFalse(_sqli.reconnectable_error(error))
        self.assertEqual(sum(sleeps), 30.0)
        self.assertEqual(max(sleeps), 2.0)
        self.assertEqual(create_context.call_count, 18)
        open_socket.assert_not_called()
        bad = ssl.SSLError("no certificate or crl found")
        error, create_context, open_socket, sleeps = connect([bad, context])
        # Not as itself: an SSLError is a handshake cut short to the reconnect loops, which
        # retried a file that fails the same way for half a minute each.
        self.assertIsInstance(error, _sqli.SqliInvalidCaFile)
        self.assertIs(error.__cause__, bad)
        self.assertFalse(_sqli.reconnectable_error(error))
        self.assertEqual(create_context.call_count, 1)
        self.assertEqual(sleeps, [])
        open_socket.assert_not_called()

    def test_a_ca_file_path_that_names_no_file_fails_at_once(self):
        # Wrapped as a transport loss, a typo or a directory was retried by every reconnect
        # loop for half a minute. A file missing off a Volume may be a dropped mount, so it
        # is retried for the 30 s window, and then fails as configuration.
        module = "databricks.labs.community_connector.sources.informix.sqli"
        for path, error, retried in (
            ("/etc/ssl/ca.pem", FileNotFoundError(2, "No such file or directory"), False),
            ("/Volumes/c/s/v/ca.pem", IsADirectoryError(21, "Is a directory"), False),
            ("/etc/ca.pem/x", NotADirectoryError(20, "Not a directory"), False),
            ("/Volumes/c/s/v/ca.pem", FileNotFoundError(2, "No such file or directory"), True),
        ):
            with self.subTest(path=path, error=type(error).__name__):
                client = InformixSqliClient(
                    "host", 9088, "db", "user", "secret", server_name="server", ca_file=path
                )
                clock = _FakeClock()
                with (
                    patch(f"{module}.time.monotonic", side_effect=clock.monotonic),
                    patch(f"{module}.time.sleep", side_effect=clock.sleep),
                    patch("ssl.create_default_context", side_effect=error) as create_context,
                    patch("socket.create_connection") as open_socket,
                    self.assertRaises(_sqli.SqliInvalidCaFile if retried else OSError) as raised,
                ):
                    client._connect_once("host", 9088, "server", float("inf"))
                self.assertEqual(create_context.call_count, 18 if retried else 1)
                self.assertEqual(sum(clock.sleeps), 30.0 if retried else 0)
                self.assertFalse(_sqli.reconnectable_error(raised.exception))
                if retried:
                    self.assertIs(raised.exception.__cause__, error)
                else:
                    self.assertIs(raised.exception, error)
                open_socket.assert_not_called()

    def test_the_login_deadline_starts_after_the_ca_file_is_read(self):
        # The CA file is read once per connect, before the login: a read that succeeds 21 s
        # in still leaves the whole authentication.login.timeout, and the connection
        # attempt is handed that one context. Before, the waits came out of the login
        # deadline, and a login timeout shorter than the wait failed a read that would have
        # succeeded.
        module = "databricks.labs.community_connector.sources.informix.sqli"
        refused = PermissionError(1, "Operation not permitted")
        context = Mock()
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "secret",
            server_name="server",
            ca_file="/v/ca.pem",
            login_timeout=5.0,
        )
        clock = _FakeClock()
        with (
            patch(f"{module}.time.monotonic", side_effect=clock.monotonic),
            patch(f"{module}.time.sleep", side_effect=clock.sleep),
            patch(
                "ssl.create_default_context", side_effect=[refused] * 12 + [context]
            ) as create_context,
            patch.object(client, "_connect_once", return_value=None) as connect_once,
        ):
            client.connect()
        self.assertEqual(create_context.call_count, 13)
        self.assertEqual(clock.now, 121.0)
        connect_once.assert_called_once()
        self.assertEqual(connect_once.call_args.args[:4], ("host", 9088, "server", 126.0))
        self.assertIs(connect_once.call_args.kwargs["context"], context)
        # A CA file that fails leaves the client poisoned, as a failed login does, with no
        # connection attempted.
        client = InformixSqliClient(
            "host", 9088, "db", "user", "secret", server_name="server", ca_file="/v/ca.pem"
        )
        with (
            patch("ssl.create_default_context", side_effect=ssl.SSLError("no certificate")),
            patch.object(client, "_connect_once") as connect_once,
            self.assertRaises(_sqli.SqliInvalidCaFile),
        ):
            client.connect()
        connect_once.assert_not_called()
        self.assertEqual(client.state, ConnectionState.POISONED)

    def test_plaintext_connection_does_not_create_or_wrap_tls_context(self):
        raw = Mock()
        raw.makefile.side_effect = RuntimeError("stop after socket selection")
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "secret",
            server_name="server",
            tls=False,
        )
        with (
            patch("socket.create_connection", return_value=raw),
            patch("ssl.create_default_context") as create_context,
            self.assertRaisesRegex(RuntimeError, "stop after socket selection"),
        ):
            client._connect_once("host", 9088, "server", float("inf"))
        create_context.assert_not_called()

    def test_a_short_protocol_offer_reads_as_offering_nothing(self):
        # The offer reader accepts vectors from 5 bytes, so the session flags read from
        # bytes 7 and 8 must treat a shorter offer as not offering them, not index past it.
        module = "databricks.labs.community_connector.sources.informix.sqli"
        client = InformixSqliClient(
            "host", 9088, "db", "user", "secret", server_name="server", tls=False
        )
        with (
            patch("socket.create_connection", return_value=Mock()),
            patch(f"{module}.read_exact", side_effect=lambda _, n: b"\x00\x06\x00\x00\x00\x00"[:n]),
            patch(f"{module}.decode_asc_accept", return_value=Mock()),
            patch.object(InformixSqliClient, "_read_protocol_offer", return_value=b"\xff" * 5),
            patch(f"{module}.encode_secondary_info", side_effect=RuntimeError("offer read")),
            self.assertRaisesRegex(RuntimeError, "offer read"),
        ):
            client._connect_once("host", 9088, "server", float("inf"))
        self.assertEqual(
            (client.remove_64k_limit, client.large_tuple_size, client.long_row_id),
            (False, False, False),
        )

    def test_session_header_round_trip(self):
        packet = encode_session_packet(1, b"request")
        self.assertEqual(read_session_packet(io.BytesIO(packet)), (1, 60, b"request"))
        flagged = bytearray(encode_session_packet(2, b"accepted"))
        flagged[4:6] = b"\x10\x00"
        self.assertEqual(read_session_packet(io.BytesIO(flagged)), (2, 60, b"accepted"))
        flagged[4:6] = b"\x20\x00"
        with self.assertRaises(SqliProtocolError):
            read_session_packet(io.BytesIO(flagged))

    def test_char_padding(self):
        self.assertEqual(encode_char(b"abc"), b"\x00\x03abc\x00")
        self.assertEqual(encode_char(b"abcd"), b"\x00\x04abcd")

    def test_asc_strings_are_nul_terminated_without_even_padding(self):
        self.assertEqual(encode_asc_char("ab"), b"\x00\x03ab\0")
        self.assertEqual(encode_asc_char("abc"), b"\x00\x04abc\0")

    def test_normal_auth_prefix_golden_fields(self):
        prefix = encode_normal_auth_prefix("alice", "secret", "srv", "db")
        self.assertTrue(prefix.startswith(struct.pack(">hhi", 100, 101, 61)))
        self.assertIn(encode_asc_char("alice"), prefix)
        self.assertIn(encode_asc_char("secret"), prefix)
        self.assertIn(struct.pack(">i", 316), prefix)
        self.assertTrue(prefix.endswith(struct.pack(">hhhhh", 0, 0, 0, 0, 0)))
        self.assertNotIn(b"db\0", prefix)

    def test_live_mandatory_environment_is_deterministic(self):
        values = {
            "CLIENT_LOCALE": "en_US.819",
            "CLNT_PAM_CAPABLE": "1",
            "DBPATH": ".",
            "DB_LOCALE": "en_US.819",
            "DELIMIDENT": "1",
            "IFX_UPDDESC": "1",
            "NODEFDAC": "no",
        }
        encoded = encode_asc_environment(values, "iso8859-1")
        self.assertTrue(encoded.startswith(struct.pack(">hh", 106, 7)))
        offsets = [encoded.index(key.encode() + b"\0") for key in sorted(values)]
        self.assertEqual(offsets, sorted(offsets))

    def test_complete_auth_request_and_accept_decode(self):
        request = encode_normal_auth_request(
            "alice", "secret", "srv", "db", {"CLIENT_LOCALE": "en_US.utf8"}
        )
        sl_type, protocol, payload = read_session_packet(io.BytesIO(request))
        self.assertEqual((sl_type, protocol), (1, 60))
        self.assertTrue(payload.endswith(struct.pack(">h", 127)))
        body = (
            struct.pack(">hh", 100, 101)
            + b"\0" * 4
            + struct.pack(">h", 0)
            + struct.pack(">h", 108)
            + b"\0" * 12
            + struct.pack(">h", 3)
            + b"316"
            + struct.pack(">hhiii", 0, 0, 1, 2, 3)
            + b"\0" * 2
            + struct.pack(">hh", 0, 0)
            + b"\0" * 24
            + struct.pack(">h", 127)
        )
        accepted = decode_asc_accept(encode_session_packet(2, body))
        self.assertEqual(
            (accepted.version, accepted.cap_1, accepted.cap_2, accepted.cap_3), ("316", 1, 2, 3)
        )

    def test_non_ascii_version_does_not_fail_the_accept(self):
        fixed = (
            struct.pack(">hh", 100, 101)
            + b"\0" * 4
            + struct.pack(">h", 0)
            + struct.pack(">h", 108)
            + b"\0" * 12
            + struct.pack(">h", 3)
            + b"3\xe96"
            + struct.pack(">hhiii", 0, 0, 316, 0, 0)
            + b"\0" * 2
            + struct.pack(">hh", 0, 0)
            + b"\0" * 24
            + struct.pack(">h", 127)
        )
        self.assertEqual(decode_asc_accept(encode_session_packet(2, fixed)).version, "3\xe96")

    def test_rejected_session_points_at_the_server_log(self):
        with self.assertRaisesRegex(SqliSessionRejected, "server log"):
            decode_asc_accept(encode_session_packet(3, b""))

    def test_live_initresp_metadata_tail_is_bounded_by_asceot(self):
        fixed = (
            struct.pack(">hh", 100, 101)
            + b"\0" * 4
            + struct.pack(">h", 0)
            + struct.pack(">h", 108)
            + b"\0" * 12
            + struct.pack(">h", 3)
            + b"316"
            + struct.pack(">hhiii", 0, 0, 316, 0, 0)
            + b"\0" * 2
            + struct.pack(">hh", 0, 0)
            + b"\0" * 24
            + struct.pack(">h", 102)
            + b"\0" * 12
            + b"sanitized-server-metadata"
            + struct.pack(">h", 127)
        )
        packet = bytearray(encode_session_packet(2, fixed))
        packet[4:6] = b"\x10\x00"
        self.assertEqual(decode_asc_accept(bytes(packet)).version, "316")

    def test_simple_command_group(self):
        command = encode_simple_command("SELECT 1")
        self.assertTrue(command.startswith(struct.pack(">hh", 1, 0)))
        self.assertTrue(command.endswith(struct.pack(">hhhh", 22, 7, 11, 12)))

    def test_protocol_and_secondary_environment_groups(self):
        self.assertEqual(
            encode_protocol_offer(),
            struct.pack(">hh", 126, 9)
            + bytes.fromhex("ff fc 7f fc 3c 8c aa 97 06")
            + b"\0\x00\x0c",
        )
        info = encode_secondary_info({"CLIENT_LOCALE": "en_US.utf8"})
        self.assertTrue(info.startswith(struct.pack(">hh", 81, 6)))
        self.assertTrue(info.endswith(struct.pack(">hhh", 0, 0, 12)))

    def test_forward_cursor_messages(self):
        self.assertEqual(encode_cursor_open(7, "c")[:6], struct.pack(">hhh", 4, 7, 3))
        self.assertEqual(encode_fetch(7), struct.pack(">hhhihh", 4, 7, 9, 32767, 0, 12))
        self.assertEqual(encode_close_release(7), struct.pack(">hhhh", 4, 7, 10, 12))
        self.assertEqual(encode_close_release(7, True), struct.pack(">hhhh", 4, 7, 11, 12))

    def test_variable_fetch_sends_ret_type_before_nfetch(self):
        description = ResultDescription(2, 7, 20, (ResultColumn("v", 0, 13, 0, 20),))
        self.assertEqual(
            encode_variable_fetch(description, 4096),
            struct.pack(">hhhhhhihihh", 4, 7, 100, 1, 1, 13, 20, 9, 4096, 0, 12),
        )

    def test_variable_fetch_resolves_builtin_extended_types(self):
        description = ResultDescription(
            2,
            7,
            17,
            (
                ResultColumn("text", 0, 40, 1, 16, "informix", "lvarchar"),
                ResultColumn("enabled", 16, 41, 5, 1, "informix", "boolean"),
            ),
        )
        expected = bytearray(struct.pack(">hhhhh", 4, 7, 100, 1, 2))
        expected.extend(struct.pack(">h", 43))
        expected.extend(encode_char(""))
        expected.extend(encode_char(""))
        expected.extend(struct.pack(">i", 16))
        expected.extend(struct.pack(">h", 45))
        expected.extend(encode_char("informix"))
        expected.extend(encode_char("boolean"))
        expected.extend(struct.pack(">i", 1))
        expected.extend(struct.pack(">hihh", 9, 4096, 0, 12))

        self.assertEqual(encode_variable_fetch(description, 4096), bytes(expected))

    def test_variable_fetch_rejects_user_defined_builtin_name(self):
        description = ResultDescription(
            2,
            7,
            16,
            (ResultColumn("value", 0, 40, 9, 16, "application", "lvarchar"),),
        )

        with self.assertRaisesRegex(SqliDescriptorNotImplemented, "result type 40"):
            encode_variable_fetch(description)

    def test_mixed_lvarchar_and_boolean_tuple_decodes_variable_envelopes(self):
        payload = (
            b"\x00" + struct.pack(">i", 5) + b"hello" + b"\x00" + struct.pack(">i", 1) + b"\x01"
        )
        transcript = struct.pack(">hi", 0, len(payload)) + payload
        if len(payload) & 1:
            transcript += b"\x00"
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(transcript)
        description = ResultDescription(
            2,
            7,
            len(payload),
            (
                ResultColumn("text", 0, 43, 0, 100),
                ResultColumn("enabled", 10, 45, 0, 1),
            ),
        )

        self.assertEqual(client._read_tuple(description), {"text": "hello", "enabled": True})

    def test_a_value_string_null_byte_changes_is_told_by_its_column(self):
        # The bridge pages on and looks up the values read: one changed is not the value
        # Informix holds, so its column is named for the bridge to refuse (see _unaltered).
        payload = b"a\x00b " + b"abcd"
        description = ResultDescription(
            2,
            8,
            len(payload),
            (ResultColumn("code", 0, 0, 0, 4), ResultColumn("name", 4, 0, 0, 4)),
        )
        for mode, row, altered in (
            ("empty", {"code": "ab", "name": "abcd"}, {"code"}),
            ("null", {"code": None, "name": "abcd"}, {"code"}),
            ("keep", {"code": "a\x00b", "name": "abcd"}, set()),
        ):
            with self.subTest(mode=mode):
                client = InformixSqliClient("host", 9088, "db", "user", "password")
                client.null_byte = mode
                client._input = io.BytesIO(struct.pack(">hi", 0, len(payload)) + payload)
                self.assertEqual(client._read_tuple(description), row)
                self.assertEqual(client.altered, altered)

    def test_padded_varchar_beside_an_lvarchar_is_length_prefixed(self):
        # A live server sends a tuple holding an LVARCHAR or BOOLEAN in the variable
        # layout. Under padVarchar the session asks for padded VARCHARs, and each one in
        # such a tuple is its length byte and then the column's full width, the value
        # followed by spaces: read as ending with its value, every later column ran out
        # of the payload.
        payload = (
            b"\x02ab"
            + b" " * 8
            + b"\x00"
            + struct.pack(">i", 5)
            + b"hello"
            + b"\x00"
            + struct.pack(">i", 1)
            + b"\x01"
            + b"\x01z"
            + b" " * 9
        )
        transcript = struct.pack(">hi", 0, len(payload)) + payload
        if len(payload) & 1:
            transcript += b"\x00"
        client = InformixSqliClient("host", 9088, "db", "user", "password", pad_varchar=True)
        client._input = io.BytesIO(transcript)
        description = ResultDescription(
            2,
            7,
            len(payload),
            (
                ResultColumn("label", 0, 13, 0, 10),
                ResultColumn("text", 10, 43, 0, 100),
                ResultColumn("enabled", 110, 45, 0, 1),
                ResultColumn("note", 111, 13, 0, 10),
            ),
        )

        self.assertEqual(
            client._read_tuple(description),
            {"label": "ab", "text": "hello", "enabled": True, "note": "z"},
        )

    def test_fetch_and_decode_agree_on_the_tuple_layout(self):
        # execute asks for the variable fetch exactly when _read_tuple expects it.
        varchar = ResultColumn("label", 0, 13, 0, 10)
        lvarchar = ResultColumn("text", 10, 40, 0, 100)
        integer = ResultColumn("id", 0, 2, 0, 4)
        # A BOOLEAN typed 45 reads as a variable envelope, as the opaque 41 one does.
        boolean = ResultColumn("enabled", 4, 45, 0, 1)
        for pad_varchar, columns, variable in (
            (True, (varchar, lvarchar), True),
            (True, (integer, boolean), True),
            (True, (varchar, integer), False),
            (False, (varchar, integer), True),
            (False, (integer,), False),
        ):
            with self.subTest(pad_varchar=pad_varchar, columns=[c.name for c in columns]):
                client = InformixSqliClient(
                    "host", 9088, "db", "user", "password", pad_varchar=pad_varchar
                )
                description = ResultDescription(2, 7, 0, columns)
                self.assertIs(client._variable_tuples(description), variable)

    def test_variable_tuple_positions_do_not_bound_runtime_envelopes(self):
        payload = (
            b"\x00" + struct.pack(">i", 5) + b"hello" + b"\x00" + struct.pack(">i", 1) + b"\x01"
        )
        transcript = struct.pack(">hi", 0, len(payload)) + payload
        if len(payload) & 1:
            transcript += b"\x00"
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(transcript)
        description = ResultDescription(
            2,
            7,
            len(payload),
            (
                ResultColumn("text", 0, 43, 0, 100),
                ResultColumn("enabled", 9, 45, 0, 1),
            ),
        )

        self.assertEqual(client._read_tuple(description), {"text": "hello", "enabled": True})

    def test_a_negative_variable_tuple_length_is_refused(self):
        # -4 to -1 left the slice inside its own 5-byte header, which passed the bounds
        # check: the BOOLEAN decoded its header byte, and every later column was misread.
        for length in (-1, -4):
            payload = (
                b"\x00" + struct.pack(">i", length) + b"\x00" + struct.pack(">i", 5) + b"hello"
            )
            transcript = struct.pack(">hi", 0, len(payload)) + payload
            if len(payload) & 1:
                transcript += b"\x00"
            client = InformixSqliClient("host", 9088, "db", "user", "password")
            client._input = io.BytesIO(transcript)
            description = ResultDescription(
                2,
                7,
                len(payload),
                (ResultColumn("enabled", 0, 45, 0, 1), ResultColumn("text", 9, 43, 0, 100)),
            )
            with (
                self.subTest(length=length),
                self.assertRaisesRegex(SqliProtocolError, "negative variable tuple length"),
            ):
                client._read_tuple(description)

    def test_a_fixed_tuple_shorter_than_its_columns_is_refused(self):
        # The last column of a short fixed-layout row took what was left: a CHAR decoded a
        # prefix as the value, an INTEGER failed as a struct.error.
        for column, payload in (
            (ResultColumn("qty", 2, 2, 0, 4), b"\x00\x01\x00\x02"),
            (ResultColumn("code", 2, 0, 0, 6), b"\x00\x01abc "),
        ):
            transcript = struct.pack(">hi", 0, len(payload)) + payload
            if len(payload) & 1:
                transcript += b"\x00"
            client = InformixSqliClient("host", 9088, "db", "user", "password")
            client._input = io.BytesIO(transcript)
            description = ResultDescription(
                2, 7, 2 + _fixed_result_size(column), (ResultColumn("id", 0, 1, 0, 2), column)
            )
            with (
                self.subTest(column=column.name),
                self.assertRaisesRegex(SqliProtocolError, "shorter than its"),
            ):
                client._read_tuple(description, variable_layout=False)

    def test_live_feature62_prepare_and_fixed_open_fetch_goldens(self):
        prepare = encode_prepare("x" * 38, parameter_count=0, long_sql_length=True)
        self.assertEqual(len(prepare), 52)
        self.assertEqual(prepare[:8], struct.pack(">hhi", 2, 0, 38))
        combined = encode_fixed_open_fetch(7, "cursor_name_123456", buffer_size=4096)
        self.assertEqual(len(combined), 42)
        self.assertTrue(combined.endswith(struct.pack(">hhhhihh", 6, 4, 7, 9, 4096, 0, 12)))

    def test_cost_xact_done_close_dispatch(self):
        transcript = (
            struct.pack(">hii", 55, 10, 20)
            + struct.pack(">hhhh", 99, 1, 2, 1)
            + struct.pack(">hhiii", 15, 0, 3, 4, 5)
            + struct.pack(">hh", 10, 12)
        )
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(transcript)
        client._read_status_group()
        self.assertEqual(client._input.tell(), len(transcript))

    def test_query_close_marks_cursor_exhausted(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(struct.pack(">hh", 10, 12))
        _, rows, exhausted = client._read_query_group(None)
        self.assertEqual(rows, [])
        self.assertTrue(exhausted)

    def test_a_session_the_server_ends_mid_reply_is_a_lost_connection(self):
        # SQ_EXIT before a reply is complete is the server ending the session (onmode -z,
        # a shutdown). Taken for the end of the reply, a query returned no rows, and a
        # catalog or locale check took that for its answer.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(struct.pack(">h", 56))
        with self.assertRaisesRegex(_sqli.SqliTransportError, "SQ_EXIT"):
            client._read_query_group(None)
        client._input = io.BytesIO(struct.pack(">h", 56))
        with self.assertRaisesRegex(_sqli.SqliTransportError, "SQ_EXIT"):
            client._read_status_group()
        self.assertTrue(_sqli.reconnectable_error(_sqli.SqliTransportError("SQ_EXIT")))

    def test_a_command_the_server_ends_the_session_after_leaves_no_reply_for_the_next(self):
        # A status reply done and then SQ_EXIT, SQ_EOT: the command stands, but the SQ_EOT
        # was left unread, and the next query took it for its own reply and returned no
        # rows, which a snapshot page or a catalog read took for an answer.
        done = struct.pack(">hhiii", 15, 0, 0, 0, 0)
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(done + struct.pack(">hh", SQ_EXIT, SQ_EOT))
        client._output = io.BytesIO()
        client.state = _sqli.ConnectionState.DATABASE_OPEN

        client.execute_command("COMMIT WORK")

        self.assertEqual(client.state, _sqli.ConnectionState.POISONED)
        with self.assertRaises(_sqli.SqliProtocolError):
            client.execute("SELECT tabid FROM systables")
        self.assertTrue(_sqli.reconnectable_error(_sqli.SqliProtocolError("not open")))

    def test_status_exit_terminates_completed_response_group(self):
        done = struct.pack(">hhiii", 15, 0, 0, 0, 0)
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(done + struct.pack(">h", 56))

        client._read_status_group(require_done=True)

        self.assertEqual(client._input.tell(), len(done) + 2)

    def test_insertdone_consumes_serial_metadata(self):
        description = ResultDescription(6, 7, 0, ())
        for bigint_supported, body in (
            (False, b"s" * 10),
            (True, b"s" * 10 + b"b" * 8),
        ):
            client = InformixSqliClient("host", 9088, "db", "user", "password")
            client.bigint_supported = bigint_supported
            transcript = struct.pack(">h", 94) + body + struct.pack(">h", 12)
            client._input = io.BytesIO(transcript)

            client._read_query_group(description)

            self.assertEqual(client._input.tell(), len(transcript))

    def test_insertdone_outside_insert_fails_closed(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(struct.pack(">h", 94) + b"s" * 10)

        with self.assertRaisesRegex(SqliProtocolError, "outside an INSERT"):
            client._read_query_group(ResultDescription(2, 7, 0, ()))

    def test_status_group_consumes_insertdone_serial_metadata(self):
        for bigint_supported, body in (
            (False, b"s" * 10),
            (True, b"s" * 10 + b"b" * 8),
        ):
            with self.subTest(bigint_supported=bigint_supported):
                done = struct.pack(">hhiii", 15, 0, 1, 0, 0)
                transcript = struct.pack(">hh", 8, 94) + body + done + struct.pack(">h", 12)
                client = InformixSqliClient("host", 9088, "db", "user", "password")
                client.bigint_supported = bigint_supported
                client._input = io.BytesIO(transcript)
                with patch.object(
                    client,
                    "_read_description",
                    return_value=ResultDescription(6, 7, 0, ()),
                ):
                    client._read_status_group(require_done=True)

                self.assertEqual(client._input.tell(), len(transcript))

    def test_status_group_rejects_insertdone_for_non_insert(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(struct.pack(">hh", 8, 94) + b"s" * 10)
        with (
            patch.object(
                client,
                "_read_description",
                return_value=ResultDescription(4, 7, 0, ()),
            ),
            self.assertRaisesRegex(SqliProtocolError, "outside an INSERT"),
        ):
            client._read_status_group()

    def test_zero_row_done_marks_fetch_exhausted(self):
        done = struct.pack(">hhiii", 15, 0, 0, 0, 0) + struct.pack(">h", 12)
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(done)
        description = ResultDescription(2, 7, 0, ())
        _, rows, exhausted = client._read_query_group(description)
        self.assertEqual(rows, [])
        self.assertTrue(exhausted)

    def test_done_without_tuple_marks_fetch_exhausted_even_with_cumulative_count(self):
        done = struct.pack(">hhiii", 15, 0, 1, 0, 0) + struct.pack(">h", 12)
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(done)
        description = ResultDescription(2, 7, 0, ())
        _, rows, exhausted = client._read_query_group(description)
        self.assertEqual(rows, [])
        self.assertTrue(exhausted)

    def test_lodata_dispatch_group(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.state = ConnectionState.DATABASE_OPEN
        client._input = io.BytesIO(
            struct.pack(">hhih", 97, 0, 3, 3) + b"abc\0" + struct.pack(">h", 12)
        )
        client._output = io.BytesIO()
        self.assertEqual(client.read_lodata(4, 10), b"abc")
        self.assertEqual(
            client._output.getvalue(), encode_lodata_read(4, 10) + struct.pack(">h", 12)
        )

    def test_lodata_dispatch_rejects_unknown_direction_and_negative_size(self):
        for operation, size in ((2, 0), (3, 0), (2, -1), (0, -1)):
            client = InformixSqliClient("host", 9088, "db", "user", "password")
            client.state = ConnectionState.DATABASE_OPEN
            client._input = io.BytesIO(struct.pack(">hhi", 97, operation, size))
            client._output = io.BytesIO()
            with self.assertRaises(SqliProtocolError):
                client.read_lodata(4, 10)

    def test_lodata_decodes_informix_error_body(self):
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.state = ConnectionState.DATABASE_OPEN
        client._input = io.BytesIO(
            struct.pack(">hhhh", 13, -23197, -255, 7) + encode_char("TLS login failed")
        )
        client._output = io.BytesIO()

        with self.assertRaisesRegex(
            SqliProtocolError, r"-23197/-255 at 7 during LODATA: TLS login failed"
        ):
            client.read_lodata(4, 10)

    def test_describe_and_tuple_query_group(self):
        def descriptor(position, type_code, length):
            return (
                struct.pack(">iih", 0, position, type_code)
                + struct.pack(">i", 0)
                + encode_char("")
                + encode_char("")
                + struct.pack(">hhiii", 0, 0, type_code, length, 0)[:-4]
            )

        names = b"a\0b\0"
        describe = (
            struct.pack(">h", 8)
            + struct.pack(">hhihhi", 1, 7, 1, 8, 2, len(names))
            + descriptor(0, 2, 4)
            + descriptor(4, 13, 4)
            + names
        )
        payload = struct.pack(">i", 42) + b"\x03abc"
        transcript = (
            describe
            + struct.pack(">hh", 12, 12)
            + struct.pack(">hhi", 14, 0, len(payload))
            + payload
            + struct.pack(">hhhh", 13, 100, 0, 0)
            + encode_char("")
            + struct.pack(">hhh", 12, 12, 12)
        )
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.state = ConnectionState.DATABASE_OPEN
        client._input, client._output = io.BytesIO(transcript), io.BytesIO()
        self.assertEqual(client.execute("SELECT ?", ("x'y",)), [{"a": 42, "b": "abc"}])
        self.assertIn(b"SELECT 'x''y'", client._output.getvalue())

    def test_a_varchar_with_a_minimum_length_of_128_or_more_is_described(self):
        # VARCHAR(m, r) and NVARCHAR(m, r) carry their minimum length r in the high byte of
        # the column's length: from r = 128 it passed the 32767 bound, and every query of
        # the table failed as an invalid description. The width is the low byte.
        def descriptor(position, type_code, length):
            return (
                struct.pack(">iih", 0, position, type_code)
                + struct.pack(">i", 0)
                + encode_char("")
                + encode_char("")
                + struct.pack(">hhiii", 0, 0, type_code, length, 0)[:-4]
            )

        names = b"a\0b\0"
        for type_code in (13, 16):
            with self.subTest(type_code=type_code):
                describe = (
                    struct.pack(">h", 8)
                    + struct.pack(">hhihhi", 1, 7, 1, 205, 2, len(names))
                    + descriptor(0, 2, 4)
                    + descriptor(4, type_code, (128 << 8) | 200)
                    + names
                )
                payload = struct.pack(">i", 42) + b"\x03abc"
                transcript = (
                    describe
                    + struct.pack(">hh", 12, 12)
                    + struct.pack(">hhi", 14, 0, len(payload))
                    + payload
                    + struct.pack(">hhhh", 13, 100, 0, 0)
                    + encode_char("")
                    + struct.pack(">hhh", 12, 12, 12)
                )
                client = InformixSqliClient("host", 9088, "db", "user", "password")
                client.state = ConnectionState.DATABASE_OPEN
                client._input, client._output = io.BytesIO(transcript), io.BytesIO()
                self.assertEqual(client.execute("SELECT a, b FROM t"), [{"a": 42, "b": "abc"}])

    def test_full_synthetic_connect_state_machine(self):
        asc_body = (
            struct.pack(">hh", 100, 101)
            + b"\0" * 4
            + struct.pack(">h", 0)
            + struct.pack(">h", 108)
            + b"\0" * 12
            + struct.pack(">h", 3)
            + b"316"
            + struct.pack(">hhiii", 0, 0, 1, 2, 3)
            + b"\0" * 2
            + struct.pack(">hh", 0, 0)
            + b"\0" * 24
            + struct.pack(">h", 127)
        )
        transcript = (
            encode_session_packet(2, asc_body)
            + struct.pack(">hh", 126, 9)
            + bytes.fromhex("ff fc 7f fc 3c 8c aa 97 06")
            + b"\0"
            + struct.pack(">hhh", 12, 12, 15)
            + struct.pack(">hqqi", 0, 0, 0, 0)
            + struct.pack(">h", 12)
        )

        class FakeSocket:
            def __init__(self):
                self.input, self.output = io.BytesIO(transcript), io.BytesIO()

            def settimeout(self, _value):
                pass

            def setsockopt(self, *_args):
                pass

            def makefile(self, mode, buffering=0):
                return self.input if "r" in mode else self.output

            def close(self):
                pass

        class FakeContext:
            def __init__(self):
                self.calls = 0

            def wrap_socket(self, raw, server_hostname=None):
                self.calls += 1
                return raw

        for tls in (True, False):
            with self.subTest(tls=tls):
                fake = FakeSocket()
                context = FakeContext()
                client = InformixSqliClient(
                    "host",
                    9088,
                    "db",
                    "user",
                    "password",
                    server_name="srv",
                    db_locale="en_US.utf8",
                    client_locale="en_US.utf8",
                    tls=tls,
                    ssl_context=context,
                )
                with patch("socket.create_connection", return_value=fake):
                    self.assertIs(client.connect(), client)
                self.assertEqual(client.state, ConnectionState.DATABASE_OPEN)
                self.assertTrue(client.remove_64k_limit)
                self.assertTrue(client.large_tuple_size)
                self.assertTrue(client.long_row_id)
                self.assertEqual(fake.output.getvalue()[2], 1)
                self.assertEqual(context.calls, 1 if tls else 0)


class SqliClientCloseTests(unittest.TestCase):
    """A client closed by another thread, interrupted in its goodbye, or sent in circles."""

    @staticmethod
    def _open_client(output=None):
        client = InformixSqliClient("h", 9088, "db", "u", "p", server_name="s", tls=False)
        client._input = io.BytesIO(b"")
        client._output = output if output is not None else io.BytesIO()
        client.state = ConnectionState.DATABASE_OPEN
        return client

    def test_a_call_waiting_for_the_lock_while_the_client_closes_is_a_lost_connection(self):
        # Checked open before the lock: the closed streams it then wrote to raised a
        # ValueError, which no retry takes for a lost connection.
        client = self._open_client()
        result = {}

        def call():
            try:
                client.execute("SELECT 1 FROM systables")
            except BaseException as error:  # noqa: BLE001 - what the call got
                result["error"] = error

        client._lock.acquire()  # an operation of another thread in flight
        worker = threading.Thread(target=call)
        worker.start()
        time.sleep(0.3)
        client.close(abrupt=True)  # the lease's shutdown, outside the lock
        client._lock.release()
        worker.join(5)
        self.assertIsInstance(result["error"], SqliProtocolError)
        self.assertTrue(_sqli.reconnectable_error(result["error"]))

    def test_a_graceful_close_waits_for_the_call_in_flight(self):
        # Written beside another thread's statement, the goodbye landed in the middle of it.
        client = self._open_client()
        finished = threading.Event()
        client._lock.acquire()

        def close():
            client.close()
            finished.set()

        closer = threading.Thread(target=close)
        closer.start()
        self.assertFalse(finished.wait(0.5))
        client._lock.release()
        closer.join(5)
        self.assertTrue(finished.is_set())

    def test_a_goodbye_cut_short_still_closes_the_socket(self):
        # Interrupted in its flush (a cancelled task), the close left the socket open and
        # the client open, while the slot went to another reader.
        class Interrupted(io.BytesIO):
            def flush(self):
                raise KeyboardInterrupt

        sock = Mock()
        client = self._open_client(output=Interrupted())
        client._socket = sock
        with self.assertRaises(KeyboardInterrupt):
            client.close()
        sock.close.assert_called_once_with()
        self.assertIsNone(client._socket)
        self.assertEqual(client.state, ConnectionState.CLOSED)

    def _redirected(self, **kwargs):
        return InformixSqliClient(
            "origin.example",
            9088,
            "db",
            "u",
            "p",
            server_name="origin",
            tls=False,
            redirect_enabled=True,
            **kwargs,
        )

    def test_a_redirect_whose_first_address_takes_the_whole_login_fails_as_its_timeout(self):
        # The first address waited out what was left of the login: the second met the
        # deadline, and the timeout, retried, became "login deadline exceeded", which is not.
        client = self._redirected(
            redirect_allowlist=frozenset({("target.example", 9089)}),
            connect_timeout=0.3,
            login_timeout=0.3,
        )
        real = InformixSqliClient._connect_once

        def once(self, host, port, server, deadline, validated_address=None, context=None):
            if validated_address is None:
                raise SqliRedirect("redirect:x:srv:target.example:9089")
            return real(self, host, port, server, deadline, validated_address, context=context)

        def create_connection(address, timeout=None):
            if address[0] == "8.8.4.4":
                time.sleep(timeout)  # a SYN never answered
                raise socket.timeout("timed out")
            raise ConnectionRefusedError("refused")

        addresses = [(2, 1, 6, "", (ip, 9089)) for ip in ("8.8.4.4", "8.8.8.8")]
        with (
            patch.object(InformixSqliClient, "_connect_once", once),
            patch("socket.getaddrinfo", return_value=addresses),
            patch("socket.create_connection", create_connection),
            self.assertRaises(TimeoutError) as raised,
        ):
            client.connect()
        self.assertTrue(_sqli.reconnectable_error(raised.exception))

    def test_a_redirect_with_a_port_of_thousands_of_digits_is_refused_as_a_redirect(self):
        # int() refuses past 4300 digits with a ValueError, which escaped the connect.
        detail = "redirect:x:srv:db.example:" + "9" * 5000
        with self.assertRaises(SqliUnsupportedAuthentication):
            _sqli.parse_redirect_detail(detail, {("db.example", 9088)})

    def test_a_redirect_back_to_the_origin_is_a_loop_before_it_logs_in_again(self):
        # The first hop was recorded by name and the next by address: a redirect back to the
        # origin logged in to it a second time before the loop was seen.
        client = self._redirected(redirect_allowlist=frozenset({("origin.example", 9088)}))
        calls = []

        def once(self, host, port, server, deadline, validated_address=None, context=None):
            calls.append((host, validated_address))
            raise SqliRedirect("redirect:x:origin:origin.example:9088")

        with (
            patch.object(InformixSqliClient, "_connect_once", once),
            patch("socket.getaddrinfo", return_value=[(2, 1, 6, "", ("8.8.8.8", 9088))]),
            self.assertRaisesRegex(SqliUnsupportedAuthentication, "loop"),
        ):
            client.connect()
        self.assertEqual(len(calls), 1)


class ConnectFailureNoteTests(unittest.TestCase):
    # A failed connect names the endpoint it was reaching, with a middle dot after each value's
    # first character (Databricks masks a connection's values), and what its TCP connect did.
    # As a note, so the error keeps its type for the retries.

    TAIL = (
        r"; in the process \d+\. · follows each value's first character and stands for an "
        r"IPv4 address's last dot, as Databricks masks the connection's values and addresses$"
    )

    @staticmethod
    def _note(error):
        notes = [n for n in getattr(error, "__notes__", ()) if n.startswith("Informix connection")]
        return notes[-1] if notes else None

    def test_a_refused_connect_names_the_endpoint_server_database_and_how_soon(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        listener.close()  # nothing listens there now: the connect is refused
        client = InformixSqliClient(
            "127.0.0.1", port, "testdb", "u", "p", server_name="informix", tls=False
        )
        with self.assertRaises(ConnectionRefusedError) as raised:
            client.connect()
        dotted = f"{str(port)[0]}·{str(port)[1:]}"
        self.assertRegex(
            self._note(raised.exception),
            rf"^Informix connection to 127\.0\.0·1:{dotted} failed \(server "
            r"i·nformix, database t·estdb, TLS off\): refused after [0-9.]+ ms, "
            r"from 127\.0\.0·1" + self.TAIL,
        )
        self.assertTrue(_sqli.reconnectable_error(raised.exception))

    def test_a_tls_handshake_with_a_plain_listener_says_it_connected_then_failed(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]

        def serve():
            connection, _ = listener.accept()
            with connection:
                connection.sendall(b"not a TLS server\r\n\r\n" * 4)

        server = threading.Thread(target=serve, daemon=True)
        server.start()
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        client = InformixSqliClient(
            "127.0.0.1",
            port,
            "testdb",
            "u",
            "p",
            server_name="informix",
            ssl_context=context,
            connect_timeout=5,
            login_timeout=5,
        )
        try:
            with self.assertRaises(OSError) as raised:
                client.connect()
        finally:
            server.join(5)
            listener.close()
        self.assertRegex(
            self._note(raised.exception),
            r"TLS on\): connected to 127\.0\.0·1 from 127\.0\.0·1 in [0-9.]+ ms, "
            r"then failed" + self.TAIL,
        )

    def test_a_refused_name_says_where_it_resolved_to(self):
        client = InformixSqliClient(
            "db.example", 9089, "testdb", "u", "p", server_name="informix", tls=False
        )
        resolved = [(2, 1, 6, "", ("10.0.0.5", 9089)), (2, 1, 6, "", ("10.0.0.6", 9089))]
        with (
            patch("socket.create_connection", side_effect=ConnectionRefusedError(111, "no")),
            patch("socket.getaddrinfo", return_value=resolved),
            patch.object(_sqli, "_route_source", return_value="172.16.0.12"),
            self.assertRaises(ConnectionRefusedError) as raised,
        ):
            client.connect()
        self.assertRegex(
            self._note(raised.exception),
            r"^Informix connection to d·b\.example:9·089 failed \(server i·nformix, "
            r"database t·estdb, TLS off\): resolved to 10\.0\.0·5, 10\.0\.0·6, refused "
            r"after [0-9.]+ ms, from 172\.16\.0·12" + self.TAIL,
        )

    def test_a_name_that_does_not_resolve_says_so(self):
        client = InformixSqliClient(
            "db.example", 9089, "testdb", "u", "p", server_name="informix", tls=False
        )
        with (
            patch("socket.create_connection", side_effect=socket.gaierror(-2, "unknown")),
            self.assertRaises(socket.gaierror) as raised,
        ):
            client.connect()
        self.assertRegex(self._note(raised.exception), r"TLS off\): did not resolve \([0-9.]+ ms\)")

    def test_a_connect_refused_after_a_redirect_names_both_endpoints(self):
        client = InformixSqliClient(
            "origin.example",
            9088,
            "db",
            "u",
            "p",
            server_name="origin",
            tls=False,
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target.example", 9089)}),
        )

        def once(self, host, port, server, deadline, validated_address=None, context=None):
            if validated_address is None:
                raise SqliRedirect("redirect:x:srv:target.example:9089")
            raise ConnectionRefusedError(111, "Connection refused")

        with (
            patch.object(InformixSqliClient, "_connect_once", once),
            patch("socket.getaddrinfo", return_value=[(2, 1, 6, "", ("8.8.8.8", 9089))]),
            self.assertRaises(ConnectionRefusedError) as raised,
        ):
            client.connect()
        self.assertRegex(
            self._note(raised.exception),
            r"^Informix connection to t·arget\.example:9·089 failed \(server s·rv, "
            r"database d·b, TLS off\) after a redirect from o·rigin\.example:9·088 "
            r"\(server o·rigin\)" + self.TAIL,
        )

    def test_the_process_is_named_by_the_pyspark_entry_point_on_its_stack(self):
        # The planner process Spark runs a data source's schema() in.
        entry = compile(
            "def main(role):\n    return role()\n",
            "/env/site-packages/pyspark/sql/worker/create_data_source.py",
            "exec",
        )
        scope = {}
        exec(entry, scope)  # noqa: S102 - a code object compiled above, under a PySpark path
        self.assertRegex(
            scope["main"](_sqli._process_role), r"^data source planner process \(pid \d+\)$"
        )
        self.assertRegex(_sqli._process_role(), r"^process \d+$")

    def test_values_get_a_middle_dot_after_their_first_character(self):
        self.assertEqual(_sqli._unmasked("ic2nwhtstidb03"), "i·c2nwhtstidb03")
        self.assertEqual(_sqli._unmasked(9089), "9·089")
        # An IPv4 address, whose last octet the error text zeroes, by its last dot.
        self.assertEqual(_sqli._unmasked("172.18.17.108"), "172.18.17·108")
        self.assertEqual(_sqli._endpoint_text("fd00::1", 9088), "[fd00::1]:9088")
        self.assertEqual(
            _sqli._endpoint_text(_sqli._unmasked("fd00::1"), _sqli._unmasked(9088)),
            "[f·d00::1]:9·088",
        )


class WireTextDecodeTests(unittest.TestCase):
    def test_wire_text_not_in_its_codeset_is_a_protocol_error(self):
        # A redirect's detail, a PAM challenge and a result's column names decoded bare:
        # a codeset mismatch escaped as a UnicodeDecodeError, past the handlers that take
        # a protocol error, the connection left mid-message.
        cursor = _sqli._BufferCursor(struct.pack(">h", 2) + b"\xff\xfe")
        with self.assertRaises(SqliProtocolError):
            cursor.char("utf-8")


class PartialDatetimeLiteralTests(unittest.TestCase):
    def test_a_literal_takes_ascii_digits_only(self):
        # isdigit() took any script's digits, which went into the SQL literal as they were.
        from databricks.labs.community_connector.sources.informix.sqli import (
            _partial_datetime_sql,
        )

        for value, qualifier in (
            ("\u0661\u0662:\u0663\u0664", 0x0608),
            ("YEAR=\u0662\u0660\u0662\u0664", 0x0000),
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                _partial_datetime_sql(value, qualifier)

    def test_a_single_field_qualifier_still_says_to(self):
        # Informix takes DATETIME(2024) YEAR TO YEAR and fails DATETIME(2024) YEAR with
        # -201 (checked on 14.10), the form a one-field key's keyset literal had.
        from databricks.labs.community_connector.sources.informix.sqli import (
            _partial_datetime_sql,
        )

        self.assertEqual(_partial_datetime_sql("YEAR=2024", 0x0000), "DATETIME(2024) YEAR TO YEAR")
        self.assertEqual(_partial_datetime_sql("10", 0x0606), "DATETIME(10) HOUR TO HOUR")
        self.assertEqual(
            _partial_datetime_sql("DAY=05:HOUR=10", 0x0406), "DATETIME(05 10) DAY TO HOUR"
        )

    def test_reconnects_retry_network_failures_only(self):
        import errno
        import socket

        from databricks.labs.community_connector.sources.informix.sqli import (
            reconnectable_error,
        )

        for error in (
            ssl.SSLEOFError(8, "EOF"),
            socket.gaierror(-2, "Name or service not known"),
            OSError(errno.ENETUNREACH, "Network is unreachable"),
            ConnectionResetError(54, "reset"),
            TimeoutError("timed out"),
        ):
            self.assertTrue(reconnectable_error(error), error)
        for error in (
            ssl.SSLCertVerificationError(1, "certificate verify failed"),
            OSError(errno.ENOTCONN, "Transport endpoint is not connected"),
            PermissionError(1, "Operation not permitted"),
            ValueError("x"),
            # A login refused, past its deadline, or a type the client can't decode: it
            # fails the same way again, five times over.
            SqliUnsupportedAuthentication("Informix login failed"),
            SqliDescriptorNotImplemented("result type 99 is unsupported"),
        ):
            self.assertFalse(reconnectable_error(error), error)
        self.assertTrue(reconnectable_error(SqliProtocolError("truncated SQLI stream")))


class OutOfRangeValueTests(unittest.TestCase):
    def test_a_value_past_its_type_is_a_protocol_error(self):
        # A DATE past the calendar raised OverflowError and a DECIMAL past its precision
        # decimal.InvalidOperation, neither of them the protocol error a reused log record
        # (message 11) or a broken session is told by.
        from databricks.labs.community_connector.sources.informix.cdc_protocol import decode_row

        date = ColumnDescriptor("d", "DATE")
        with self.assertRaisesRegex(CdcProtocolError, "column 'd'"):
            decode_row(memoryview(struct.pack(">i", 0x7FFFFFFF)), [date])
        money = ColumnDescriptor("m", "MONEY", precision=4, scale=2)
        with self.assertRaisesRegex(CdcProtocolError, "column 'm'"):
            decode_row(memoryview(bytes([0xFF, 0x63, 0x63])), [money])
        with self.assertRaisesRegex(SqliProtocolError, "result column 'd'"):
            _decode_result_value(
                struct.pack(">i", 0x7FFFFFFF), ResultColumn("d", 0, 7, 4, 0), "utf-8"
            )


class DatetimeResultSizeTests(unittest.TestCase):
    def test_a_datetime_result_is_sized_by_its_qualifier(self):
        # With the qualifier in extended_id, encoded_length's low byte is not the
        # fraction's width: HOUR TO SECOND was sliced as 5 bytes, not the 4 it takes.
        for column, size in (
            (ResultColumn("t", 0, 10, 0x060A, 0x0603), 4),
            (ResultColumn("updated_at", 0, 266, 0, 0x130F), 11),
        ):
            with self.subTest(column=column.name):
                self.assertEqual(_sqli._fixed_result_size(column), size)

    def test_cdc_metadata_not_in_its_codeset_is_a_protocol_error(self):
        with self.assertRaises(CdcProtocolError):
            metadata_column_names(b"\xff\xfe", "utf-8")


class DatetimeChunkCastTests(unittest.TestCase):
    def test_a_qualifier_ending_between_fields_has_no_cast(self):
        # The odd codes from 1 to 9 name no field: such a qualifier is malformed, and was
        # cast to a width as if it ended on the field before.
        for end in (1, 3, 5, 7, 9):
            with self.subTest(end=end):
                self.assertIsNone(datetime_order_preserving_cast("c", end))

    def test_an_interval_too_wide_for_any_qualifier_is_a_protocol_error(self):
        # Its value rounded to the fraction raised decimal.InvalidOperation, an error direct
        # callers of decode_interval did not expect from a malformed value.
        from databricks.labs.community_connector.sources.informix import cdc_protocol

        qualifier = (8 << 8) | (4 << 4) | 10  # DAY(2) TO SECOND
        # A corrupt exponent byte puts the digits far above the fields' grid.
        data = bytes([0xD8, 0x09, 0x09, 0x09, 0x09])
        with self.assertRaisesRegex(CdcProtocolError, "more digits than it can"):
            cdc_protocol.decode_interval(memoryview(data), qualifier)

    def _pam_client(self, rounds, wire):
        client = InformixSqliClient(
            "host",
            9088,
            "db",
            "user",
            "secret",
            client_locale="en_US.utf8",
            authentication_mode="pam",
            authentication_provider=PasswordAuthenticationProvider("secret"),
            pam_max_rounds=rounds,
        )
        client._input, client._output = io.BytesIO(wire), io.BytesIO()
        return client

    def test_the_pam_round_limit_counts_the_prompts_answered(self):
        # The acceptance after the last answer, and each informational message, took a
        # round too: a limit of 1 refused every one-prompt login.
        prompt = struct.pack(">hhh", 129, 1, 9) + b"Password:\0" + struct.pack(">h", SQ_EOT)
        banner = struct.pack(">hhh", 129, 4, 4) + b"info" + struct.pack(">h", SQ_EOT)
        accept = struct.pack(">hh", 127, SQ_EOT)
        self._pam_client(1, prompt + accept)._authenticate_pam(float("inf"))
        self._pam_client(1, banner + prompt + accept)._authenticate_pam(float("inf"))
        with self.assertRaisesRegex(SqliUnsupportedAuthentication, "round limit"):
            self._pam_client(1, prompt + prompt + accept)._authenticate_pam(float("inf"))

    def test_a_pam_refusal_with_a_reason_is_an_authentication_failure_with_it(self):
        # SQ_ERR was an unexpected message, retried as a lost connection, its reason lost.
        wire = (
            struct.pack(">h", 13)
            + struct.pack(">hhh", -951, 0, 0)
            + encode_char("Incorrect password or user name")
        )
        with self.assertRaisesRegex(SqliUnsupportedAuthentication, "Incorrect password"):
            self._pam_client(16, wire)._authenticate_pam(float("inf"))

    def test_a_close_is_not_undone_by_an_abrupt_close_beside_it(self):
        # The heartbeat's abrupt close runs outside the client's lock; between the check
        # and the flush it left the goodbye's stream None, and close raised.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.state = ConnectionState.DATABASE_OPEN
        client._socket = Mock()
        client._input = io.BytesIO(b"")
        fired = []

        class Output(io.BytesIO):
            def write(self, data):
                if not fired:
                    fired.append(True)
                    client.close(abrupt=True)
                return len(data)

        client._output = Output()
        client.close()
        self.assertIsNone(client._output)

    def test_a_redirect_address_whose_certificate_fails_is_no_failover(self):
        # The verification error was taken for a lost address: a later refused one was
        # raised in its place, a retryable error for what is a configuration's.
        client = InformixSqliClient(
            "origin",
            9088,
            "db",
            "user",
            "secret",
            server_name="origin",
            tls=False,
            redirect_enabled=True,
            redirect_allowlist=frozenset({("target", 9089), ("origin", 9088)}),
            redirect_max=10,
        )

        def connect_once(host, port, server, deadline, validated_address=None, context=None):
            if validated_address is None:
                raise SqliRedirect("redirect:x:srv:target:9089")
            if validated_address == "8.8.8.8":
                raise ssl.SSLCertVerificationError(1, "certificate verify failed")
            raise ConnectionRefusedError(111, "Connection refused")

        with (
            patch.object(client, "_connect_once", side_effect=connect_once),
            patch.object(client, "_resolved_addresses", return_value=("8.8.8.8", "8.8.4.4")),
            patch.object(_sqli, "parse_redirect_detail", return_value=("srv", "target", 9089)),
            self.assertRaises(ssl.SSLCertVerificationError),
        ):
            client.connect()

    def test_a_partial_datetime_takes_only_a_qualifier_a_datetime_has(self):
        # The SQL literal built for a keyset bound took any qualifier the catalog gave:
        # YEAR TO an odd code dropped a field, and a FRACTION start rendered SQL Informix
        # refuses.
        from databricks.labs.community_connector.sources.informix.sqli_codec import (
            _partial_datetime_sql,
        )

        for value, qualifier in (
            ("YEAR=2024:MONTH=05:DAY=15", 0x0005),
            ("FRACTION(3)=123", 0x0C0D),
            ("DAY=15", 0x0402),
        ):
            with self.subTest(qualifier=hex(qualifier)), self.assertRaises(ValueError):
                _partial_datetime_sql(value, qualifier)
        self.assertEqual(
            _partial_datetime_sql("YEAR=2024:MONTH=05:DAY=15", 0x0004),
            "DATETIME(2024-05-15) YEAR TO DAY",
        )

    def test_a_tuple_with_an_impossible_datetime_qualifier_is_a_protocol_error(self):
        # Its width came from the CDC decoder's sizing, whose ValueError left the read
        # unretried, where every other malformed descriptor is a SqliProtocolError.
        varchar = ResultColumn("v", 0, 13, 0, 10)
        malformed = ResultColumn("t", 11, 10, 0x0203, 0)  # MONTH TO an odd code
        for variable, columns in ((True, (varchar, malformed)), (False, (malformed,))):
            with self.subTest(variable=variable):
                client = InformixSqliClient("host", 9088, "db", "user", "password")
                payload = (b"\x01a" if variable else b"") + b"\x00" * 8
                client._input = io.BytesIO(
                    struct.pack(">hi", 0, len(payload)) + payload + b"\x00" * (len(payload) & 1)
                )
                description = ResultDescription(0, 1, len(payload), columns)
                with self.assertRaises(SqliProtocolError):
                    client._read_tuple(description, variable_layout=variable)

    def test_a_padded_varchar_shorter_than_its_width_is_a_protocol_error(self):
        # Under padVarchar a fixed-layout VARCHAR has its full width: a row cut inside its
        # padding decoded as the characters there were.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client.pad_varchar = True
        payload = b"\x02ab\x00"
        client._input = io.BytesIO(struct.pack(">hi", 0, len(payload)) + payload)
        description = ResultDescription(0, 1, 11, (ResultColumn("v", 0, 13, 0, 10),))
        with self.assertRaises(SqliProtocolError):
            client._read_tuple(description, variable_layout=False)

    def test_a_session_ended_during_a_large_object_read_is_a_lost_connection(self):
        # SQ_EXIT is the server ending the session: elsewhere a SqliTransportError, during
        # LODATA an unexpected message.
        client = InformixSqliClient("host", 9088, "db", "user", "password")
        client._input = io.BytesIO(struct.pack(">h", SQ_EXIT))
        client._output = io.BytesIO()
        client._socket = Mock()
        client.state = ConnectionState.DATABASE_OPEN
        with self.assertRaises(SqliTransportError):
            client.read_lodata(1, 10)

    def test_contiguous_qualifiers_produce_fixed_width_casts(self):
        # (packed qualifier, expected CHAR width) for the column's own range.
        # Widths are the canonical zero-padded text length: YEAR..SECOND ->
        # 4/7/10/13/16/19, HOUR-anchored TIME -> 2/5/8, plus 1+digits per
        # FRACTION. Casting in the column's own qualifier keeps the string
        # fixed-width, so byte order is a stable total order for keyset paging.
        cases = [
            (0x0000, 4),  # YEAR
            (0x0004, 10),  # YEAR TO DAY
            (0x000A, 19),  # YEAR TO SECOND
            (0x000F, 25),  # YEAR TO FRACTION(5)
            (0x0608, 5),  # HOUR TO MINUTE
            (0x060A, 8),  # HOUR TO SECOND
            (0x060F, 14),  # HOUR TO FRACTION(5)  (tw221's lu_time)
            (0x0204, 5),  # MONTH TO DAY
        ]
        for qualifier, width in cases:
            with self.subTest(qualifier=qualifier):
                expr = datetime_order_preserving_cast("ts", qualifier)
                self.assertIsNotNone(expr)
                # No EXTEND: cast the column in its own declared range.
                self.assertNotIn("EXTEND", expr)
                self.assertEqual(expr, f"CAST(ts AS CHAR({width}))")

    def test_malformed_qualifiers_have_no_cast(self):
        # Non-field start nibble, or end before start: reject so the caller
        # falls back instead of chunking on an ill-defined order.
        for qualifier in (0x0105, 0x0400, 0x0700):
            with self.subTest(qualifier=qualifier):
                self.assertIsNone(datetime_order_preserving_cast("ts", qualifier))


class StaleCaptureLabelFrameTests(unittest.TestCase):
    """Real frames captured from Informix 14.10 for tw316_ovhc via syscdcv1.

    Both frames are INSERT (kind 40) and both carry capture label 1, whose
    registered layout is ``source_rowid INTEGER, payload VARCHAR(160)``. The
    difference is the logical log they came from: the source replayed records
    from a reused log file under this session's label, so the label alone is not
    proof that a payload matches the layout.
    """

    # logical log 12: a genuine tw316_ovhc row.
    GOOD = base64.b64decode(
        "AAAAKAAAACEAAABCAAAAKAAAAAwEpMG4AAAAtgAAAAEAAAAAAAAAHQAAAAEcU3ludGhldGlj"
        "IE9WSEMgaGVhbHRoIGZ1bmQgMQ=="
    )
    # logical log 7: a syscolumns row (tabname/tabid/colno/coltype/collength),
    # nothing to do with tw316_ovhc, but tagged with the same capture label.
    STALE = base64.b64decode(
        "AAAAKAAAAHMAAABCAAAAKAAAAAcKnjegAAAAHwAAAAEAAAAAAAAAbwd0YWJuYW1lAAAAAQAB"
        "AA0AgIAAAACAAAAAAAAAAAAAAAAAAGxhc3MuYwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAnQUAAAAAAABpHn7UAAAAAP//AAAAAAAAAAAAAAAAAAAAAAA="
    )

    def labels(self):
        return {
            1: (
                ColumnDescriptor(
                    name="source_rowid",
                    type_name="INTEGER",
                    length=4,
                    precision=None,
                    scale=None,
                    encoding="utf-8",
                ),
                ColumnDescriptor(
                    name="payload",
                    type_name="VARCHAR",
                    length=160,
                    precision=None,
                    scale=None,
                    encoding="utf-8",
                ),
            )
        }

    def test_a_genuine_captured_row_still_decodes(self):
        record = decode_frame(self.GOOD, self.labels())

        self.assertEqual(record["op"], "INSERT")
        self.assertEqual(record["label"], 1)
        self.assertEqual(
            record["row"], {"source_rowid": 1, "payload": "Synthetic OVHC health fund 1"}
        )

    def test_a_stale_labelled_frame_reports_the_column_and_offset(self):
        """The bare UnicodeDecodeError this used to raise named neither.

        decode_row caught only CdcProtocolError, so the codec error from the text
        branch escaped unwrapped and production saw
        "'utf-8' codec can't decode byte 0x80 in position 12" with no indication
        of which column or payload offset failed.
        """

        with self.assertRaises(CdcProtocolError) as caught:
            decode_frame(self.STALE, self.labels())

        message = str(caught.exception)
        self.assertIn("payload", message)
        self.assertIn("offset", message)
        # The underlying codec failure is preserved as the cause.
        self.assertIsInstance(caught.exception.__cause__, UnicodeDecodeError)

    def test_the_stale_frame_carries_the_same_label_as_the_genuine_one(self):
        """Pins the premise: the label cannot distinguish these two frames."""

        good_lsn, _, good_label = struct.unpack_from(">Qii", self.GOOD, 16)
        stale_lsn, _, stale_label = struct.unpack_from(">Qii", self.STALE, 16)

        self.assertEqual(good_label, stale_label)
        self.assertEqual(good_lsn >> 32, 12)
        self.assertEqual(stale_lsn >> 32, 7)


class NullByteSanitizationTests(unittest.TestCase):
    """A decoded string with an embedded NUL is sanitized per the string.null.byte mode,
    in both decode paths (CDC decode_value and the snapshot/query _decode_result_value)."""

    def test_apply_null_byte_modes(self):
        self.assertEqual(apply_null_byte("a\x00b", "keep"), "a\x00b")  # pass through
        self.assertIsNone(apply_null_byte("a\x00b", "null"))  # whole value -> NULL
        self.assertEqual(apply_null_byte("a\x00b", "empty"), "ab")  # strip the NUL
        self.assertEqual(apply_null_byte("\x00", "empty"), "")  # NUL-only -> ""
        self.assertIsNone(apply_null_byte("\x00", "null"))

    def test_apply_null_byte_leaves_clean_and_non_string_values(self):
        self.assertEqual(apply_null_byte("abc", "null"), "abc")  # no NUL -> unchanged
        self.assertEqual(apply_null_byte(123, "null"), 123)  # non-string -> unchanged
        self.assertIsNone(apply_null_byte(None, "null"))

    def test_cdc_decode_value_applies_the_mode_to_char(self):
        char = ColumnDescriptor("c", "CHAR", length=3)
        self.assertEqual(decode_value(memoryview(b"ab\x00"), char, null_byte="keep"), ("ab\x00", 3))
        self.assertEqual(decode_value(memoryview(b"ab\x00"), char, null_byte="null"), (None, 3))
        self.assertEqual(decode_value(memoryview(b"ab\x00"), char, null_byte="empty"), ("ab", 3))
        # Default is keep, so existing callers/tests are unaffected.
        self.assertEqual(decode_value(memoryview(b"ab\x00"), char), ("ab\x00", 3))

    def test_cdc_decode_value_applies_the_mode_to_varchar(self):
        varchar = ColumnDescriptor("v", "VARCHAR")
        raw = memoryview(bytes([3]) + b"a\x00b")
        self.assertEqual(decode_value(raw, varchar, null_byte="null"), (None, 4))
        self.assertEqual(decode_value(raw, varchar, null_byte="empty"), ("ab", 4))

    def test_snapshot_decode_applies_the_mode_to_char(self):
        # type_code 0 = CHAR; encoded_length is the fixed width.
        column = ResultColumn("c", 0, 0, 0, 3)
        self.assertIsNone(_decode_result_value(b"ab\x00", column, "utf-8", False, "null"))
        self.assertEqual(_decode_result_value(b"ab\x00", column, "utf-8", False, "empty"), "ab")
        self.assertEqual(_decode_result_value(b"ab\x00", column, "utf-8", False, "keep"), "ab\x00")
        # Default keeps the byte (backward compatible for any caller not passing the mode).
        self.assertEqual(_decode_result_value(b"ab\x00", column, "utf-8"), "ab\x00")


if __name__ == "__main__":
    unittest.main()
