"""Verified Informix change-stream framing and primitive codecs.

Layouts follow the Informix change-stream wire format.
The supported packed DECIMAL/MONEY, INT8/SERIAL8, and qualifier-aware DATETIME and
INTERVAL paths are implemented below. Types omitted by the native capture-column API
(LOB and complex/opaque values) remain explicit exclusions; the source API supplies
no row payload for a Python decoder to reconstruct.
"""

from __future__ import annotations

import re
import struct
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any, Iterable, Sequence

FIXED_HEADER = 16
RECORD_TYPES = {
    1: "BEGIN",
    2: "COMMIT",
    3: "ROLLBACK",
    40: "INSERT",
    41: "DELETE",
    42: "BEFORE_UPDATE",
    43: "AFTER_UPDATE",
    62: "DISCARD",
    119: "TRUNCATE",
    200: "METADATA",
    201: "TIMEOUT",
    202: "ERROR",
}
_OP_TYPES = {40, 41, 42, 43}
CDC_ROUTINE_DATABASE = "syscdcv1"
# Where decode_frame(defer_rows=True) leaves a change's frame and column layout, its values
# not yet decoded: decode_deferred fills in "row" (and "nul") from it and removes it.
DEFERRED_ROW = "_deferred_row"


def cdc_routine(name: str) -> str:
    # Docstring: Return the cross-database name of an installed Informix CDC routine.

    if not name.startswith("cdc_") or not name.replace("_", "").isalnum():
        raise CdcProtocolError(f"invalid CDC routine name {name!r}")
    return f"{CDC_ROUTINE_DATABASE}:informix.{name}"


def metadata_column_names(payload: bytes, encoding: str = "utf-8") -> tuple[str, ...]:
    # Docstring: Extract CDC metadata column names while ignoring commas in type arguments.

    try:
        text = payload.rstrip(b"\0 \t\r\n").decode(encoding)
    except UnicodeDecodeError as error:
        raise CdcProtocolError(f"CDC metadata is not text in {encoding!r}") from error
    fields: list[str] = []
    start = depth = 0
    for index, character in enumerate(text):
        if character == "(":
            depth += 1
        elif character == ")":
            if depth == 0:
                raise CdcProtocolError("unbalanced CDC metadata type")
            depth -= 1
        elif character == "," and depth == 0:
            fields.append(text[start:index].strip())
            start = index + 1
    if depth:
        raise CdcProtocolError("unbalanced CDC metadata type")
    fields.append(text[start:].strip())
    names = tuple(field.split(None, 1)[0] for field in fields if field)
    if not names or len(names) != len(set(names)):
        raise CdcProtocolError("CDC metadata has missing or duplicate column names")
    return names


class CdcProtocolError(ValueError):
    pass


class UnsupportedCdcType(CdcProtocolError):
    pass


class OpenTransactionRecords:
    # Docstring: Count only data records still held by currently open transactions.

    def __init__(self) -> None:
        self._sequences: dict[int, list[int]] = {}

    def __bool__(self) -> bool:
        return bool(self._sequences)

    @property
    def buffered(self) -> int:
        return sum(len(values) for values in self._sequences.values())

    def begin(self, tx_id: int) -> None:
        if tx_id in self._sequences:
            raise CdcProtocolError(f"duplicate CDC BEGIN for transaction {tx_id}")
        self._sequences[tx_id] = []

    def append(self, tx_id: int, lsn: int) -> None:
        if tx_id not in self._sequences:
            raise CdcProtocolError(f"CDC data for unknown transaction {tx_id}")
        self._sequences[tx_id].append(lsn)

    def held(self, tx_id: int | None) -> int:
        return len(self._sequences.get(tx_id, ())) if tx_id is not None else 0

    def largest(self) -> int | None:
        # Docstring: The open transaction holding the most data records, or None.
        return max(self._sequences, key=lambda tx_id: len(self._sequences[tx_id]), default=None)

    def release(self, tx_id: int) -> None:
        # Docstring: Stop counting an open transaction whose records went to storage.
        self._sequences[tx_id] = []

    def discard(self, tx_id: int, lsn: int) -> None:
        if tx_id not in self._sequences:
            raise CdcProtocolError(f"CDC DISCARD for unknown transaction {tx_id}")
        self._sequences[tx_id] = [value for value in self._sequences[tx_id] if value < lsn]

    def finish(self, tx_id: int) -> None:
        if tx_id not in self._sequences:
            raise CdcProtocolError(f"CDC completion for unknown transaction {tx_id}")
        del self._sequences[tx_id]


def validate_snapshot_arity(after: Sequence[Any] | None, primary_keys: Sequence[str]) -> None:
    if after is not None and len(after) != len(primary_keys):
        raise CdcProtocolError("Snapshot primary-key offset has the wrong arity")


# No generated __repr__ or __eq__: nothing prints descriptors or compares them by
# value, and the merged deployment pickles every generated method.
@dataclass(frozen=True, eq=False, repr=False)
class ColumnDescriptor:
    name: str
    type_name: str
    length: int = 0
    precision: int | None = None
    scale: int | None = None
    encoding: str = "utf-8"


class CdcFrameParser:
    # Docstring: Incremental bounded parser preserving partial frames between reads.

    def __init__(self, max_frame_bytes: int = 16 * 1024 * 1024) -> None:
        if max_frame_bytes < FIXED_HEADER:
            raise ValueError("max_frame_bytes must be at least 16")
        self.max_frame_bytes = max_frame_bytes
        self._buffer = bytearray()

    @property
    def buffered_bytes(self) -> int:
        return len(self._buffer)

    def feed(self, data: bytes | bytearray | memoryview) -> list[bytes]:
        self._buffer.extend(data)
        frames = []
        while len(self._buffer) >= FIXED_HEADER:
            header_size, payload_size = struct.unpack_from(">II", self._buffer)
            if header_size < FIXED_HEADER:
                raise CdcProtocolError(f"invalid CDC header size {header_size}")
            total = header_size + payload_size
            if total < header_size or total > self.max_frame_bytes:
                raise CdcProtocolError(f"CDC frame size {total} exceeds configured bound")
            if len(self._buffer) < total:
                break
            frames.append(bytes(self._buffer[:total]))
            del self._buffer[:total]
        if len(self._buffer) > self.max_frame_bytes:
            raise CdcProtocolError("unterminated CDC frame exceeds configured bound")
        return frames


def decode_frame(
    frame: bytes,
    columns_by_label: dict[int, tuple[ColumnDescriptor, ...]],
    *,
    null_byte: str = "keep",
    defer_rows: bool = False,
) -> dict:
    # Docstring: One CDC record. With ``defer_rows`` a change's values are left undecoded
    # (DEFERRED_ROW) for decode_deferred: a poll that reads again transactions it served
    # already drops them whole at their COMMIT, and decoding their values was most of what
    # reading them cost.

    if len(frame) < FIXED_HEADER:
        raise CdcProtocolError("truncated CDC fixed header")
    header_size, payload_size, reserved, kind = struct.unpack_from(">IIII", frame)
    total = header_size + payload_size
    if header_size < FIXED_HEADER or total != len(frame):
        raise CdcProtocolError("CDC frame length does not match header")
    op = RECORD_TYPES.get(kind)
    if op is None:
        raise CdcProtocolError(f"unknown CDC record type {kind}")
    header = memoryview(frame)[FIXED_HEADER:header_size]
    payload = memoryview(frame)[header_size:]
    record: dict[str, Any] = {"op": op, "reserved": reserved}
    if kind in _OP_TYPES:
        _require_header(header, 16, op)
        lsn, tx_id, label = struct.unpack_from(">Qii", header)
        record.update(lsn=lsn, tx_id=tx_id, label=label)
        columns = columns_by_label.get(label)
        if columns is None:
            raise CdcProtocolError(f"operation references unknown capture label {label}")
        _operation_row(record, payload, columns, null_byte, frame if defer_rows else None)
    elif kind == 1:
        _require_header(header, 24, op)
        lsn, tx_id, timestamp, user_id = struct.unpack_from(">Qiqi", header)
        record.update(lsn=lsn, tx_id=tx_id, timestamp=timestamp, user_id=user_id)
    elif kind == 2:
        _require_header(header, 20, op)
        lsn, tx_id, timestamp = struct.unpack_from(">Qiq", header)
        record.update(lsn=lsn, tx_id=tx_id, timestamp=timestamp)
    elif kind in {3, 62}:
        _require_header(header, 12, op)
        lsn, tx_id = struct.unpack_from(">Qi", header)
        record.update(lsn=lsn, tx_id=tx_id)
    elif kind == 119:
        _require_header(header, 16, op)
        lsn, tx_id, label = struct.unpack_from(">Qii", header)
        record.update(lsn=lsn, tx_id=tx_id, user_id=label, capture_label=label)
    elif kind == 200:
        _require_header(header, 4, op)
        record.update(label=struct.unpack_from(">i", header)[0], metadata=bytes(payload))
    elif kind == 201:
        _require_header(header, 8, op)
        record["lsn"] = struct.unpack_from(">Q", header)[0]
    elif kind == 202:
        _require_header(header, 8, op)
        record["flags"], record["error"] = struct.unpack_from(">ii", header)
    if payload and kind not in _OP_TYPES and kind != 200:
        record["payload"] = bytes(payload)
    return record


def decode_deferred(record: dict) -> dict:
    # Docstring: Decode in place the values decode_frame(defer_rows=True) left in ``record``,
    # as decode_frame would have, raising as it would; a record without any is left as it is.

    deferred = record.get(DEFERRED_ROW)
    if deferred is None:
        return record
    frame, columns, null_byte = deferred
    header_size = struct.unpack_from(">I", frame)[0]
    _operation_row(record, memoryview(frame)[header_size:], columns, null_byte)
    # Only once decoded: a failure names the frame it failed on.
    del record[DEFERRED_ROW]
    return record


def frame_log_file(frame: bytes) -> int | None:
    # Docstring: Return the logical log file a data frame's LSN names, when discoverable.
    #
    # Only operation frames carry an LSN, and a frame that failed to decode may be
    # malformed in other ways, so this reports ``None`` rather than raising when the
    # position cannot be read. Callers use it to attribute an undecodable record to
    # the log file it came from.

    if len(frame) < FIXED_HEADER:
        return None
    header_size, _, _, kind = struct.unpack_from(">IIII", frame)
    # The frame's own length too, not only what its header declares: cut short, it raised.
    if kind not in _OP_TYPES or header_size < FIXED_HEADER + 16 or len(frame) < FIXED_HEADER + 8:
        return None
    return struct.unpack_from(">Q", frame, FIXED_HEADER)[0] >> 32


def _operation_row(
    record: dict,
    payload: memoryview,
    columns: tuple[ColumnDescriptor, ...],
    null_byte: str,
    deferred_frame: bytes | None = None,
) -> None:
    # Docstring: Decode an operation's row into ``record``, with "nul" naming the columns
    # string.null.byte changed a value of: an index-ordered snapshot can't place the change
    # by them, as the SQLI client tells its reads. Given its ``deferred_frame``, leave it for
    # decode_deferred instead (decode_frame's defer_rows).

    if deferred_frame is not None:
        record[DEFERRED_ROW] = (deferred_frame, columns, null_byte)
        return
    altered: list[str] = []
    record["row"] = decode_row(payload, columns, null_byte=null_byte, altered=altered)
    if altered:
        record["nul"] = altered


def decode_row(
    payload: memoryview,
    columns: Iterable[ColumnDescriptor],
    *,
    null_byte: str = "keep",
    altered: list[str] | None = None,
) -> dict[str, Any]:
    # Docstring: The row's values; ``altered`` gets the columns string.null.byte changed.

    offset, row = 0, {}
    for column in columns:
        try:
            value, consumed = _decode_value_bytes(payload[offset:], column)
        except (CdcProtocolError, UnicodeDecodeError, ArithmeticError) as error:
            # A DATE past the calendar (OverflowError) or a DECIMAL past its precision
            # (decimal.InvalidOperation) are bytes of another row, as a bad length is.
            # UnicodeDecodeError is raised by the text branches of decode_value
            # and is not a CdcProtocolError, so catching only the latter let a
            # bare codec error escape without naming the column or offset -- the
            # two facts needed to tell a genuine encoding mismatch apart from a
            # payload that does not belong to this row at all. Re-raise both with
            # that context attached.
            raise CdcProtocolError(
                f"failed to decode CDC column {column.name!r} at payload offset {offset}: {error}"
            ) from error
        if consumed <= 0 or offset + consumed > len(payload):
            raise CdcProtocolError(f"invalid width for CDC column {column.name}")
        row[column.name] = apply_null_byte(value, null_byte)
        if altered is not None and row[column.name] is not value:
            altered.append(column.name)
        offset += consumed
    if offset != len(payload):
        raise CdcProtocolError(f"CDC row has {len(payload) - offset} trailing bytes")
    return row


def apply_null_byte(value: Any, mode: str) -> Any:
    # Docstring: Sanitize a decoded string that contains an embedded NUL (``\\x00``).
    #
    # ``mode`` selects the behaviour (shared by the CDC and snapshot decode paths):
    #
    # - ``"keep"`` -- return the value unchanged; a NUL passes straight through.
    # - ``"null"`` -- a string containing any NUL becomes ``None``. A NUL is genuine
    #   content here (the decoders already trim real padding), so it cannot be
    #   represented as a clean string; ``None`` says so honestly and is detectable
    #   downstream rather than silently altering the value.
    # - ``"empty"`` -- strip the NUL characters, preserving the rest of the string.
    #
    # Non-string values, and NUL-free strings, are returned unchanged regardless of mode.

    if mode == "keep" or not isinstance(value, str) or "\x00" not in value:
        return value
    if mode == "null":
        return None
    return value.replace("\x00", "")


def decode_value(
    data: memoryview, column: ColumnDescriptor, *, null_byte: str = "keep"
) -> tuple[Any, int]:
    value, consumed = _decode_value_bytes(data, column)
    return apply_null_byte(value, null_byte), consumed


# pylint: disable-next=too-many-branches,too-many-statements
def _decode_value_bytes(data: memoryview, column: ColumnDescriptor) -> tuple[Any, int]:
    kind = column.type_name.upper().split("(", 1)[0].strip()
    if kind in {"SMALLINT", "INT2"}:
        value = _unpack(">h", data)
        return (None if value == -(1 << 15) else value), 2
    if kind in {"INTEGER", "INT", "SERIAL"}:
        value = _unpack(">i", data)
        return (None if value == -(1 << 31) else value), 4
    if kind in {"BIGINT", "BIGSERIAL"}:
        value = _unpack(">q", data)
        return (None if value == -(1 << 63) else value), 8
    if kind == "DATE":
        value = _unpack(">i", data)
        if value == -(1 << 31):
            return None, 4
        # Informix day zero is 1899-12-31. The native conversion adds
        # 693594 to a zero-based Julian-day value; Python ordinals are one-based.
        return date(1, 1, 1) + timedelta(days=value + 693594), 4
    if kind in {"FLOAT", "DOUBLE", "DOUBLE PRECISION"}:
        _need(data, 8)
        if bytes(data[:8]) == b"\xff" * 8:
            return None, 8
        value = _unpack(">d", data)
        return value, 8
    if kind in {"REAL", "SMALLFLOAT"}:
        _need(data, 4)
        if bytes(data[:4]) == b"\xff" * 4:
            return None, 4
        value = _unpack(">f", data)
        return value, 4
    if kind in {"BOOLEAN", "BOOL"}:
        _need(data, 2)
        null_flag = data[0]
        marker = struct.unpack_from(">b", data, 1)[0]
        if null_flag == 1:
            return None, 2
        if null_flag != 0:
            raise CdcProtocolError(f"invalid boolean null flag {null_flag}")
        if marker not in {0, 1}:
            raise CdcProtocolError(f"invalid boolean marker {marker}")
        return bool(marker), 2
    if kind in {"CHAR", "NCHAR"}:
        _need(data, column.length)
        # A NULL has no flag of its own: a change record carries it as a NUL followed by
        # spaces (probed on 14.10: 00 20 20 ... for a NULL CHAR(8)), as a query result
        # does, and an empty value as spaces. Told here, so that it is a NULL under every
        # string.null.byte mode.
        if column.length and data[0] == 0:
            return None, column.length
        return bytes(data[: column.length]).decode(column.encoding).rstrip(" "), column.length
    if kind in {"VARCHAR", "NVARCHAR"}:
        _need(data, 1)
        length = int(data[0])
        if length == 1:
            _need(data, 2)
            if data[1] == 0:
                return None, 2
        _need(data, length + 1)
        return bytes(data[1 : length + 1]).decode(column.encoding), length + 1
    if kind == "LVARCHAR":
        _need(data, 3)
        length = struct.unpack_from(">h", data)[0]
        # The length counts the null flag that follows it, so it is never below one. A
        # frame that says otherwise, flags a value with a payload as NULL, or carries an
        # unknown flag is not an LVARCHAR: it fails here, as a BOOLEAN with a bad flag
        # does, so that a read of a reused log is told from a real value.
        if length < 1:
            raise CdcProtocolError(f"invalid LVARCHAR length {length}")
        _need(data, length + 2)
        # The flag is 0 for a value of any length and 1 for a NULL (probed on 14.10:
        # 00 06 00 "hello", 00 29 00 and forty characters, 00 01 00 for an empty value,
        # 00 01 01 for a NULL).
        flag = data[2]
        if flag not in {0, 1}:
            raise CdcProtocolError(f"invalid LVARCHAR null flag {flag}")
        if flag == 1 and length != 1:
            raise CdcProtocolError("null LVARCHAR has a payload")
        if length == 1:
            return (None if flag else ""), 3
        return bytes(data[3 : length + 2]).decode(column.encoding), length + 2
    if kind in {"DECIMAL", "NUMERIC", "MONEY"}:
        if column.precision is None or column.scale is None:
            raise UnsupportedCdcType(f"{kind} requires precision and scale metadata")
        size = (column.precision + (column.scale & 1) + 3) // 2
        _need(data, size)
        return decode_packed_decimal(bytes(data[:size]), column.precision, column.scale), size
    if kind in {"INT8", "SERIAL8"}:
        _need(data, 10)
        sign = struct.unpack_from(">h", data)[0]
        if sign == 0:
            return None, 10
        if sign not in {-1, 1}:
            raise CdcProtocolError(f"invalid {kind} sign word {sign}")
        low = struct.unpack_from(">I", data, 2)[0]
        high = struct.unpack_from(">I", data, 6)[0]
        magnitude = (high << 32) | low
        if magnitude > 1 << 63 or (sign == 1 and magnitude == 1 << 63):
            raise CdcProtocolError(f"{kind} magnitude exceeds signed int64")
        return (-magnitude if sign == -1 else magnitude), 10
    if kind == "DATETIME":
        return _decode_datetime(data, column)
    if kind == "INTERVAL":
        return decode_interval(data, column.length)
    if kind in {"BYTE", "TEXT", "BLOB", "CLOB", "UDT", "ROW", "SET", "LIST"}:
        raise UnsupportedCdcType(f"{kind} is not supported by the IBM capture-column path")
    raise UnsupportedCdcType(f"unsupported CDC type {column.type_name}")


def _unpack(fmt: str, data: memoryview):
    size = struct.calcsize(fmt)
    _need(data, size)
    return struct.unpack_from(fmt, data)[0]


def decode_packed_decimal(data: bytes, precision: int, scale: int) -> Decimal | None:
    # Docstring: A packed DECIMAL(precision, scale) (scale 0xFF: floating), refused when
    # its digits don't fit the type. Informix stores no value that doesn't (a DECIMAL(4)
    # of 1.23456 is 1.235, live-checked), but the wire has room for more: the exponent
    # byte goes past the integer digits, the last byte past the scale. A record a reused
    # log replays, read under this column's layout, fails on them (message 11), not
    # rounded or past the type into Spark.

    value = _packed_decimal_value(data, precision, scale)
    if value is None:
        return None
    with localcontext() as context:
        context.prec = 46
        if scale == 0xFF:
            if len(value.normalize().as_tuple().digits) > precision:
                raise CdcProtocolError(f"packed decimal {value} exceeds DECIMAL({precision})")
            return value
        if not value:
            # A zero fits every DECIMAL, whatever exponent the wire gives it: read by its
            # exponent, a zero of DECIMAL(p,p) could look past the integer digits it has none of.
            return Decimal(0).quantize(Decimal(1).scaleb(-scale))
        result = None
        if value.adjusted() < precision - scale:
            result = value.quantize(Decimal(1).scaleb(-scale))
        if result != value:
            raise CdcProtocolError(f"packed decimal {value} exceeds DECIMAL({precision},{scale})")
        return result


def _packed_decimal_value(data: bytes, precision: int, scale: int) -> Decimal | None:
    # Docstring: The exact value of a packed decimal, every digit the wire holds.

    variable_scale = scale == 0xFF
    if not 1 <= precision <= 38 or not (variable_scale or 0 <= scale <= precision):
        raise UnsupportedCdcType(f"invalid DECIMAL({precision},{scale}) metadata")
    expected = (precision + (scale & 1) + 3) // 2
    if len(data) != expected:
        raise CdcProtocolError(f"packed decimal is {len(data)} bytes, expected {expected}")
    if data[:2] == b"\0\0":
        return None
    positive = bool(data[0] & 0x80)
    header = data[0] if positive else data[0] ^ 0x7F
    exponent = (header & 0x7F) - 64
    digits = list(data[1:])
    if any(digit > 99 for digit in digits):
        raise CdcProtocolError("packed decimal contains a base-100 digit above 99")
    if not positive:
        carrying = False
        for index in range(len(digits) - 1, -1, -1):
            digit = digits[index]
            if not carrying and digit == 0:
                continue
            digits[index] = (100 if not carrying else 99) - digit
            carrying = True
    with localcontext() as context:
        context.prec = max(precision + 8, 46)
        value = sum(
            Decimal(digit) * (Decimal(100) ** (exponent - index - 1))
            for index, digit in enumerate(digits)
        )
        return value if positive else -value


def datetime_size(qualifier: int) -> int:
    # Docstring: The packed width of a DATETIME of ``qualifier`` (start << 8 | end), as its
    # decoder reads it: shared with the SQLI tuple layout, which sized it on its own.

    start, end = (qualifier >> 8) & 0xF, qualifier & 0xF
    codes = (0, 2, 4, 6, 8, 10)
    if start not in codes or end not in {*codes, 11, 12, 13, 14, 15} or end < start:
        raise UnsupportedCdcType(f"unsupported DATETIME qualifier {start} TO {end}")
    # Two digits a field from start to SECOND at most, YEAR's two more, then the fraction.
    digits = min(end, 10) - start + 2 + (2 if start == 0 else 0) + max(0, end - 10)
    return 1 + (digits + 1) // 2


def _decode_datetime(
    data: memoryview, column: ColumnDescriptor
) -> tuple[datetime | str | None, int]:
    qualifier = column.length
    size = datetime_size(qualifier)
    start, end = (qualifier >> 8) & 0xF, qualifier & 0xF
    codes = (0, 2, 4, 6, 8, 10)
    selected = [code for code in codes if start <= code <= min(end, 10)]
    widths = {0: 4, 2: 2, 4: 2, 6: 2, 8: 2, 10: 2}
    fraction_digits = max(0, end - 10)
    _need(data, size)
    raw = bytes(data[:size])
    if raw[:2] == b"\0\0":
        return None, size
    if not raw[0] & 0x80:
        raise CdcProtocolError("DATETIME packed value must be non-negative")
    groups = raw[1:]
    if any(group > 99 for group in groups):
        raise CdcProtocolError("DATETIME contains a base-100 group above 99")
    exponent = (raw[0] & 0x7F) - 64
    whole_groups = sum(widths[code] for code in selected) // 2
    grid = whole_groups + (fraction_digits + 1) // 2
    # ``groups`` is a fixed-width, left-aligned mantissa -- most significant *non-zero*
    # base-100 group first, ``exponent`` giving that group's base-100 place -- exactly as
    # decode_packed_decimal reads a DECIMAL. Reconstruct the fixed [whole | fraction] grid
    # by shifting the mantissa back right over the leading zero groups normalization
    # stripped. ``exponent`` can be <= 0 for a sub-unit value (e.g. 00:00:00.00042 in a
    # HOUR TO FRACTION column, whose whole groups and first fraction group are all zero);
    # only ``exponent > whole_groups`` -- more integer groups than the qualifier admits --
    # is a true overflow.
    if exponent > whole_groups:
        raise CdcProtocolError(f"DATETIME exponent {exponent} exceeds its qualifier width")
    combined = [0] * (whole_groups - exponent) + list(groups)
    # A non-zero group shifted past the fraction's resolution would be a value finer than
    # the qualifier -- silent data loss rather than a decode we can trust. So would the low
    # digit of an odd fraction's last group, which FRACTION(1), (3) and (5) leave unused.
    odd = combined[grid - 1 : grid] if fraction_digits % 2 else []
    if any(combined[grid:]) or any(group % 10 for group in odd):
        raise CdcProtocolError(
            f"DATETIME value carries more precision than its {start} TO {end} qualifier"
        )
    digits = "".join(f"{group:02d}" for group in combined[:grid])[
        : whole_groups * 2 + fraction_digits
    ]
    values, position = {}, 0
    for code in selected:
        width = widths[code]
        values[code] = int(digits[position : position + width])
        position += width
    fraction = digits[position:]
    return _render_datetime(values, fraction, start, fraction_digits, digits), size


def _render_datetime(
    values: dict[int, int], fraction: str, start: int, fraction_digits: int, source: str
) -> datetime | str:
    # Docstring: Validate DATETIME fields and render them as every decode path does.
    #
    # A qualifier holding year, month and day becomes a ``datetime``; an HOUR-anchored one
    # the text ``HH:MM:SS[.f]``; any other the labelled ``MONTH=05:DAY=15`` form.
    # ``source`` names the value in errors.

    selected = sorted(values)
    widths = {0: 4, 2: 2, 4: 2, 6: 2, 8: 2, 10: 2}
    ranges = {
        0: (1, 9999),
        2: (1, 12),
        4: (1, 31),
        6: (0, 23),
        8: (0, 59),
        10: (0, 59),
    }
    for code, value in values.items():
        minimum, maximum = ranges[code]
        if not minimum <= value <= maximum:
            raise CdcProtocolError(f"invalid DATETIME field {code} value {value} in {source}")
    if 2 in values and 4 in values:
        maximum_day = {
            1: 31,
            2: 29,
            3: 31,
            4: 30,
            5: 31,
            6: 30,
            7: 31,
            8: 31,
            9: 30,
            10: 31,
            11: 30,
            12: 31,
        }[values[2]]
        if values[4] > maximum_day:
            raise CdcProtocolError(f"invalid DATETIME calendar fields {source}")
    if {0, 2, 4}.issubset(values):
        try:
            decoded = datetime(
                values[0],
                values[2],
                values[4],
                values.get(6, 0),
                values.get(8, 0),
                values.get(10, 0),
                int((fraction + "000000")[:6] or 0),
            )
        except ValueError as exc:
            raise CdcProtocolError(f"invalid DATETIME calendar fields {source}") from exc
        # Year 1 (e.g. the 0001-01-01 00:00:00 sentinel) sits adjacent to
        # ``datetime.min``. PySpark converts a TimestampType value with
        # ``datetime.astimezone()``, which subtracts the session UTC offset and
        # overflows below ``datetime.min`` for a naive year-1 value, failing the read.
        # Attaching UTC makes ``astimezone(UTC)`` a true no-op, so 0001-01-01T00:00:00Z
        # passes through into the DataFrame intact. Safe because Informix DATETIME
        # carries no timezone, so treating the wall clock as UTC preserves its value.
        # Year 9999 too: 9999-12-31, the usual end-of-time sentinel, overflowed above
        # ``datetime.max`` in a zone behind UTC.
        if values[0] <= 1 or values[0] >= 9999:
            decoded = decoded.replace(tzinfo=timezone.utc)
        return decoded
    if start == 6:
        rendered = ":".join(f"{values[code]:0{widths[code]}d}" for code in selected)
        if fraction:
            rendered += f".{fraction}"
        return rendered
    labels = {0: "YEAR", 2: "MONTH", 4: "DAY", 6: "HOUR", 8: "MINUTE", 10: "SECOND"}
    rendered = ":".join(f"{labels[code]}={values[code]:0{widths[code]}d}" for code in selected)
    if fraction:
        rendered += f":FRACTION({fraction_digits})={fraction}"
    return rendered


def datetime_from_text(text: str, qualifier: int) -> datetime | str:
    # Docstring: The value the packed decoder yields, for a DATETIME written as its literal.
    #
    # UNLOAD and HPL write a DATETIME as its literal text in the column's qualifier
    # ("2024-05-15 10:30:00.12345", "10:30:00", "05-15"): the qualifier's fields in order,
    # each after its literal separator, then ".fraction". Rendering them as
    # _decode_datetime does keeps a file-sourced snapshot row identical to a live snapshot
    # or CDC row. Text in any other shape, or with more fraction digits than the qualifier
    # holds, fails rather than being read as the nearest value.

    start, end = (qualifier >> 8) & 0xF, qualifier & 0xF
    codes = (0, 2, 4, 6, 8, 10)
    if start not in codes or end not in {*codes, 11, 12, 13, 14, 15} or end < start:
        raise UnsupportedCdcType(f"unsupported DATETIME qualifier {start} TO {end}")
    selected = [code for code in codes if start <= code <= min(end, 10)]
    fraction_digits = max(0, end - 10)
    pattern = "".join(
        ("" if code == start else _DATETIME_TEXT_SEPARATORS[code])
        + ("([0-9]{1,4})" if code == 0 else "([0-9]{1,2})")
        for code in selected
    ) + (r"\.([0-9]+)" if fraction_digits else "")
    match = re.fullmatch(pattern, text.strip())
    if match is None:
        raise CdcProtocolError(
            f"DATETIME text {text!r} does not match its {start} TO {end} qualifier"
        )
    groups = match.groups()
    values = {code: int(group) for code, group in zip(selected, groups)}
    fraction = groups[-1] if fraction_digits else ""
    if len(fraction) > fraction_digits:
        raise CdcProtocolError(
            f"DATETIME text {text!r} carries more precision than its {start} TO {end} qualifier"
        )
    fraction = fraction.ljust(fraction_digits, "0")
    return _render_datetime(values, fraction, start, fraction_digits, repr(text))


# The separator a DATETIME literal writes before each field after its first.
_DATETIME_TEXT_SEPARATORS = {2: "-", 4: "-", 6: " ", 8: ":", 10: ":"}


# INTERVAL qualifier field codes: YEAR, MONTH | DAY, HOUR, MINUTE, SECOND, then
# FRACTION(n) as 10 + n. The separator written before each field after the first.
_INTERVAL_SEPARATORS = {2: "-", 6: " ", 8: ":", 10: ":"}
_INTERVAL_FIELD_LIMITS = {2: 12, 6: 24, 8: 60, 10: 60}


def interval_layout(qualifier: int) -> tuple[tuple[int, ...], int, int] | None:
    # Docstring: Split an INTERVAL qualifier into ``(fields, leading_digits, fraction)``.
    #
    # ``qualifier`` is the syscolumns.collength layout, which SQLI result descriptors
    # carry too: total digits in the high byte, then the start and end field codes in
    # the low byte's nibbles (``DAY(3) TO SECOND`` is 0x094a). ``FRACTION TO
    # FRACTION(n)`` starts at code 12 whatever n is, so its end code 10 + n can sit below
    # its start (0x01cb for n = 1); it has no fields, only the fraction. Returns None for
    # a qualifier no INTERVAL can have, such as one mixing YEAR-MONTH and DAY-TIME fields.

    total, start, end = (qualifier >> 8) & 0xFF, (qualifier >> 4) & 0xF, qualifier & 0xF
    if start == 12:
        return ((), 0, end - 10) if 11 <= end <= 15 and total == end - 10 else None
    if start in (0, 2):
        if end not in (0, 2) or end < start:
            return None
    elif start not in (4, 6, 8, 10) or end not in (4, 6, 8, 10, 11, 12, 13, 14, 15):
        return None
    if end < start:
        return None
    fields = tuple(range(start, min(end, 10) + 1, 2))
    fraction = end - 10 if end > 10 else 0
    leading = total - 2 * (len(fields) - 1) - fraction
    if not 1 <= leading <= 9:
        return None
    return fields, leading, fraction


def decode_interval(data: memoryview, qualifier: int) -> tuple[str | None, int]:
    # Docstring: Decode a packed INTERVAL into Informix's literal text, e.g. ``-5 10:30:00.250``.
    #
    # An INTERVAL is stored as a signed packed DECIMAL whose digits are its fields run
    # together on a fixed grid: the decimal point always follows the SECOND position,
    # whatever the qualifier's last field, so ``HOUR TO MINUTE`` holds 10:30 as 103000 and
    # ``YEAR TO MONTH`` holds 1-02 as 10200000000 (measured on Informix 14.10). The text
    # gives the first field without padding, the rest two digits each, and the fraction
    # at its declared width, with ``-`` before a negative interval -- Informix's own
    # rendering, trimmed. ``FRACTION TO FRACTION(n)`` has no field before the point and
    # renders as ``.016`` or ``-.016``. Delta tables cannot store Spark's interval types,
    # so this text is what lands.

    layout = interval_layout(qualifier)
    if layout is None:
        raise UnsupportedCdcType(f"unsupported INTERVAL qualifier 0x{qualifier:04x}")
    fields, leading, fraction = layout
    total = (qualifier >> 8) & 0xFF
    size = (total + (fraction & 1) + 3) // 2
    _need(data, size)
    # Not decode_packed_decimal: the fields' grid puts more integer digits on the wire
    # than the qualifier counts (HOUR TO MINUTE's 10:30 is 103000).
    value = _packed_decimal_value(bytes(data[:size]), total, fraction)
    if value is None:
        return None, size
    with localcontext() as context:
        context.prec = 46
        try:
            exact = value == value.quantize(Decimal(1).scaleb(-fraction))
        except InvalidOperation as error:  # more digits than an INTERVAL has: corrupt bytes
            raise CdcProtocolError(f"INTERVAL holds more digits than it can: {value}") from error
        if not exact:
            # Rounded, SECOND TO SECOND's 12.60 read as 13.
            raise CdcProtocolError(f"INTERVAL holds digits below its fraction: {value}")
    negative = value < 0
    magnitude = -value if negative else value
    text = "-" if negative and magnitude else ""
    if not fields:
        if int(magnitude):
            raise CdcProtocolError(f"INTERVAL holds digits above its fraction: {value}")
    else:
        whole, below = divmod(int(magnitude), 10 ** (10 - fields[-1]))
        if below:
            raise CdcProtocolError(f"INTERVAL holds digits below its last field: {value}")
        parts = []
        for code in reversed(fields[1:]):
            whole, part = divmod(whole, 100)
            if part >= _INTERVAL_FIELD_LIMITS[code]:
                raise CdcProtocolError(f"INTERVAL field {code} holds {part}")
            parts.append(f"{_INTERVAL_SEPARATORS[code]}{part:02d}")
        if whole >= 10**leading:
            raise CdcProtocolError(f"INTERVAL leading field {whole} exceeds {leading} digits")
        text += str(whole) + "".join(reversed(parts))
    if fraction:
        text += "." + str(int((magnitude - int(magnitude)).scaleb(fraction))).zfill(fraction)
    return text, size


def _need(data: memoryview, size: int) -> None:
    if size < 0 or len(data) < size:
        raise CdcProtocolError(f"truncated CDC value: need {size}, have {len(data)}")


def _require_header(header: memoryview, size: int, op: str) -> None:
    # IBM's record classes consume only the known prefix from ByteBuffer and
    # deliberately tolerate server-version-specific header extensions.
    if len(header) < size:
        raise CdcProtocolError(f"{op} header is {len(header)} bytes, expected at least {size}")


__all__ = [
    "CdcFrameParser",
    "CdcProtocolError",
    "ColumnDescriptor",
    "OpenTransactionRecords",
    "UnsupportedCdcType",
    "datetime_from_text",
    "apply_null_byte",
    "cdc_routine",
    "DEFERRED_ROW",
    "decode_deferred",
    "decode_frame",
    "decode_interval",
    "interval_layout",
    "metadata_column_names",
    "decode_packed_decimal",
    "decode_row",
    "decode_value",
    "frame_log_file",
    "validate_snapshot_arity",
]
