"""How a .unl or HPL DELIMITED extract's fields are told apart: delimiter, escape, NULL."""

from __future__ import annotations

import math

from databricks.labs.community_connector.sources.informix.informix_filters import (
    _float32,
)
from databricks.labs.community_connector.sources.informix.informix_options import (
    _UNL_DEFAULT_DELIMITER,
    _UNL_DEFAULT_ESCAPE,
    _UNL_DELIMITER_OPTION,
    _UNL_ESCAPE_OPTION,
    _UNL_NO_ESCAPE,
    InformixError,
    _m,
)


def _unl_char(value: object, name: str, *, allow_empty: bool) -> str:
    # Docstring: Validate a `.unl`/HPL delimiter or escape option to a single character.
    #
    # HPL and UNLOAD field delimiters and escape characters are each one character. A
    # multi-character value is a configuration error, caught eagerly rather than silently
    # truncated. The escape takes ``none`` (``allow_empty``), which disables escape
    # processing for an HPL extract that writes no escapes: given as "", which a form sends
    # for a field nobody filled in, it turned escaping off on every load of the connection.

    text = "" if value is None else str(value)
    if allow_empty and text.lower() == _UNL_NO_ESCAPE:
        return ""
    if text == "":
        # 359: Option '{}' must be a single character
        raise ValueError(_m(359, name))
    if len(text) != 1:
        # 360: Option '{}' must be a single character, got {!r}
        raise ValueError(_m(360, name, text))
    if text in ("\n", "\r"):
        # 512: Option '{}' cannot be a line break ({!r}): records end at a newline whatever the
        # options say, so as a delimiter or escape it splits or merges them
        raise ValueError(_m(512, name, text))
    return text


def _validate_unl_field_format(options: dict[str, str]) -> None:
    # Docstring: Eagerly validate the connection-scope `.unl`/HPL delimiter and escape options.
    #
    # Table-scope overrides are validated the same way at resolve time by
    # ``_unl_field_format``; this catches a bad connection default at construction.

    delimiter = _unl_char(
        options.get(_UNL_DELIMITER_OPTION, _UNL_DEFAULT_DELIMITER),
        _UNL_DELIMITER_OPTION,
        allow_empty=False,
    )
    escape = _unl_char(
        options.get(_UNL_ESCAPE_OPTION, _UNL_DEFAULT_ESCAPE),
        _UNL_ESCAPE_OPTION,
        allow_empty=True,
    )
    if escape and escape == delimiter:
        # 259: Options '{}' and '{}' must differ
        raise ValueError(_m(259, _UNL_DELIMITER_OPTION, _UNL_ESCAPE_OPTION))


class _UnloadEmpty(str):
    # Docstring: An UNLOAD field that was one escaped space, which is how UNLOAD writes an
    # empty VARCHAR, NVARCHAR or LVARCHAR (probed on 14.10: ``|\ |`` for '', ``| |`` for
    # one blank, ``||`` for a NULL). It is the space it decodes to for every other use.
    pass


def _parse_unload_fields(
    line: str,
    *,
    delimiter: str = _UNL_DEFAULT_DELIMITER,
    escape: str = _UNL_DEFAULT_ESCAPE,
    fields: int | None = None,
) -> list[str]:
    # Docstring: Split one UNLOAD / HPL DELIMITED record into raw field strings.
    #
    # Delimited with a single-character field ``delimiter`` (``|`` for UNLOAD) and, when
    # ``escape`` is non-empty (backslash for UNLOAD), backslash-style escaping: ``<esc>n``/
    # ``<esc>r``/``<esc>t`` decode to the control chars and ``<esc><other>`` to the literal
    # char. UNLOAD terminates each record with a trailing delimiter and HPL DELIMITED does
    # not; both are handled -- a line ending in the delimiter yields no spurious trailing
    # field (the final ``value`` is empty and dropped) and a line without one still yields
    # its last field. An empty field is the empty string here -- ``_unload_value`` maps it
    # to NULL (both writers render NULL as an empty field). An empty ``escape`` disables
    # escape processing (raw split on the delimiter), for an HPL job that writes no escapes.

    values: list[str] = []
    value: list[str] = []
    escaped = False
    # Whether the field so far is one escaped space and nothing else: UNLOAD's form of
    # an empty VARCHAR or LVARCHAR (see _UnloadEmpty).
    empty = False

    def field() -> str:
        return _UnloadEmpty(" ") if empty else "".join(value)

    def escaped_at(index: int) -> bool:
        # Whether an odd run of escapes precedes line[index], making it data.
        run = 0
        while index - run > 0 and line[index - run - 1] == escape:
            run += 1
        return run % 2 == 1

    # The line's own terminator only, where the caller left it on. A newline or carriage
    # return after an escape is data: an HPL record has no trailing delimiter, so its last
    # value can end in one, and the record splitter has taken the terminator off already.
    for terminator in ("\n", "\r"):
        if line.endswith(terminator) and not (escape and escaped_at(len(line) - 1)):
            line = line[:-1]
    for character in line:
        if escape and escaped:
            # An escaped delimiter or escape is itself, whatever its letter names otherwise;
            # an escaped space, under a space delimiter, that delimiter, not the empty value.
            empty = character == " " and not value and delimiter != " "
            value.append(
                character
                if character in (delimiter, escape)
                else {"n": "\n", "r": "\r", "t": "\t"}.get(character, character)
            )
            escaped = False
        elif escape and character == escape:
            escaped = True
        elif character == delimiter:
            values.append(field())
            value, empty = [], False
        else:
            empty = False
            value.append(character)
    if escape and escaped:
        # 452: An UNLOAD record ends in a lone escape character '{}': the extract is cut
        # short, or was written with another escape
        raise InformixError(_m(452, escape))
    # Short of ``fields``, an empty final field is real: HPL writes no trailing delimiter,
    # so a NULL last column leaves the record ending in a delimiter, as UNLOAD's does.
    if value or (fields is not None and len(values) < fields):
        values.append(field())
    return values


def _unload_float(text: str, type_name: str, single: bool) -> float:
    # Docstring: An UNLOAD float field; a SMALLFLOAT's in its 32 bits, as SQLI and CDC give it,
    # not the 9 digits UNLOAD writes (0.1 as 0.100000001): HASH read those digits, and a
    # SMALLFLOAT key hashed apart from its CDC changes. A finite one past 32 bits is no
    # SMALLFLOAT's.

    value = float(text)
    if math.isinf(value) and "inf" not in text.lower():
        # A number past a double's range, read as infinity: 1e400 passed for "inf".
        # 470: UNLOAD value {!r} in snapshot.source is not a finite number, which no
        # Informix {} column holds
        raise InformixError(_m(470, text, type_name))
    if not single or not math.isfinite(value):
        return value
    rounded = _float32(value) if abs(value) < 3.5e38 else math.inf
    if not math.isfinite(rounded):
        # 470: UNLOAD value {!r} in snapshot.source is not a finite number, which no
        # Informix {} column holds
        raise InformixError(_m(470, text, type_name))
    return rounded
