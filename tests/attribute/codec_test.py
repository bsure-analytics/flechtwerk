import ast
import base64
import json
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, localcontext
from pathlib import Path
from zoneinfo import TZPATH, ZoneInfo

import pytest

import flechtwerk.attribute as package
from flechtwerk.attribute import (
    ANY,
    BYTES,
    DATE,
    DATETIME,
    DECIMAL,
    DICT,
    LIST,
    SET,
    TIME,
    TIMEDELTA,
    ZONE_INFO,
    Attribute,
    Codec,
    Record,
    codec,
)


def test_datetime_from_iso_utc_round_trip():
    original = "2024-06-15T14:30:45.123456Z"
    decoded = DATETIME.decode(original)
    assert decoded == datetime(2024, 6, 15, 14, 30, 45, 123456, tzinfo=timezone.utc)
    encoded = DATETIME.encode(decoded)
    assert encoded == original


def test_datetime_from_iso_whole_second_round_trip():
    """Whole seconds elide the fraction entirely (`isoformat` defaults)."""
    original = "2024-01-01T00:00:00Z"
    decoded = DATETIME.decode(original)
    assert decoded == datetime(2024, 1, 1, tzinfo=timezone.utc)
    encoded = DATETIME.encode(decoded)
    assert encoded == original


def test_datetime_millisecond_input_normalizes_to_microseconds():
    """Legacy 3-digit fractions decode fine but re-encode at full microsecond
    width — the canonical wire form is `isoformat` defaults, not a fixed
    millisecond `timespec`."""
    decoded = DATETIME.decode("2024-06-15T14:30:45.123Z")
    assert decoded == datetime(2024, 6, 15, 14, 30, 45, 123000, tzinfo=timezone.utc)
    assert DATETIME.encode(decoded) == "2024-06-15T14:30:45.123000Z"


def test_datetime_from_iso_with_offset_round_trip():
    original = "2024-01-01T02:00:00.123456+02:00"
    decoded = DATETIME.decode(original)
    assert decoded == datetime(2024, 1, 1, 2, 0, 0, 123456, tzinfo=timezone(timedelta(hours=2)))
    encoded = DATETIME.encode(decoded)
    assert encoded == original


def test_datetime_from_iso_without_offset_round_trip():
    original = "2024-01-01T02:00:00.123456"
    decoded = DATETIME.decode(original)
    assert decoded == datetime(2024, 1, 1, 2, 0, 0, 123456)
    encoded = DATETIME.encode(decoded)
    assert encoded == original


def test_datetime_zoneinfo_utc_encodes_z():
    """`Z` keys off the zone being UTC, not the concrete tzinfo class —
    `ZoneInfo("UTC")` qualifies just like `timezone.utc`."""
    encoded = DATETIME.encode(datetime(2024, 1, 1, tzinfo=ZoneInfo("UTC")))
    assert encoded == "2024-01-01T00:00:00Z"


def test_datetime_zero_offset_zone_keeps_offset():
    """Europe/London in winter has a zero offset but is not UTC (it names
    itself GMT) — `Z` asserts UTC, so `+00:00` survives verbatim."""
    encoded = DATETIME.encode(datetime(2024, 1, 1, tzinfo=ZoneInfo("Europe/London")))
    assert encoded == "2024-01-01T00:00:00+00:00"


def test_datetime_named_fixed_zero_offset_keeps_offset():
    """Same for a fixed zero offset under a non-UTC name — the discriminator
    is `tzname()`, not the offset."""
    encoded = DATETIME.encode(datetime(2024, 1, 1, tzinfo=timezone(timedelta(0), "GMT")))
    assert encoded == "2024-01-01T00:00:00+00:00"


def test_datetime_from_space_separated_with_offset():
    decoded = DATETIME.decode("2024-01-01 02:00:00+02:00")
    assert decoded == datetime(2024, 1, 1, 2, 0, 0, tzinfo=timezone(timedelta(hours=2)))


def test_datetime_from_space_separated_without_offset():
    decoded = DATETIME.decode("2024-01-01 02:00:00")
    assert decoded == datetime(2024, 1, 1, 2, 0, 0)


def test_date_from_iso_round_trip():
    original = "2026-03-15"
    decoded = DATE.decode(original)
    assert decoded == date(2026, 3, 15)
    encoded = DATE.encode(decoded)
    assert encoded == original


def test_any_encodes_date_as_iso_string():
    """ANY routes datetime.date through DATE.encode."""
    assert ANY.encode(date(2026, 3, 15)) == "2026-03-15"


def test_any_dispatches_datetime_before_date():
    """datetime ⊂ date — ANY must route datetime through DATETIME, not DATE."""
    dt = datetime(2026, 3, 15, 10, 30, tzinfo=timezone.utc)
    assert ANY.encode(dt) == "2026-03-15T10:30:00Z"


def test_time_from_iso_round_trip():
    original = "13:30:00"
    decoded = TIME.decode(original)
    assert decoded == time(13, 30)
    encoded = TIME.encode(decoded)
    assert encoded == original


def test_time_from_iso_midnight_round_trip():
    original = "00:00:00"
    decoded = TIME.decode(original)
    assert decoded == time(0, 0, 0)
    encoded = TIME.encode(decoded)
    assert encoded == original


def test_time_from_iso_with_offset_round_trip():
    original = "13:30:00+02:00"
    decoded = TIME.decode(original)
    assert decoded == time(13, 30, tzinfo=timezone(timedelta(hours=2)))
    encoded = TIME.encode(decoded)
    assert encoded == original


def test_time_from_iso_utc_round_trip():
    """Unlike DATETIME, TIME does not map `+00:00` to `Z` — the offset survives verbatim."""
    original = "13:30:00+00:00"
    decoded = TIME.decode(original)
    assert decoded == time(13, 30, tzinfo=timezone.utc)
    encoded = TIME.encode(decoded)
    assert encoded == original


def test_time_from_iso_with_microseconds_round_trip():
    """Like DATETIME, TIME keeps full microseconds and elides the fraction
    entirely when zero (`isoformat` timespec defaults)."""
    original = "23:59:59.123456"
    decoded = TIME.decode(original)
    assert decoded == time(23, 59, 59, 123456)
    encoded = TIME.encode(decoded)
    assert encoded == original


def test_any_encodes_time_as_iso_string():
    """ANY routes datetime.time through TIME.encode."""
    assert ANY.encode(time(13, 30)) == "13:30:00"
    assert ANY.encode(time(0, 0, 0)) == "00:00:00"
    assert ANY.encode(time(23, 59, 59, 123456)) == "23:59:59.123456"


def test_time_rejects_timedelta():
    """TIME is strict — `datetime.timedelta` is a duration, not a time of day.
    Callers that need wall-clock semantics must convert at the application
    boundary."""
    import pytest

    with pytest.raises((AttributeError, TypeError)):
        TIME.encode(timedelta(hours=13, minutes=30))


def test_any_rejects_timedelta():
    """ANY does not dispatch timedelta — its ISO 8601 wire form would read
    back as plain text, so a duration needs an explicit `TIMEDELTA` attribute."""
    import pytest

    with pytest.raises(TypeError, match="no encoder for timedelta"):
        ANY.encode(timedelta(hours=13, minutes=30))


def test_bytes_round_trip():
    original = "SGVsbG8sIEZsZWNodHdlcms="
    decoded = BYTES.decode(original)
    assert decoded == b"Hello, Flechtwerk"
    assert BYTES.encode(decoded) == original


def test_bytes_empty_round_trip():
    """b"" is a legal value, not an absence — the empty string is its wire form."""
    assert BYTES.decode("") == b""
    assert BYTES.encode(b"") == ""


def test_bytes_covers_the_full_octet_range():
    """The whole 0..255 range survives, including the bytes no UTF-8 decoder
    would accept — that is the point of the codec."""
    blob = bytes(range(256))
    assert BYTES.decode(BYTES.encode(blob)) == blob


def test_bytes_encodes_standard_alphabet_with_padding():
    """RFC 4648 §4, not §5: `+` and `/`, and the padding stays. A urlsafe
    variant would be a different codec, not a lenient reading of this one."""
    blob = bytes([0xFB, 0xEF, 0xFF])
    assert BYTES.encode(blob) == "++//"
    assert BYTES.encode(b"A") == "QQ=="
    with pytest.raises(ValueError):
        BYTES.decode("--__")


def test_bytes_rejects_whitespace_and_non_alphabet():
    """`validate=True`: the stdlib default would discard these characters and
    hand back a plausible value — repairing the input, which the framework's
    decoders never do."""
    for wire in ("SGVs bG8=", "SGVsbG8=\n", "*"):
        with pytest.raises(ValueError):
            BYTES.decode(wire)


def test_bytes_rejects_non_canonical_trailing_bits():
    """`"QR=="` decodes to `b"A"` under the stdlib just like `"QQ=="` does.
    Accepting it would make the decoder non-injective, so a decode/re-encode
    cycle would silently rewrite the wire form."""
    assert base64.b64decode("QR==", validate=True) == b"A"
    with pytest.raises(ValueError, match="non-canonical base64"):
        BYTES.decode("QR==")


def test_bytes_rejects_excess_padding_and_trailing_data():
    for wire in ("QUJD=", "QUJDRA==extra"):
        with pytest.raises(ValueError):
            BYTES.decode(wire)


def test_bytes_rejects_non_str_wire_value():
    """JSON only ever yields `str` here; a raw `bytes` would slip past
    `b64decode` itself, so the codec names the type instead."""
    with pytest.raises(TypeError, match="expected a base64 str, got bytes"):
        BYTES.decode(b"QUJD")


def test_bytes_encode_rejects_bytearray_and_memoryview():
    """Exact-type discipline (the int/bool precedent): both encode happily but
    read back as `bytes`, so the codec would not round-trip its own values."""
    for value in (bytearray(b"AB"), memoryview(b"AB")):
        with pytest.raises(AssertionError, match="expected bytes"):
            BYTES.encode(value)  # type: ignore[arg-type]


def test_bytes_encode_rejects_str():
    with pytest.raises(AssertionError, match="expected bytes, got str"):
        BYTES.encode("AB")  # type: ignore[arg-type]


def test_any_rejects_bytes():
    """BYTES is deliberately not wired into the ANY walker: an ANY field would
    encode binary to a base64 string and read it back as that string, with
    nothing on the wire to tell it from text. Binary in a record is an explicit
    `Attribute(name, BYTES)`."""
    with pytest.raises(TypeError, match="no encoder for bytes"):
        ANY.encode(b"AB")


def test_bytes_attribute_round_trips_through_a_record():
    THUMBNAIL = Attribute("thumbnail", BYTES)
    record = Record({THUMBNAIL: b"\x89PNG\r\n\x1a\n"})
    assert record.raw == {"thumbnail": "iVBORw0KGgo="}
    assert json.loads(json.dumps(record.raw)) == record.raw
    assert Record.wrap(record.raw)[THUMBNAIL] == b"\x89PNG\r\n\x1a\n"


def test_bytes_composes_with_the_container_constructors():
    assert LIST(BYTES).encode([b"AB", b"CD"]) == ["QUI=", "Q0Q="]
    assert LIST(BYTES).decode(["QUI=", "Q0Q="]) == [b"AB", b"CD"]
    assert DICT(BYTES).encode({"k": b"AB"}) == {"k": "QUI="}


@pytest.mark.parametrize("key", ["Europe/Berlin", "UTC", "Asia/Kolkata", "America/Argentina/Buenos_Aires"])
def test_zone_info_round_trip(key):
    decoded = ZONE_INFO.decode(key)
    assert decoded == ZoneInfo(key)
    assert ZONE_INFO.encode(decoded) == key


@pytest.mark.parametrize("key", ["Nope/Nope", "", "../etc/passwd", "/etc/localtime", "Europe//Berlin", "+02:00"])
def test_zone_info_rejects_unknown_or_malformed_keys_with_value_error(key):
    """Every failure is a `ValueError` — never `ZoneInfoNotFoundError` (a `KeyError`)."""
    with pytest.raises(ValueError, match="unknown time zone"):
        ZONE_INFO.decode(key)


def test_zone_info_rejects_a_key_in_the_wrong_case():
    """`ZoneInfo("europe/berlin")` succeeds on a case-insensitive filesystem
    (macOS) and fails on Linux — the codec must reject it on both."""
    with pytest.raises(ValueError, match="unknown time zone"):
        ZONE_INFO.decode("europe/berlin")


def test_zone_info_rejects_non_str_wire_value():
    with pytest.raises(TypeError, match="int"):
        ZONE_INFO.decode(1)


def test_zone_info_encode_rejects_fixed_offset_timezone():
    with pytest.raises(AssertionError, match="expected ZoneInfo"):
        ZONE_INFO.encode(timezone.utc)


def test_zone_info_encode_rejects_a_keyless_zone():
    path = next((p for p in map(Path, TZPATH) if (p / "UTC").is_file()), None)
    if path is None:
        pytest.skip("no system tz database on TZPATH")
    with (path / "UTC").open("rb") as f:
        keyless = ZoneInfo.from_file(f)
    with pytest.raises(AssertionError, match="without a key"):
        ZONE_INFO.encode(keyless)


def test_zone_info_attribute_round_trips_through_a_record():
    zone = Attribute("zone", ZONE_INFO)
    record = Record({zone: ZoneInfo("Europe/Berlin")})
    assert record.raw == {"zone": "Europe/Berlin"}
    assert Record.wrap(record.raw)[zone] == ZoneInfo("Europe/Berlin")


def test_any_rejects_zoneinfo():
    """A zone would read back as plain text — binary-style, it needs an explicit `ZONE_INFO` attribute."""
    with pytest.raises(TypeError):
        ANY.encode(ZoneInfo("UTC"))


@pytest.mark.parametrize(
    "wire",
    ["19.99", "0", "1.00", "-1.5", "0.0000001", "100", "-0", "-0.00",
     "123456789012345678901234567890.123456789"],
)
def test_decimal_round_trips_the_wire_form_exactly(wire):
    """Scale and sign are part of the value: every accepted string re-encodes to itself."""
    decoded = DECIMAL.decode(wire)
    assert decoded == Decimal(wire)
    assert DECIMAL.encode(decoded) == wire


def test_decimal_keeps_scale_distinct():
    """`1.0` and `1.00` are equal under `==` but are different representations — both survive."""
    assert DECIMAL.encode(DECIMAL.decode("1.0")) == "1.0"
    assert DECIMAL.encode(DECIMAL.decode("1.00")) == "1.00"


@pytest.mark.parametrize("wire", ["1E+2", "1e2", "1E-7", "+5", "05", ".5", "5.", " 5", "5 ", "1_000", "١٢", "0.50e0"])
def test_decimal_rejects_non_canonical_spellings(wire):
    """`Decimal()` accepts each of these as some other wire string's value — the
    decoder must not, or two wire strings decode to one value."""
    with pytest.raises(ValueError, match="non-canonical decimal"):
        DECIMAL.decode(wire)


@pytest.mark.parametrize("wire", ["NaN", "-NaN", "sNaN", "Infinity", "-Infinity", "inf"])
def test_decimal_rejects_non_finite_values(wire):
    with pytest.raises(ValueError, match="not a finite decimal"):
        DECIMAL.decode(wire)


@pytest.mark.parametrize("wire", ["", "abc", "1.2.3", "1,5", "€1"])
def test_decimal_rejects_garbage_with_value_error(wire):
    """Never `InvalidOperation` — an `ArithmeticError` would slip past `except ValueError`."""
    with pytest.raises(ValueError, match="not a decimal"):
        DECIMAL.decode(wire)


@pytest.mark.parametrize("wire", [19.99, 1999, True, None])
def test_decimal_rejects_a_json_number(wire):
    """A JSON number has already been through `json.loads`; a float there has lost the precision."""
    with pytest.raises(TypeError, match="expected a decimal str"):
        DECIMAL.decode(wire)


def test_decimal_encode_never_uses_an_exponent():
    assert DECIMAL.encode(Decimal("1E-7")) == "0.0000001"
    assert DECIMAL.encode(Decimal("1E+2")) == "100"
    assert DECIMAL.decode(DECIMAL.encode(Decimal("1E+2"))) == Decimal("1E+2")


def test_decimal_encode_ignores_the_context_precision():
    with localcontext() as ctx:
        ctx.prec = 3
        assert DECIMAL.encode(Decimal("123456.789")) == "123456.789"
        assert DECIMAL.decode("123456.789") == Decimal("123456.789")


@pytest.mark.parametrize("value", [19.99, 1999, "19.99"])
def test_decimal_encode_rejects_other_types(value):
    with pytest.raises(AssertionError, match="expected Decimal"):
        DECIMAL.encode(value)  # type: ignore[arg-type]


@pytest.mark.parametrize("value", [Decimal("NaN"), Decimal("sNaN"), Decimal("Infinity")])
def test_decimal_encode_rejects_non_finite_values(value):
    with pytest.raises(AssertionError, match="non-finite"):
        DECIMAL.encode(value)


def test_decimal_attribute_round_trips_through_json():
    price = Attribute("price", DECIMAL)
    record = Record({price: Decimal("0.1") + Decimal("0.2")})
    assert record.raw == {"price": "0.3"}
    wire = json.dumps(record.raw)
    assert wire == '{"price": "0.3"}'
    assert Record.wrap(json.loads(wire))[price] == Decimal("0.3")


def test_decimal_composes_with_the_container_constructors():
    assert LIST(DECIMAL).encode([Decimal("1.50"), Decimal("2")]) == ["1.50", "2"]
    assert SET(DECIMAL).encode({Decimal("2"), Decimal("1.5")}) == ["1.5", "2"]
    assert DICT(DECIMAL).decode({"vat": "0.19"}) == {"vat": Decimal("0.19")}


def test_any_rejects_decimal():
    """A decimal would read back as plain text — it needs an explicit `DECIMAL` attribute."""
    with pytest.raises(TypeError, match="no encoder for Decimal"):
        ANY.encode(Decimal("1.5"))


@pytest.mark.parametrize(("wire", "value"), [
    ("PT0S", timedelta(0)),
    ("PT0.000001S", timedelta(microseconds=1)),
    ("PT0.5S", timedelta(milliseconds=500)),
    ("PT1M", timedelta(minutes=1)),
    ("PT1M30S", timedelta(seconds=90)),
    ("PT1H", timedelta(hours=1)),
    ("P1D", timedelta(days=1)),
    ("P1DT2H3M4.0005S", timedelta(days=1, hours=2, minutes=3, seconds=4, microseconds=500)),
    ("P30D", timedelta(days=30)),
    ("-PT1M30S", timedelta(seconds=-90)),
    ("-P1DT0.000001S", -timedelta(days=1, microseconds=1)),
])
def test_timedelta_round_trips_the_canonical_wire_form_exactly(wire, value):
    assert TIMEDELTA.decode(wire) == value
    assert TIMEDELTA.encode(value) == wire


@pytest.mark.parametrize(("wire", "canonical"), [
    ("-PT0S", "PT0S"),
    ("P0D", "PT0S"),
    ("PT0.500S", "PT0.5S"),
    ("PT1M30.000S", "PT1M30S"),
    ("PT24H", "P1D"),
    ("PT60M", "PT1H"),
    ("PT90S", "PT1M30S"),
    ("PT86400S", "P1D"),
    ("P0DT1H0M0S", "PT1H"),
])
def test_timedelta_accepts_every_spelling_and_encodes_the_canonical_one(wire, canonical):
    """Unlike `DECIMAL`, the decoder is not injective — durations are typed by
    people, and `PT24H` is as legitimate as `P1D`."""
    assert TIMEDELTA.encode(TIMEDELTA.decode(wire)) == canonical


@pytest.mark.parametrize("wire", [
    "", "P", "PT", "-P", "P1DT", "T1H", "1H", "PT1H2D",
    "P1Y", "P1M", "P1W", "P1Y2M3DT4H",
    "PT1.5M", "PT1.5H", "P1.5D", "PT.5S", "PT1.S", "PT1,5S", "PT0.1234567S",
    "+PT1M", "P-1D", "PT-1M", "--PT1M",
    "pt1m", " PT1M", "PT1M ", "PT1M\n", "PT١M",
])
def test_timedelta_rejects_malformed_or_calendar_dependent_durations(wire):
    with pytest.raises(ValueError, match="not an ISO 8601 duration"):
        TIMEDELTA.decode(wire)


@pytest.mark.parametrize("wire", ["P1000000000D", "-P1000000000D", "PT99999999999999999H"])
def test_timedelta_rejects_out_of_range_durations_with_value_error(wire):
    """`timedelta` raises `OverflowError`, which a caller catching `ValueError` would miss."""
    with pytest.raises(ValueError, match="out of range"):
        TIMEDELTA.decode(wire)


@pytest.mark.parametrize("wire", [60, 1.5, None, ["PT1M"]])
def test_timedelta_rejects_non_str_wire_value(wire):
    """A bare number of seconds is exactly the legacy shape this codec replaces."""
    with pytest.raises(TypeError, match="ISO 8601 duration str"):
        TIMEDELTA.decode(wire)


def test_timedelta_encodes_the_extremes():
    assert TIMEDELTA.encode(timedelta.max) == "P999999999DT23H59M59.999999S"
    assert TIMEDELTA.encode(timedelta.min) == "-P999999999D"
    assert TIMEDELTA.decode(TIMEDELTA.encode(timedelta.min)) == timedelta.min
    assert TIMEDELTA.decode(TIMEDELTA.encode(timedelta.max)) == timedelta.max


@pytest.mark.parametrize("value", [60, 60.0, "PT1M", time(0, 1)])
def test_timedelta_encode_rejects_other_types(value):
    with pytest.raises(AssertionError, match="expected timedelta"):
        TIMEDELTA.encode(value)


def test_timedelta_attribute_round_trips_through_json():
    timeout = Attribute("timeout", TIMEDELTA)
    record = Record({timeout: timedelta(seconds=90)})
    assert record.raw == {"timeout": "PT1M30S"}
    assert Record.wrap(json.loads(json.dumps(record.raw)))[timeout] == timedelta(seconds=90)


def test_timedelta_composes_with_the_container_constructors():
    assert LIST(TIMEDELTA).encode([timedelta(hours=1), timedelta(0)]) == ["PT1H", "PT0S"]
    assert SET(TIMEDELTA).encode({timedelta(days=1), timedelta(seconds=1)}) == ["PT1S", "P1D"]
    assert DICT(TIMEDELTA).decode({"poll": "PT5M"}) == {"poll": timedelta(minutes=5)}


def test_codec_module_is_the_complete_catalogue():
    """`flechtwerk.attribute.codec` is the one namespace holding every codec —
    the disambiguating import (`codec.DATE`) must never miss one the package
    exports, or an application with a colliding name has no way to reach it."""
    assert set(codec.__all__) == {
        "ANY", "BOOL", "BYTES", "Codec", "DATE", "DATETIME", "DECIMAL", "DICT", "Decoder", "Encoder",
        "FLOAT", "INT", "LIST", "RECORD", "SET", "STR", "TIME", "TIMEDELTA", "TUPLE", "ZONE_INFO", "record_codec",
    }
    package_codecs = {name for name in package.__all__ if isinstance(getattr(package, name), Codec)}
    assert package_codecs <= set(codec.__all__)


def test_package_reexports_the_codec_module_verbatim():
    assert set(codec.__all__) <= set(package.__all__)
    for name in codec.__all__:
        assert getattr(package, name) is getattr(codec, name), name


def test_identity_codec_stays_internal():
    assert "IDENTITY" not in codec.__all__
    assert not hasattr(codec, "IDENTITY")
    assert not hasattr(package, "IDENTITY")


def _imports_codec_facade(tree: ast.Module) -> bool:
    """Whether a module imports `flechtwerk.attribute.codec`, in any spelling."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            if any(alias.name == "flechtwerk.attribute.codec" for alias in node.names):
                return True
        elif isinstance(node, ast.ImportFrom):
            if (node.level, node.module) in {(0, "flechtwerk.attribute.codec"), (1, "codec")}:
                return True
            if (node.level, node.module) in {(0, "flechtwerk.attribute"), (1, None)} and any(
                alias.name == "codec" for alias in node.names
            ):
                return True
    return False


@pytest.mark.parametrize(
    "source",
    [
        "from .codec import Codec",
        "from . import codec",
        "from flechtwerk.attribute.codec import DATE",
        "from flechtwerk.attribute import codec",
        "import flechtwerk.attribute.codec",
    ],
)
def test_import_rule_detector_recognizes_every_spelling(source):
    assert _imports_codec_facade(ast.parse(source))


def test_package_internals_never_import_the_codec_facade():
    """Modules inside `flechtwerk.attribute` import `_codec`, never `codec`.

    `codec` re-exports `RECORD` / `ANY` / `record_codec` from `record.py`, so
    an internal module importing it closes the cycle
    `attribute -> codec -> record -> attribute` — which surfaces as an
    `ImportError` about a partially initialized module, naming the symptom
    instead of this rule. Only the package `__init__` (the public face) and
    `codec.py` itself are exempt; modules outside the package (`secrets.py`)
    sit downstream of the cycle and may use the facade freely.
    """
    root = Path(package.__file__).parent
    exempt = {"__init__.py", "codec.py"}
    offenders = [
        path.name
        for path in sorted(root.glob("*.py"))
        if path.name not in exempt and _imports_codec_facade(ast.parse(path.read_text()))
    ]
    assert offenders == []
