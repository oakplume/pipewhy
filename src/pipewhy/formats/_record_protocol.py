"""Bounded binary result frames for supervised format decoders."""

from array import array
from dataclasses import dataclass
from hashlib import sha256
from itertools import chain
from struct import Struct, iter_unpack
from typing import BinaryIO, NamedTuple
import unicodedata

from pipewhy.formats.avro_schema import AvroLimits, AvroSchema
from pipewhy.formats.parquet_schema import ParquetLimits, ParquetSchema
from pipewhy.formats.orc_schema import OrcLimits, OrcSchema
from pipewhy.formats.xml_schema import XmlLimits, XmlSchema
from pipewhy.formats.pandas_schema import PandasField, PandasLimits, PandasSchema
from pipewhy.formats.numpy_schema import NumpyLimits, NumpySchema
from pipewhy.normalize.batches import RecordBatch, batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.scalars import TypeCode

_HEADER = Struct(">cI")
_COUNTS = Struct(">II")
_WORD = Struct(">Q")


@dataclass(frozen=True)
class FrameLimits:
    frame_bytes: int
    total_bytes: int

    def __post_init__(self) -> None:
        if (
            type(self.frame_bytes) is not int
            or not 65 <= self.frame_bytes <= 2**32 - 1
            or type(self.total_bytes) is not int
            or not 2 * _HEADER.size + 65 + 40 <= self.total_bytes <= 2**63 - 1
        ):
            raise ValueError("Invalid Record worker frame limits")


class FrameError(ValueError):
    pass


def _read_exact(source: BinaryIO, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        chunk = source.read(size - len(data))
        if type(chunk) is not bytes or not chunk:
            raise FrameError("Truncated Record worker frame")
        if len(chunk) > size - len(data):
            raise FrameError("Record worker stream exceeded its requested read")
        data.extend(chunk)
    return bytes(data)


class FrameWriter:
    def __init__(
        self,
        destination: BinaryIO,
        limits: FrameLimits,
        *,
        schema: (
            ParquetSchema
            | AvroSchema
            | OrcSchema
            | XmlSchema
            | PandasSchema
            | NumpySchema
        ),
        profile: Profile | str,
    ):
        if type(limits) is not FrameLimits or type(schema) not in (
            ParquetSchema,
            AvroSchema,
            OrcSchema,
            XmlSchema,
            PandasSchema,
            NumpySchema,
        ):
            raise TypeError("Record worker schema and frame limits are required")
        self.destination = destination
        self.limits = limits
        self.profile = Profile(profile)
        self.total = 0
        self.records = 0
        self.finished = False
        self.digest = sha256()
        self._write(
            b"H",
            b"\x01"
            + bytes.fromhex(schema.identity)
            + bytes.fromhex(self.profile.identity),
        )

    def _write(self, kind: bytes, payload: bytes) -> None:
        if self.finished:
            raise FrameError("Record worker output is already complete")
        if (
            len(payload) > self.limits.frame_bytes
            or self.total + _HEADER.size + len(payload) > self.limits.total_bytes
        ):
            raise FrameError("Record worker output limit exceeded")
        data = _HEADER.pack(kind, len(payload)) + payload
        if self.destination.write(data) != len(data):
            raise FrameError("Record worker output write was incomplete")
        self.total += len(data)
        if kind != b"D":
            self.digest.update(data)

    def write_batch(self, batch: RecordBatch) -> None:
        if batch.profile_id != self.profile.identity:
            raise FrameError("Record worker batch profile mismatch")
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        if not offsets or len(offsets) > 2**32 - 1 or len(words) > 2**32 - 1:
            raise FrameError("Invalid Record worker batch dimensions")
        size = _COUNTS.size + 16 * len(offsets) + 8 * len(words)
        if (
            size > self.limits.frame_bytes
            or self.total + _HEADER.size + size > self.limits.total_bytes
        ):
            raise FrameError("Record worker output limit exceeded")
        data = bytearray(size)
        _COUNTS.pack_into(data, 0, len(offsets), len(words))
        position = _COUNTS.size
        for value in chain(offsets, lengths, words):
            _WORD.pack_into(data, position, value)
            position += _WORD.size
        self._write(b"B", bytes(data))
        self.records += len(offsets)

    def finish(self) -> None:
        self._write(b"D", _WORD.pack(self.records) + self.digest.digest())
        self.finished = True


class _NumpyRecordField(NamedTuple):
    field_id: int
    kind: str
    nullable: bool = False


def _validate_record(
    record: memoryview,
    schema: (
        ParquetSchema | AvroSchema | OrcSchema | XmlSchema | PandasSchema | NumpySchema
    ),
    field_bytes: int,
    profile: Profile,
) -> None:
    if isinstance(schema, NumpySchema):
        fields = [
            _NumpyRecordField(field_id, schema.dtype)
            for field_id in sorted(schema.field_ids)
        ]
    else:
        fields = sorted(schema.fields, key=lambda field: field.field_id)
    if isinstance(schema, XmlSchema):
        identifiers = []
        position = 3
        for _ in range(record[2]):
            identifiers.append(record[position])
            position += 3 + record[position + 2]
        by_id = {field.field_id: field for field in schema.fields}
        if any(identifier not in by_id for identifier in identifiers) or any(
            field.required and field.field_id not in identifiers
            for field in schema.fields
        ):
            raise FrameError("Record worker record does not match its XML schema")
        fields = [by_id[identifier] for identifier in identifiers]
    elif record[2] != len(fields):
        raise FrameError("Record worker record does not match its schema")
    position = 3
    for field in fields:
        identifier, kind, size = record[position : position + 3]
        position += 3
        value = record[position : position + size]
        position += size
        if identifier != field.field_id:
            raise FrameError("Record worker field identity mismatch")
        if kind == TypeCode.NULL and field.nullable and size == 0:
            continue
        if isinstance(field, PandasField):
            if field.dtype not in ("int64", "Int64", "string-python"):
                raise FrameError("Unsupported pandas worker field dtype")
            field_kind = "int64" if field.dtype in ("int64", "Int64") else "text"
        else:
            field_kind = field.kind
        if field_kind in ("int64", "long"):
            if size != 1 or not (
                (kind == TypeCode.UINT64 and value[0] < 2**63)
                or (kind == TypeCode.INT64 and value[0] >= 2**63)
            ):
                raise FrameError("Invalid record integer record")
        elif field_kind == "uint64":
            if kind != TypeCode.UINT64 or size != 1:
                raise FrameError("Invalid record unsigned integer")
        elif field_kind == "bool":
            if kind != TypeCode.BOOL or size != 1 or value[0] not in (0, 1):
                raise FrameError("Invalid record boolean")
        elif field_kind == "float64":
            if kind != TypeCode.FLOAT64 or size != 1:
                raise FrameError("Invalid record float")
            magnitude = value[0] & 0x7FFFFFFFFFFFFFFF
            if profile is Profile.LOGICAL and (
                (magnitude == 0 and value[0] != 0)
                or (magnitude > 0x7FF0000000000000 and value[0] != 0x7FF8000000000000)
            ):
                raise FrameError("Float does not match its normalization profile")
        else:
            if kind != TypeCode.TEXT or size < 1 or value[0] > field_bytes:
                raise FrameError("Invalid record text record")
            byte_count = value[0]
            if size != 1 + (byte_count + 7) // 8:
                raise FrameError("Invalid record text length")
            raw = b"".join(word.to_bytes(8, "little") for word in value[1:])
            if any(raw[byte_count:]):
                raise FrameError("Invalid record text padding")
            try:
                text = raw[:byte_count].decode("utf-8")
            except UnicodeDecodeError:
                raise FrameError("Invalid record text encoding") from None
            if (
                profile is Profile.LOGICAL
                and unicodedata.normalize("NFC", text) != text
            ):
                raise FrameError("record text does not match its normalization profile")


def read_complete_frames(
    source: BinaryIO,
    *,
    schema: (
        ParquetSchema | AvroSchema | OrcSchema | XmlSchema | PandasSchema | NumpySchema
    ),
    limits: (
        ParquetLimits | AvroLimits | OrcLimits | XmlLimits | PandasLimits | NumpyLimits
    ),
    frame_limits: FrameLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    if (
        not (
            (type(schema) is ParquetSchema and type(limits) is ParquetLimits)
            or (type(schema) is AvroSchema and type(limits) is AvroLimits)
            or (type(schema) is OrcSchema and type(limits) is OrcLimits)
            or (type(schema) is XmlSchema and type(limits) is XmlLimits)
            or (type(schema) is PandasSchema and type(limits) is PandasLimits)
            or (type(schema) is NumpySchema and type(limits) is NumpyLimits)
        )
        or type(frame_limits) is not FrameLimits
    ):
        raise TypeError("Record worker requires explicit schema and limits")
    selected = Profile(profile)
    header = _read_exact(source, _HEADER.size)
    kind, size = _HEADER.unpack(header)
    if (
        kind != b"H"
        or size != 65
        or size > frame_limits.frame_bytes
        or _HEADER.size + size > frame_limits.total_bytes
    ):
        raise FrameError("Invalid Record worker identity frame")
    identity = _read_exact(source, size)
    if identity != b"\x01" + bytes.fromhex(schema.identity) + bytes.fromhex(
        selected.identity
    ):
        raise FrameError("Record worker identity mismatch")
    total, count = _HEADER.size + size, 0
    digest = sha256(header + identity)
    batches = []
    while True:
        header = _read_exact(source, _HEADER.size)
        kind, size = _HEADER.unpack(header)
        if (
            size > frame_limits.frame_bytes
            or total + _HEADER.size + size > frame_limits.total_bytes
        ):
            raise FrameError("Record worker output limit exceeded")
        total += _HEADER.size + size
        payload = _read_exact(source, size)
        if kind == b"D":
            if (
                size != _WORD.size + 32
                or _WORD.unpack(payload[: _WORD.size])[0] != count
                or payload[_WORD.size :] != digest.digest()
                or source.read(1) != b""
            ):
                raise FrameError("Invalid Record worker completion")
            return tuple(batches)
        if kind != b"B" or size < _COUNTS.size:
            raise FrameError("Invalid Record worker frame")
        digest.update(header)
        digest.update(payload)
        records, word_count = _COUNTS.unpack_from(payload)
        if (
            not records
            or records > limits.batch_records
            or word_count > limits.batch_words
            or count + records
            > (
                limits.rows
                if isinstance(limits, (PandasLimits, NumpyLimits))
                else limits.max_records
            )
        ):
            raise FrameError("Invalid Record worker batch dimensions")
        if size != _COUNTS.size + 16 * records + 8 * word_count:
            raise FrameError("Invalid Record worker frame length")
        values = iter_unpack(">Q", payload[_COUNTS.size :])
        offsets = array("Q", (next(values)[0] for _ in range(records)))
        lengths = array("Q", (next(values)[0] for _ in range(records)))
        words = array("Q", (entry[0] for entry in values))
        try:
            pool, starts, sizes = batch_views(words, offsets, lengths)
        except TypeError, ValueError:
            raise FrameError("Invalid Record worker record framing") from None
        cursor = 0
        for offset, length in zip(starts, sizes, strict=True):
            if offset != cursor:
                raise FrameError("Record worker records must be contiguous")
            _validate_record(
                pool[offset : offset + length],
                schema,
                0 if isinstance(limits, NumpyLimits) else limits.field_bytes,
                selected,
            )
            cursor += length
        if cursor != len(pool):
            raise FrameError("Record worker batch has unreferenced words")
        batches.append(RecordBatch(selected.identity, words, offsets, lengths))
        count += records
