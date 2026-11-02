"""Evaluate the versioned two-field cents/dollars rule over retained keyed records."""

from array import array
from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntEnum
from typing import NamedTuple

from pipewhy.compare.context import Reason
from pipewhy.compare.observations import ArtifactObservations
from pipewhy.compare.results import Status, freeze_columns
from pipewhy.lineage.checks import (
    CheckReason,
    CheckStatus,
    EdgeCheck,
    _check_inputs,
    _content,
    _edge_check,
    _edge_position,
    _verdict,
)
from pipewhy.lineage.evidence import Evidence
from pipewhy.lineage.graph import LineageGraph, Relation
from pipewhy.lineage.numeric import NumericReason, _integer, check_cents_to_dollars
from pipewhy.lineage.retained import (
    RetainedCheck,
    RetainedRecords,
    check_retained_records,
)
from pipewhy.model.identities import require_id
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import validate_batch_limits
from pipewhy.normalize.scalars import EncodedValue, TypeCode


@dataclass(frozen=True)
class TransformRule:
    transform_id: int
    source_version: str
    name: str = "cents_to_dollars_v1"
    key_field_id: int = 0
    amount_field_id: int = 1
    integer_factor: int = 100
    source_unit: str = "cents"
    target_unit: str = "dollars"

    def __post_init__(self):
        for value, label in (
            (self.transform_id, "Transform ID"),
            (self.key_field_id, "Key field"),
            (self.amount_field_id, "Amount field"),
        ):
            require_id(value, label)
        if self.key_field_id == self.amount_field_id:
            raise ValueError("Transform key and amount fields must differ")
        for value in (
            self.source_version,
            self.name,
            self.source_unit,
            self.target_unit,
        ):
            if type(value) is not str or not value:
                raise ValueError(
                    "Transform names/version/units must be nonempty strings"
                )
            value.encode("utf-8")
        if type(self.integer_factor) is not int or self.integer_factor < 1:
            raise ValueError("Transform factor must be a positive integer")


class RowReason(IntEnum):
    MATCH = 0
    DIFFERENT = 1
    KEY_UNAVAILABLE = 2
    KEY_UNSUPPORTED = 3
    DUPLICATE_KEY = 4
    MISSING_SOURCE = 5
    MISSING_TARGET = 6
    COUNTERPART_KEY_UNAVAILABLE = 7
    AMOUNT_UNAVAILABLE = 8
    NONFINITE = 9
    AMOUNT_UNSUPPORTED = 10
    EXTRA_FIELDS = 11


class TransformCheck(NamedTuple):
    check: EdgeCheck
    rule: TransformRule | None
    source: RetainedCheck | None
    target: RetainedCheck | None
    rows: Mapping[str, memoryview]


class _Fields(NamedTuple):
    pool: memoryview
    key_kind: array[int]
    key_word: array[int]
    key_status: array[int]
    amount_kind: array[int]
    amount_offset: array[int]
    amount_length: array[int]
    extra_fields: bytearray


def _parse(records, rule):
    pool, offsets, _ = records
    size = len(offsets)
    fields = _Fields(
        pool,
        array("B", [0]) * size,
        array("Q", [0]) * size,
        array("B", [CheckStatus.UNKNOWN]) * size,
        array("B", [0]) * size,
        array("Q", [0]) * size,
        array("Q", [0]) * size,
        bytearray(size),
    )
    for row, start in enumerate(offsets):
        cursor = start + 3
        for _ in range(pool[start + 2]):
            identifier, kind, length = pool[cursor : cursor + 3]
            cursor += 3
            if identifier == rule.key_field_id:
                if kind in (TypeCode.INT64, TypeCode.UINT64):
                    _integer(TypeCode(kind), pool[cursor : cursor + length])
                    fields.key_kind[row], fields.key_word[row] = kind, pool[cursor]
                    fields.key_status[row] = CheckStatus.PASS
                elif kind in (TypeCode.MISSING, TypeCode.NULL):
                    if length != 0:
                        raise ValueError("Absent C2 keys cannot carry payload words")
                else:
                    fields.key_status[row] = CheckStatus.INCOMPARABLE
            elif identifier == rule.amount_field_id:
                (
                    fields.amount_kind[row],
                    fields.amount_offset[row],
                    fields.amount_length[row],
                ) = (kind, cursor, length)
            else:
                fields.extra_fields[row] = 1
            cursor += length
    return fields


def _key(fields, row):
    return fields.key_kind[row], fields.key_word[row]


def _order(fields):
    return array(
        "Q",
        sorted(
            (
                row
                for row, status in enumerate(fields.key_status)
                if status == CheckStatus.PASS
            ),
            key=lambda row: _key(fields, row),
        ),
    )


def _group_end(fields, order, begin, key):
    end = begin
    while end < len(order) and _key(fields, order[end]) == key:
        end += 1
    return end


def _amount(fields, row, word_limit):
    offset, length = fields.amount_offset[row], fields.amount_length[row]
    if length > word_limit:
        raise ValueError("Transform amount exceeds configured value_word_limit")
    return EncodedValue(
        TypeCode(fields.amount_kind[row]),
        array("Q", fields.pool[offset : offset + length]),
    )


def _row_columns():
    return {
        "source_index": array("Q"),
        "target_index": array("Q"),
        "status": array("B"),
        "reason": array("B"),
    }


def _append(columns, source, target, status, reason):
    for name, value in zip(columns, (source, target, status, reason), strict=True):
        columns[name].append(value)


def _key_issues(fields, columns, *, source):
    uncertainty = CheckStatus.PASS
    for row, status in enumerate(fields.key_status):
        if status == CheckStatus.PASS:
            continue
        if status == CheckStatus.INCOMPARABLE:
            uncertainty = CheckStatus.INCOMPARABLE
        elif uncertainty is CheckStatus.PASS:
            uncertainty = CheckStatus.UNKNOWN
        reason = (
            RowReason.KEY_UNSUPPORTED
            if status == CheckStatus.INCOMPARABLE
            else RowReason.KEY_UNAVAILABLE
        )
        output_status = CheckStatus.INCOMPARABLE if fields.extra_fields[row] else status
        _append(
            columns,
            row if source else NULL_ID,
            NULL_ID if source else row,
            output_status,
            RowReason.EXTRA_FIELDS if fields.extra_fields[row] else reason,
        )
    return uncertainty


def _evaluate(source, target, rule, word_limit):
    before, after = _parse(source, rule), _parse(target, rule)
    columns = _row_columns()
    source_unknown = _key_issues(before, columns, source=True)
    target_unknown = _key_issues(after, columns, source=False)
    source_order, target_order = _order(before), _order(after)
    left = right = 0
    reasons = {
        NumericReason.MATCH: RowReason.MATCH,
        NumericReason.DIFFERENT: RowReason.DIFFERENT,
        NumericReason.AMOUNT_UNAVAILABLE: RowReason.AMOUNT_UNAVAILABLE,
        NumericReason.NONFINITE: RowReason.NONFINITE,
        NumericReason.UNSUPPORTED_TYPE: RowReason.AMOUNT_UNSUPPORTED,
    }
    while left < len(source_order) or right < len(target_order):
        source_key = (
            _key(before, source_order[left]) if left < len(source_order) else None
        )
        target_key = (
            _key(after, target_order[right]) if right < len(target_order) else None
        )
        key = (
            target_key
            if source_key is None
            else source_key if target_key is None else min(source_key, target_key)
        )
        source_end, target_end = _group_end(
            before, source_order, left, key
        ), _group_end(after, target_order, right, key)
        source_size, target_size = source_end - left, target_end - right
        if source_size > 1 or target_size > 1:
            for position in range(left, source_end):
                _append(
                    columns,
                    source_order[position],
                    NULL_ID,
                    CheckStatus.FAIL,
                    RowReason.DUPLICATE_KEY,
                )
            for position in range(right, target_end):
                _append(
                    columns,
                    NULL_ID,
                    target_order[position],
                    CheckStatus.FAIL,
                    RowReason.DUPLICATE_KEY,
                )
        elif source_size == 0 or target_size == 0:
            source_row = source_order[left] if source_size else NULL_ID
            target_row = target_order[right] if target_size else NULL_ID
            unknown = target_unknown if source_size else source_unknown
            reason = (
                RowReason.COUNTERPART_KEY_UNAVAILABLE
                if unknown is not CheckStatus.PASS
                else (
                    RowReason.MISSING_TARGET
                    if source_size
                    else RowReason.MISSING_SOURCE
                )
            )
            _append(
                columns,
                source_row,
                target_row,
                unknown if unknown is not CheckStatus.PASS else CheckStatus.FAIL,
                reason,
            )
        else:
            source_row, target_row = source_order[left], target_order[right]
            if before.extra_fields[source_row] or after.extra_fields[target_row]:
                _append(
                    columns,
                    source_row,
                    target_row,
                    CheckStatus.INCOMPARABLE,
                    RowReason.EXTRA_FIELDS,
                )
            else:
                result = check_cents_to_dollars(
                    _amount(before, source_row, word_limit),
                    _amount(after, target_row, word_limit),
                    word_limit=word_limit,
                )
                _append(
                    columns,
                    source_row,
                    target_row,
                    result.status,
                    reasons[result.reason],
                )
        left, right = source_end, target_end
    return columns


def _summary(columns):
    for status in (CheckStatus.FAIL, CheckStatus.INCOMPARABLE, CheckStatus.UNKNOWN):
        if status in columns["status"]:
            return status
    return CheckStatus.PASS


def check_transform(
    graph: LineageGraph,
    observations: ArtifactObservations,
    edge_id: int,
    *,
    rule: TransformRule | None = None,
    source: RetainedRecords | None = None,
    target: RetainedRecords | None = None,
    evidence: Evidence | None = None,
    record_limit: int = 65536,
    word_limit: int = 1048576,
    value_word_limit: int = 256,
) -> TransformCheck:
    """Evaluate only the declared v1 rule using bound historical rows and exact keys."""
    _check_inputs(graph, observations, evidence)
    if rule is not None and type(rule) is not TransformRule:
        raise TypeError(
            "Transform checks require selected TransformRule metadata or None"
        )
    for details in (source, target):
        if details is not None and type(details) is not RetainedRecords:
            raise TypeError("Transform checks require RetainedRecords inputs or None")
    validate_batch_limits(record_limit, word_limit)
    if type(value_word_limit) is not int or value_word_limit < 1:
        raise ValueError("Transform value_word_limit must be a positive integer")
    row = _edge_position(graph, edge_id)
    source_id, target_id = (
        graph.columns["source_id"][row],
        graph.columns["target_id"][row],
    )
    content_status, content_reason, left, right = _content(
        graph, observations, source_id, target_id
    )
    columns = _row_columns()
    source_check = target_check = None

    def finish(condition, reason):
        mapped = {
            CheckStatus.PASS: Status.SAME,
            CheckStatus.FAIL: Status.CHANGED,
            CheckStatus.UNKNOWN: Status.UNKNOWN,
            CheckStatus.INCOMPARABLE: Status.INCOMPARABLE,
        }[condition]
        status, qualifier = _verdict(
            graph, observations, row, evidence, mapped, relation=Relation.TRANSFORM
        )
        if qualifier not in (
            CheckReason.MATCH,
            CheckReason.DIFFERENT,
            CheckReason.DATA_UNKNOWN,
            CheckReason.DATA_INCOMPARABLE,
        ):
            reason = qualifier
        check = _edge_check(
            graph,
            observations,
            row,
            evidence,
            content_status,
            content_reason,
            left,
            right,
            status,
            reason,
        )
        return TransformCheck(
            check, rule, source_check, target_check, freeze_columns(columns)
        )

    if graph.columns["relation_id"][row] != Relation.TRANSFORM:
        return finish(CheckStatus.INCOMPARABLE, CheckReason.RELATION_UNSUPPORTED)
    if (
        content_status is Status.INCOMPARABLE
        and content_reason is not Reason.ORDERED_OFFSET_MISMATCH
    ):
        return finish(CheckStatus.INCOMPARABLE, CheckReason.DATA_INCOMPARABLE)
    if rule is None:
        return finish(CheckStatus.UNKNOWN, CheckReason.TRANSFORM_UNAVAILABLE)
    if (
        rule.transform_id != graph.columns["transform_id"][row]
        or rule.source_version != graph.context.source_version
    ):
        return finish(CheckStatus.INCOMPARABLE, CheckReason.TRANSFORM_MISMATCH)
    if (
        rule.name,
        rule.key_field_id,
        rule.amount_field_id,
        rule.integer_factor,
        rule.source_unit,
        rule.target_unit,
    ) != ("cents_to_dollars_v1", 0, 1, 100, "cents", "dollars"):
        return finish(CheckStatus.INCOMPARABLE, CheckReason.TRANSFORM_UNSUPPORTED)
    source_check = check_retained_records(
        source,
        observations,
        source_id,
        record_limit=record_limit,
        word_limit=word_limit,
    )
    target_check = check_retained_records(
        target,
        observations,
        target_id,
        record_limit=record_limit,
        word_limit=word_limit,
    )
    if source_check.records is None or target_check.records is None:
        status = (
            CheckStatus.INCOMPARABLE
            if CheckStatus.INCOMPARABLE in (source_check.status, target_check.status)
            else CheckStatus.UNKNOWN
        )
        return finish(
            status,
            (
                CheckReason.DETAILS_INCOMPARABLE
                if status is CheckStatus.INCOMPARABLE
                else CheckReason.DETAILS_UNAVAILABLE
            ),
        )
    columns = _evaluate(
        source_check.records, target_check.records, rule, value_word_limit
    )
    status = _summary(columns)
    reason = {
        CheckStatus.PASS: CheckReason.MATCH,
        CheckStatus.FAIL: CheckReason.DIFFERENT,
        CheckStatus.UNKNOWN: CheckReason.DATA_UNKNOWN,
        CheckStatus.INCOMPARABLE: CheckReason.DATA_INCOMPARABLE,
    }[status]
    return finish(status, reason)
