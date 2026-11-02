from array import array
import random

import pytest

from pipewhy.compare.alignment import align_artifacts
from pipewhy.model.tables import NULL_ID


@pytest.mark.parametrize(
    "before,after,identifiers,left,right",
    [
        ([], [], [], [], []),
        ([0], [], [0], [0], [NULL_ID]),
        ([], [0], [0], [NULL_ID], [0]),
        (
            [7, 0],
            [NULL_ID - 1, 7, 4],
            [0, 4, 7, NULL_ID - 1],
            [1, NULL_ID, 0, NULL_ID],
            [NULL_ID, 2, 1, 0],
        ),
        ([4, 0, 7], [7, 4, 0], [0, 4, 7], [1, 0, 2], [2, 1, 0]),
    ],
)
def test_alignment_retains_identity_and_original_snapshot_indices(
    before, after, identifiers, left, right
):
    before_buffer, after_buffer = array("Q", before), array("Q", after)
    result = align_artifacts(before_buffer, after_buffer)
    assert result.artifact_ids.tolist() == identifiers
    assert result.before_indices.tolist() == left
    assert result.after_indices.tolist() == right
    assert before_buffer.tolist() == before
    assert after_buffer.tolist() == after


def test_seeded_alignment_matches_independent_mapping_oracle():
    generator = random.Random(181)
    universe = list(range(100)) + [NULL_ID - 1]
    for _ in range(40):
        before = generator.sample(universe, generator.randrange(40))
        after = generator.sample(universe, generator.randrange(40))
        before_positions = {
            identifier: index for index, identifier in enumerate(before)
        }
        after_positions = {identifier: index for index, identifier in enumerate(after)}
        expected = sorted(set(before) | set(after))
        result = align_artifacts(array("Q", before), array("Q", after))
        assert result.artifact_ids.tolist() == expected
        assert result.before_indices.tolist() == [
            before_positions.get(identifier, NULL_ID) for identifier in expected
        ]
        assert result.after_indices.tolist() == [
            after_positions.get(identifier, NULL_ID) for identifier in expected
        ]


@pytest.mark.parametrize(
    "invalid", [array("Q", [1, 1]), array("Q", [NULL_ID]), array("q", [-1]), array("I")]
)
def test_duplicate_sentinel_or_wrong_width_ids_are_rejected(invalid):
    with pytest.raises((ValueError, TypeError)):
        align_artifacts(invalid, array("Q"))
    with pytest.raises((ValueError, TypeError)):
        align_artifacts(array("Q"), invalid)


def test_strided_inputs_fail_and_readonly_inputs_are_supported():
    with pytest.raises(ValueError, match="contiguous"):
        align_artifacts(memoryview(array("Q", [0, 1, 2]))[::2], array("Q"))
    source = memoryview(array("Q", [7, 0])).toreadonly()
    result = align_artifacts(source, array("Q", [0]))
    source.release()
    assert result.artifact_ids.tolist() == [0, 7]
    result.artifact_ids[0] = 99
    assert align_artifacts(
        array("Q", [7, 0]), array("Q", [0])
    ).artifact_ids.tolist() == [0, 7]
