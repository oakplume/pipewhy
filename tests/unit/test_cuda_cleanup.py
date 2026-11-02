from array import array
from hashlib import sha256
import weakref
import pytest

from pipewhy.fingerprint import cuda as backend
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.records import encode_record


@pytest.mark.parametrize("cleanup_failure", [False, True])
def test_failed_reduction_synchronizes_pending_work_and_preserves_cleanup_diagnostics(
    simulation, monkeypatch, cleanup_failure
):
    context = FingerprintContext(sha256(b"failed CUDA cleanup").hexdigest())
    record = encode_record([(0, "owned through error")])
    batch = RecordBatch(
        context.profile_id,
        record.words,
        array("Q", [0] * 3),
        array("Q", [len(record.words)] * 3),
    )
    primary = MemoryError("forced partial allocation")
    secondary = RuntimeError("device lost during cleanup")
    original_allocate = simulation.cuda.device_array
    original_upload = simulation.cuda.to_device
    original_sync = simulation.cuda.synchronize
    owners, events = [], []
    allocations = 0

    def upload(value):
        result = original_upload(value)
        owners.append(weakref.ref(result))
        return result

    def allocate(*arguments, **options):
        nonlocal allocations
        allocations += 1
        if allocations == 2:
            events.append("allocation-failed")
            raise primary
        result = original_allocate(*arguments, **options)
        owners.append(weakref.ref(result))
        return result

    def synchronize():
        events.append("synchronize")
        assert len(owners) == 6 and all(owner() is not None for owner in owners)
        if cleanup_failure:
            raise secondary
        original_sync()

    monkeypatch.setattr(simulation.cuda, "to_device", upload)
    monkeypatch.setattr(simulation.cuda, "device_array", allocate)
    monkeypatch.setattr(simulation.cuda, "synchronize", synchronize)
    with pytest.raises(
        RuntimeError, match="CUDA fingerprint execution failed"
    ) as caught:
        backend.fingerprint_batch_from_host(batch, context, threads=2)
    assert events == ["allocation-failed", "synchronize"]
    assert caught.value.__cause__ is primary
    if cleanup_failure:
        assert "forced partial allocation" in str(caught.value)
        assert "device lost during cleanup" in str(caught.value)
        assert any("device lost during cleanup" in note for note in primary.__notes__)
