"""Lazy CUDA entry points over the shared C3 integer functions."""

from types import ModuleType

from pipewhy.fingerprint import _cpu_kernels as integer_kernels

# CUDA simulation substitutes module globals; compilation binds these dependencies.
cuda: ModuleType
numpy: ModuleType
uint64: object


def record_rows(header, words, offsets, lengths, start, ordered, iv, output):
    row = cuda.grid(1)
    if row < len(offsets):
        state = cuda.local.array(8, uint64)
        lanes = cuda.local.array(16, uint64)
        message = cuda.local.array(16, uint64)
        integer_kernels.hash_record(
            header,
            words,
            offsets[row],
            lengths[row],
            start + numpy.uint64(row),
            ordered,
            state,
            lanes,
            message,
            iv,
        )
        for limb in range(4):
            output[row * 4 + limb] = state[limb]


def reduce_rows(source, output):
    scratch = cuda.shared.array(1024, uint64)
    lane = cuda.threadIdx.x
    row = cuda.blockIdx.x * cuda.blockDim.x + lane
    for limb in range(4):
        # A signed zero here would promote the joined uint64 value to float64.
        scratch[lane * 4 + limb] = (
            source[row * 4 + limb] if row * 4 < len(source) else numpy.uint64(0)
        )
    cuda.syncthreads()
    stride = cuda.blockDim.x // 2
    while stride:
        if lane < stride:
            integer_kernels.add256(
                scratch[lane * 4 : lane * 4 + 4],
                scratch[(lane + stride) * 4 : (lane + stride) * 4 + 4],
            )
        cuda.syncthreads()
        stride //= 2
    if lane == 0:
        for limb in range(4):
            output[cuda.blockIdx.x * 4 + limb] = scratch[limb]


def compile_kernels(cuda_api, numpy_api, word_type, register):
    global cuda, numpy, uint64
    cuda, numpy, uint64 = cuda_api, numpy_api, word_type
    for function in (
        integer_kernels.add64,
        integer_kernels.rotate_right,
        integer_kernels.mix,
        integer_kernels.compress,
        integer_kernels.message_byte,
        integer_kernels.hash_record,
        integer_kernels.add256,
    ):
        register(function)
    return cuda.jit(record_rows), cuda.jit(reduce_rows)
