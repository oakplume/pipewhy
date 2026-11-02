"""Integer-only BLAKE2b primitives shared by Python and nopython execution."""

MASK32 = 2**32 - 1
MASK64 = 2**64 - 1
SIGMA = bytes(
    [
        0,
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
        9,
        10,
        11,
        12,
        13,
        14,
        15,
        14,
        10,
        4,
        8,
        9,
        15,
        13,
        6,
        1,
        12,
        0,
        2,
        11,
        7,
        5,
        3,
        11,
        8,
        12,
        0,
        5,
        2,
        15,
        13,
        10,
        14,
        3,
        6,
        7,
        1,
        9,
        4,
        7,
        9,
        3,
        1,
        13,
        12,
        11,
        14,
        2,
        6,
        5,
        10,
        4,
        0,
        15,
        8,
        9,
        0,
        5,
        7,
        2,
        4,
        10,
        15,
        14,
        1,
        11,
        12,
        6,
        8,
        3,
        13,
        2,
        12,
        6,
        10,
        0,
        11,
        8,
        3,
        4,
        13,
        7,
        5,
        15,
        14,
        1,
        9,
        12,
        5,
        1,
        15,
        14,
        13,
        4,
        10,
        0,
        7,
        6,
        3,
        9,
        2,
        8,
        11,
        13,
        11,
        7,
        14,
        12,
        1,
        3,
        9,
        5,
        0,
        15,
        4,
        8,
        6,
        2,
        10,
        6,
        15,
        14,
        9,
        11,
        3,
        0,
        8,
        12,
        2,
        13,
        7,
        1,
        4,
        10,
        5,
        10,
        2,
        8,
        4,
        7,
        6,
        1,
        5,
        15,
        11,
        9,
        14,
        3,
        12,
        13,
        0,
        0,
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
        9,
        10,
        11,
        12,
        13,
        14,
        15,
        14,
        10,
        4,
        8,
        9,
        15,
        13,
        6,
        1,
        12,
        0,
        2,
        11,
        7,
        5,
        3,
    ]
)


def add64(left, right):
    # Split carries keep Python execution exact without native-overflow warnings.
    low = (left & MASK32) + (right & MASK32)
    high = ((left >> 32) + (right >> 32) + (low >> 32)) & MASK32
    return (high << 32) | (low & MASK32)


def rotate_right(value, shift):
    return ((value >> shift) | (value << (64 - shift))) & MASK64


def mix(lanes, a, b, c, d, x, y):
    lanes[a] = add64(add64(lanes[a], lanes[b]), x)
    lanes[d] = rotate_right(lanes[d] ^ lanes[a], 32)
    lanes[c] = add64(lanes[c], lanes[d])
    lanes[b] = rotate_right(lanes[b] ^ lanes[c], 24)
    lanes[a] = add64(add64(lanes[a], lanes[b]), y)
    lanes[d] = rotate_right(lanes[d] ^ lanes[a], 16)
    lanes[c] = add64(lanes[c], lanes[d])
    lanes[b] = rotate_right(lanes[b] ^ lanes[c], 63)


def compress(state, lanes, message, iv, counter, last):
    for index in range(8):
        lanes[index] = state[index]
        lanes[index + 8] = iv[index]
    lanes[12] ^= counter
    if last:
        lanes[14] ^= MASK64
    for round_index in range(12):
        offset = 16 * round_index
        for column in range(4):
            mix(
                lanes,
                column,
                column + 4,
                column + 8,
                column + 12,
                message[SIGMA[offset + 2 * column]],
                message[SIGMA[offset + 2 * column + 1]],
            )
        for diagonal in range(4):
            mix(
                lanes,
                diagonal,
                4 + (diagonal + 1) % 4,
                8 + (diagonal + 2) % 4,
                12 + (diagonal + 3) % 4,
                message[SIGMA[offset + 8 + 2 * diagonal]],
                message[SIGMA[offset + 9 + 2 * diagonal]],
            )
    for index in range(8):
        state[index] ^= lanes[index] ^ lanes[index + 8]


def message_byte(header, words, offset, position, ordered, index):
    # NumPy byte scalars must widen before Python shifts assemble a uint64 word.
    if index < len(header):
        return int(header[index])
    index -= len(header)
    if ordered:
        if index < 8:
            return int((position >> (8 * index)) & 255)
        index -= 8
    return int((words[offset + index // 8] >> (8 * (index % 8))) & 255)


def hash_record(
    header, words, offset, length, position, ordered, state, lanes, message, iv
):
    for index in range(8):
        state[index] = iv[index]
    state[0] ^= 0x01010020
    # The 16-byte BLAKE2 parameter field is b"PipeWhyRecordV1" padded with zeros.
    state[6] ^= 0x5279685765706950
    state[7] ^= 0x00315664726F6365
    size = len(header) + 8 * length + (8 if ordered else 0)
    blocks = max(1, (size + 127) // 128)
    for block in range(blocks):
        for word in range(16):
            value = 0
            for byte in range(8):
                index = block * 128 + word * 8 + byte
                if index < size:
                    value |= message_byte(
                        header, words, offset, position, ordered, index
                    ) << (8 * byte)
            message[word] = value
        compress(
            state, lanes, message, iv, min(size, (block + 1) * 128), block == blocks - 1
        )


def add256(total, contribution):
    carry = 0
    for limb in range(4):
        previous = total[limb]
        total[limb] = add64(previous, contribution[limb])
        overflow = total[limb] < previous
        combined = total[limb]
        # Read wrapped limbs back as uint64 before comparing native carries.
        total[limb] = add64(combined, carry)
        carry = int(overflow or total[limb] < combined)


def accumulate(
    header, words, offsets, lengths, position, ordered, total, workspace, iv
):
    state, lanes, message = workspace[:8], workspace[8:24], workspace[24:40]
    position_word = workspace[40:41]
    position_word[0] = position
    for row in range(len(offsets)):
        hash_record(
            header,
            words,
            offsets[row],
            lengths[row],
            position_word[0],
            ordered,
            state,
            lanes,
            message,
            iv,
        )
        add256(total, state)
        position_word[0] = add64(position_word[0], 1)
