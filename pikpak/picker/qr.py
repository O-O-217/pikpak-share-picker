"""Minimal zero-dependency ISO/IEC 18004 QR Code (Versions 1-6, ECC Level L, Byte mode) SVG generator."""

from __future__ import annotations

# (version, total_data_codewords, ec_codewords_per_block, num_blocks, alignment_centers)
_VERSION_SPECS = (
    (1, 19, 7, 1, ()),
    (2, 34, 10, 1, (6, 18)),
    (3, 55, 15, 1, (6, 22)),
    (4, 80, 20, 1, (6, 26)),
    (5, 108, 26, 1, (6, 30)),
    (6, 136, 18, 2, (6, 34)),
)

_GF_EXP = [0] * 512
_GF_LOG = [0] * 256
_x = 1
for _i in range(255):
    _GF_EXP[_i] = _x
    _GF_LOG[_x] = _i
    _x <<= 1
    if _x & 0x100:
        _x ^= 0x11D
for _i in range(255, 512):
    _GF_EXP[_i] = _GF_EXP[_i - 255]


def _gf_mul(a: int, b: int) -> int:
    if a == 0 or b == 0:
        return 0
    return _GF_EXP[_GF_LOG[a] + _GF_LOG[b]]


def _rs_generator(degree: int) -> list[int]:
    poly = [1]
    for i in range(degree):
        root = _GF_EXP[i]
        nxt = [0] * (len(poly) + 1)
        for j, coef in enumerate(poly):
            nxt[j] ^= coef
            nxt[j + 1] ^= _gf_mul(coef, root)
        poly = nxt
    return poly


def _rs_remainder(data: list[int], ec_len: int) -> list[int]:
    gen = _rs_generator(ec_len)
    rem = list(data) + [0] * ec_len
    for i in range(len(data)):
        factor = rem[i]
        if factor:
            for j in range(1, len(gen)):
                rem[i + j] ^= _gf_mul(gen[j], factor)
    return rem[len(data):]


def _format_bits_l(mask: int) -> int:
    """15-bit format information for ECC Level L (01) and mask 0..7."""
    data = (0b01 << 3) | mask
    rem = data << 10
    for shift in range(14, 9, -1):
        if rem & (1 << shift):
            rem ^= 0x537 << (shift - 10)
    return ((data << 10) | rem) ^ 0x5412


def _mask_bit(mask: int, r: int, c: int) -> bool:
    if mask == 0:
        return (r + c) % 2 == 0
    if mask == 1:
        return r % 2 == 0
    if mask == 2:
        return c % 3 == 0
    if mask == 3:
        return (r + c) % 3 == 0
    if mask == 4:
        return ((r // 2) + (c // 3)) % 2 == 0
    if mask == 5:
        return ((r * c) % 2) + ((r * c) % 3) == 0
    if mask == 6:
        return (((r * c) % 2) + ((r * c) % 3)) % 2 == 0
    return (((r + c) % 2) + ((r * c) % 3)) % 2 == 0


def _penalty(grid: list[list[int]]) -> int:
    n = len(grid)
    score = 0
    # Rule 1: adjacent modules in row/col of same color
    for r in range(n):
        run_c = 1
        for c in range(1, n):
            if grid[r][c] == grid[r][c - 1]:
                run_c += 1
            else:
                if run_c >= 5:
                    score += 3 + (run_c - 5)
                run_c = 1
        if run_c >= 5:
            score += 3 + (run_c - 5)
    for c in range(n):
        run_r = 1
        for r in range(1, n):
            if grid[r][c] == grid[r - 1][c]:
                run_r += 1
            else:
                if run_r >= 5:
                    score += 3 + (run_r - 5)
                run_r = 1
        if run_r >= 5:
            score += 3 + (run_r - 5)
    # Rule 2: 2x2 blocks of same color
    for r in range(n - 1):
        row0 = grid[r]
        row1 = grid[r + 1]
        for c in range(n - 1):
            v = row0[c]
            if v == row0[c + 1] == row1[c] == row1[c + 1]:
                score += 3
    # Rule 3: finder-like patterns in rows/cols
    pat1 = (1, 0, 1, 1, 1, 0, 1, 0, 0, 0, 0)
    pat2 = (0, 0, 0, 0, 1, 0, 1, 1, 1, 0, 1)
    for r in range(n):
        row = grid[r]
        for c in range(n - 10):
            seg = tuple(row[c:c + 11])
            if seg == pat1 or seg == pat2:
                score += 40
    for c in range(n):
        col = [grid[r][c] for r in range(n)]
        for r in range(n - 10):
            seg = tuple(col[r:r + 11])
            if seg == pat1 or seg == pat2:
                score += 40
    # Rule 4: dark ratio balance
    dark = sum(sum(row) for row in grid)
    k = abs(dark * 20 - n * n * 10) // (n * n)
    score += k * 10
    return score


def _place_format(grid: list[list[int]], mask: int) -> None:
    n = len(grid)
    bits = _format_bits_l(mask)
    tl_coords = (
        (8, 0), (8, 1), (8, 2), (8, 3), (8, 4), (8, 5), (8, 7), (8, 8),
        (7, 8), (5, 8), (4, 8), (3, 8), (2, 8), (1, 8), (0, 8),
    )
    other_coords = (
        (n - 1, 8), (n - 2, 8), (n - 3, 8), (n - 4, 8), (n - 5, 8), (n - 6, 8), (n - 7, 8),
        (8, n - 8), (8, n - 7), (8, n - 6), (8, n - 5), (8, n - 4), (8, n - 3), (8, n - 2), (8, n - 1),
    )
    for i in range(15):
        val = (bits >> (14 - i)) & 1
        r1, c1 = tl_coords[i]
        r2, c2 = other_coords[i]
        grid[r1][c1] = val
        grid[r2][c2] = val


def encode_qr_matrix(text: str) -> list[list[int]]:
    """Encode UTF-8 text into a 0/1 QR module matrix (Versions 1-6, ECC Level L)."""
    raw = text.encode("utf-8")
    spec = None
    for candidate in _VERSION_SPECS:
        # Byte mode header = 4 bits mode + 8 bits length = 2 bytes overhead (rounded up)
        if len(raw) <= candidate[1] - 2:
            spec = candidate
            break
    if spec is None:
        raise ValueError("qr_text_too_long")

    version, total_data, ec_len, num_blocks, align_centers = spec
    n = 17 + 4 * version

    # Build bit stream: Byte mode (0100) + 8-bit length + bytes + terminator + pad
    bits: list[int] = [0, 1, 0, 0]
    for shift in range(7, -1, -1):
        bits.append((len(raw) >> shift) & 1)
    for b in raw:
        for shift in range(7, -1, -1):
            bits.append((b >> shift) & 1)
    cap_bits = total_data * 8
    bits.extend([0] * min(4, cap_bits - len(bits)))
    if len(bits) % 8:
        bits.extend([0] * (8 - len(bits) % 8))

    data_cw = [0] * (len(bits) // 8)
    for idx in range(len(data_cw)):
        val = 0
        base = idx * 8
        for k in range(8):
            val = (val << 1) | bits[base + k]
        data_cw[idx] = val
    pad_bytes = (0xEC, 0x11)
    pidx = 0
    while len(data_cw) < total_data:
        data_cw.append(pad_bytes[pidx & 1])
        pidx += 1

    # Split into equal blocks and interleave data + EC codewords
    block_size = total_data // num_blocks
    data_blocks = [data_cw[i * block_size:(i + 1) * block_size] for i in range(num_blocks)]
    ec_blocks = [_rs_remainder(blk, ec_len) for blk in data_blocks]
    codewords: list[int] = []
    for i in range(block_size):
        for blk in data_blocks:
            codewords.append(blk[i])
    for i in range(ec_len):
        for blk in ec_blocks:
            codewords.append(blk[i])

    # Place function patterns
    base_grid = [[0] * n for _ in range(n)]
    is_func = [[False] * n for _ in range(n)]

    def set_func(r: int, c: int, val: int) -> None:
        base_grid[r][c] = val
        is_func[r][c] = True

    # Finders + 1-module white separator
    for fr, fc in ((0, 0), (0, n - 7), (n - 7, 0)):
        for dr in range(-1, 8):
            for dc in range(-1, 8):
                r, c = fr + dr, fc + dc
                if 0 <= r < n and 0 <= c < n:
                    if 0 <= dr <= 6 and 0 <= dc <= 6:
                        dist = max(abs(dr - 3), abs(dc - 3))
                        val = 1 if dist in (0, 1, 3) else 0
                    else:
                        val = 0
                    set_func(r, c, val)

    # Alignment patterns
    for ar in align_centers:
        for ac in align_centers:
            if (ar < 9 and ac < 9) or (ar < 9 and ac > n - 10) or (ar > n - 10 and ac < 9):
                continue
            for dr in range(-2, 3):
                for dc in range(-2, 3):
                    dist = max(abs(dr), abs(dc))
                    set_func(ar + dr, ac + dc, 1 if dist in (0, 2) else 0)

    # Timing patterns
    for i in range(8, n - 8):
        set_func(6, i, 1 if i % 2 == 0 else 0)
        set_func(i, 6, 1 if i % 2 == 0 else 0)

    # Dark module + reserve format areas
    set_func(n - 8, 8, 1)
    for i in range(9):
        if i != 6:
            is_func[8][i] = True
            is_func[i][8] = True
    for i in range(n - 8, n):
        is_func[8][i] = True
    for i in range(n - 7, n):
        is_func[i][8] = True

    # Place data bits in 2-column zigzag strips
    stream_bits: list[int] = []
    for cw in codewords:
        for shift in range(7, -1, -1):
            stream_bits.append((cw >> shift) & 1)

    bit_idx = 0
    up = True
    col = n - 1
    while col > 0:
        if col == 6:
            col -= 1
        rows = range(n - 1, -1, -1) if up else range(n)
        for r in rows:
            for c in (col, col - 1):
                if not is_func[r][c]:
                    base_grid[r][c] = stream_bits[bit_idx] if bit_idx < len(stream_bits) else 0
                    bit_idx += 1
        up = not up
        col -= 2

    # Choose lowest-penalty mask
    best_grid = None
    best_score = None
    for mask in range(8):
        cand = [row[:] for row in base_grid]
        for r in range(n):
            for c in range(n):
                if not is_func[r][c] and _mask_bit(mask, r, c):
                    cand[r][c] ^= 1
        _place_format(cand, mask)
        sc = _penalty(cand)
        if best_score is None or sc < best_score:
            best_score = sc
            best_grid = cand
    assert best_grid is not None
    return best_grid


def render_qr_svg(text: str, quiet: int = 4) -> str:
    """Render a crisp, self-contained monochrome SVG QR code with white quiet zone."""
    matrix = encode_qr_matrix(text)
    n = len(matrix)
    total = n + quiet * 2
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {total} {total}" '
        f'width="220" height="220" shape-rendering="crispEdges" role="img" aria-label="QR Code">',
        f'<rect width="{total}" height="{total}" fill="#ffffff"/>',
        '<path fill="#000000" d="',
    ]
    for r, row in enumerate(matrix):
        c = 0
        while c < n:
            if row[c]:
                start = c
                while c < n and row[c]:
                    c += 1
                parts.append(f"M{start + quiet} {r + quiet}h{c - start}v1h-{c - start}z")
            else:
                c += 1
    parts.append('"/></svg>')
    return "".join(parts)
