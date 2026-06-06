"""Pure-Python PKWare DCL Implode (blast) decompressor.

Port of Mark Adler's blast.c v1.3 (zlib/contrib/blast, 24 Aug 2013).

The PKWare Compression Library uses a variant of LZ77 with Shannon-Fano
coding.  DATASUS .dbc files use this compression over standard dBASE III
(.dbf) data.  This module provides the decompressor ("blast" / "explode").

Reference:
    Mark Adler, blast.c — https://github.com/madler/zlib/blob/master/contrib/blast/blast.c
    Ben Rudiak-Gould, format description on comp.compression (2001-08-13)
"""

from __future__ import annotations

import cython

_MAXBITS = 13
_MAXWIN = 4096
_DEFAULT_MAX_OUTPUT = 128 * 1024 * 1024

# ── Packed Huffman code lengths (from blast.c) ──────────────────────────
# Each byte encodes (count, bit-length): count = (byte >> 4) + 1,
# length = byte & 0x0F.  The construct() function expands these into
# the full per-symbol length arrays.

# Literal codes (256 symbols)
_LITLEN = bytes([
    11, 124, 8, 7, 28, 7, 188, 13, 76, 4, 10, 8, 12, 10, 12, 10, 8, 23, 8,
    9, 7, 6, 7, 8, 7, 6, 55, 8, 23, 24, 12, 11, 7, 9, 11, 12, 6, 7, 22, 5,
    7, 24, 6, 11, 9, 6, 7, 22, 7, 11, 38, 7, 9, 8, 25, 11, 8, 11, 9, 12,
    8, 12, 5, 38, 5, 38, 5, 11, 7, 5, 6, 21, 6, 10, 53, 8, 7, 24, 10, 27,
    44, 253, 253, 253, 252, 252, 252, 13, 12, 45, 12, 45, 12, 61, 12, 45,
    44, 173,
])

# Length codes (16 symbols)
_LENLEN = bytes([2, 35, 36, 53, 38, 23])

# Distance codes (64 symbols)
_DISTLEN = bytes([2, 20, 53, 230, 247, 151, 248])

# Base values for length codes 0..15
_BASE = (3, 2, 4, 5, 6, 7, 8, 9, 10, 12, 16, 24, 40, 72, 136, 264)

# Extra bits for length codes 0..15
_EXTRA = (0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8)


class BlastError(Exception):
    """Error during blast decompression."""


# ── Huffman table construction ──────────────────────────────────────────

def _construct(rep: bytes) -> tuple[list[int], list[int]]:
    """Monta tabelas de decodificação Huffman canônicas a partir da representação compacta.

    Args:
        rep (bytes): Representação empacotada dos comprimentos; cada byte
            codifica ``(count, bit_length)`` onde count = (byte >> 4) + 1
            e bit_length = byte & 0x0F.

    Returns:
        tuple[list[int], list[int]]: Par ``(count, symbol)`` onde
            ``count[i]`` = número de símbolos com comprimento de código *i*
            (0 .. MAXBITS) e ``symbol`` contém os símbolos ordenados por
            comprimento e, dentro do mesmo comprimento, por ordem original.
    """
    # Expand packed (count, length) pairs into per-symbol lengths.
    lengths: list[int] = []
    for b in rep:
        cnt = (b >> 4) + 1
        bit_len = b & 0x0F
        lengths.extend([bit_len] * cnt)
    n = len(lengths)

    # Count symbols of each length.
    count = [0] * (_MAXBITS + 1)
    for bl in lengths:
        count[bl] += 1

    if count[0] == n:
        # All lengths zero — empty code.
        return count, []

    # Verify the code is not over-subscribed.
    left = 1
    for bl in range(1, _MAXBITS + 1):
        left <<= 1
        left -= count[bl]
        if left < 0:
            raise BlastError("over-subscribed Huffman code")

    # Generate offsets into symbol table for each length.
    offs = [0] * (_MAXBITS + 1)
    for bl in range(1, _MAXBITS):
        offs[bl + 1] = offs[bl] + count[bl]

    # Sort symbols by length, preserving order within each length.
    total_coded = sum(count[1:])
    symbol = [0] * total_coded
    for sym in range(n):
        if lengths[sym] != 0:
            symbol[offs[lengths[sym]]] = sym
            offs[lengths[sym]] += 1

    return count, symbol


# ── Pre-built static tables (built once at import time) ─────────────────

_lit_count, _lit_symbol = _construct(_LITLEN)
_len_count, _len_symbol = _construct(_LENLEN)
_dist_count, _dist_symbol = _construct(_DISTLEN)

cdef int _lit_count_c[14]
cdef int _len_count_c[14]
cdef int _dist_count_c[14]
cdef int _lit_symbol_c[256]
cdef int _len_symbol_c[16]
cdef int _dist_symbol_c[64]


cdef void _copy_int_list(list source, int* dest, Py_ssize_t max_len) except *:
    cdef Py_ssize_t i
    cdef Py_ssize_t n = len(source)
    if n > max_len:
        raise BlastError("internal Huffman table too large")
    for i in range(max_len):
        dest[i] = 0
    for i in range(n):
        dest[i] = <int>source[i]


cdef void _init_c_tables() except *:
    _copy_int_list(_lit_count, _lit_count_c, 14)
    _copy_int_list(_len_count, _len_count_c, 14)
    _copy_int_list(_dist_count, _dist_count_c, 14)
    _copy_int_list(_lit_symbol, _lit_symbol_c, 256)
    _copy_int_list(_len_symbol, _len_symbol_c, 16)
    _copy_int_list(_dist_symbol, _dist_symbol_c, 64)


_init_c_tables()


# ── Bit reader ──────────────────────────────────────────────────────────

cdef class _BitReader:
    """Read bits from a bytes buffer, LSB first."""

    cdef bytes _data
    cdef Py_ssize_t _pos
    cdef unsigned int _bitbuf
    cdef int _bitcnt

    def __init__(self, bytes data) -> None:
        self._data = data
        self._pos = 0
        self._bitbuf = 0
        self._bitcnt = 0

    cpdef int bits(self, int need) except -1:
        """Return *need* bits from the input stream."""
        cdef unsigned int val = self._bitbuf
        cdef Py_ssize_t data_len = len(self._data)
        while self._bitcnt < need:
            if self._pos >= data_len:
                raise BlastError("unexpected end of compressed input")
            val |= self._data[self._pos] << self._bitcnt
            self._pos += 1
            self._bitcnt += 8
        self._bitbuf = val >> need
        self._bitcnt -= need
        return val & ((1 << need) - 1)

    cpdef int decode(self, list count, list symbol) except -1:
        """Decode one Huffman symbol using *count*/*symbol* tables.

        Codes are stored bit-reversed in the stream; this function inverts
        each bit to allow simple integer comparisons during canonical
        decoding (see blast.c ``decode()``).
        """
        cdef unsigned int bitbuf = self._bitbuf
        cdef int left = self._bitcnt
        cdef int code = 0
        cdef int first = 0
        cdef int index = 0
        cdef int length = 1
        cdef int next_idx = 1  # start at count[1]
        cdef int cnt
        cdef Py_ssize_t data_len = len(self._data)

        while True:
            while left > 0:
                left -= 1
                code |= (bitbuf & 1) ^ 1  # invert bit
                bitbuf >>= 1
                cnt = count[next_idx]
                next_idx += 1
                if code < first + cnt:
                    self._bitbuf = bitbuf
                    self._bitcnt = (self._bitcnt - length) & 7
                    return symbol[index + (code - first)]
                index += cnt
                first += cnt
                first <<= 1
                code <<= 1
                length += 1

            left = (_MAXBITS + 1) - length
            if left == 0:
                break
            if self._pos >= data_len:
                raise BlastError("unexpected end of compressed input")
            bitbuf = self._data[self._pos]
            self._pos += 1
            if left > 8:
                left = 8

        raise BlastError("incomplete Huffman code")


cdef inline int _decode_table(_BitReader reader, int* count, int* symbol) except -1:
    cdef unsigned int bitbuf = reader._bitbuf
    cdef int left = reader._bitcnt
    cdef int code = 0
    cdef int first = 0
    cdef int index = 0
    cdef int length = 1
    cdef int next_idx = 1
    cdef int cnt
    cdef Py_ssize_t data_len = len(reader._data)

    while True:
        while left > 0:
            left -= 1
            code |= (bitbuf & 1) ^ 1
            bitbuf >>= 1
            cnt = count[next_idx]
            next_idx += 1
            if code < first + cnt:
                reader._bitbuf = bitbuf
                reader._bitcnt = (reader._bitcnt - length) & 7
                return symbol[index + (code - first)]
            index += cnt
            first += cnt
            first <<= 1
            code <<= 1
            length += 1

        left = (_MAXBITS + 1) - length
        if left == 0:
            break
        if reader._pos >= data_len:
            raise BlastError("unexpected end of compressed input")
        bitbuf = reader._data[reader._pos]
        reader._pos += 1
        if left > 8:
            left = 8

    raise BlastError("incomplete Huffman code")


# ── Public API ──────────────────────────────────────────────────────────

@cython.locals(
    output=bytearray,
    wnext=cython.Py_ssize_t,
    first=cython.bint,
    lit=cython.int,
    dict_bits=cython.int,
    sym=cython.int,
    length=cython.int,
    dist_extra=cython.int,
    dist=cython.int,
    src=cython.Py_ssize_t,
    b=cython.int,
    data_buf=bytes,
    max_output_bytes=cython.Py_ssize_t,
)
def blast_decompress(
    data: bytes | memoryview,
    *,
    max_output_bytes: int = _DEFAULT_MAX_OUTPUT,
) -> bytes:
    """Descomprime um fluxo PKWare DCL Implode (blast / explode).

    Implementação pura em Python do descompressor blast de Mark Adler
    (zlib/contrib/blast).  Os arquivos .dbc do DATASUS usam esta comprossão
    nos registros dBASE III.

    Args:
        data (bytes | memoryview): Payload comprimido bruto sem nenhum
            cabeçalho DBC — apenas o fluxo blast a partir do byte de flag
            *lit* (deslocamento ``header_size + 4`` no arquivo .dbc).

    Returns:
        bytes: Dados descomprimidos.

    Raises:
        BlastError: Se a entrada estiver malformada (flag *lit* inválida,
            bits de dicionário fora do intervalo 4–6, código Huffman
            insubscrito, distância fora do limite da janela ou fim inesperado
            do fluxo comprimido).

    Example:
        >>> from climasus_readdbc_py._blast import blast_decompress
        >>> raw = open("DOSP2023.dbc", "rb").read()
        >>> import struct
        >>> header_size = struct.unpack_from("<H", raw, 8)[0]
        >>> raw_records = blast_decompress(raw[header_size + 4:])
    """
    cdef unsigned char window_c[4096]
    cdef _BitReader reader

    data_buf = data if isinstance(data, bytes) else bytes(data)
    reader = _BitReader(data_buf)
    output = bytearray()
    wnext = 0
    first = True  # True until the window has been filled at least once

    # ── Stream header ───────────────────────────────────────────────────
    lit = reader.bits(8)
    if lit > 1:
        raise BlastError(f"invalid literal flag: {lit}")
    dict_bits = reader.bits(8)
    if dict_bits < 4 or dict_bits > 6:
        raise BlastError(f"invalid dictionary bits: {dict_bits}")

    # ── Decode literals and length/distance pairs ───────────────────────
    while True:
        if reader.bits(1):
            # ── Length / distance pair ──────────────────────────────────
            sym = _decode_table(reader, _len_count_c, _len_symbol_c)
            length = _BASE[sym] + reader.bits(_EXTRA[sym])
            if length == 519:
                break  # end-of-stream code

            # Distance extra bits depend on length (2 → always 2, else dict).
            dist_extra = 2 if length == 2 else dict_bits
            dist = _decode_table(reader, _dist_count_c, _dist_symbol_c) << dist_extra
            dist += reader.bits(dist_extra)
            dist += 1

            if first and dist > wnext:
                raise BlastError("distance too far back")

            # Copy *length* bytes from *dist* bytes back in the window.
            for _ in range(length):
                src = (wnext - dist) % _MAXWIN
                b = window_c[src]
                window_c[wnext] = <unsigned char>b
                output.append(b)
                if len(output) > max_output_bytes:
                    raise BlastError(
                        f"Decompressed output exceeded {max_output_bytes} bytes. "
                        "File may be corrupt or malicious. Use max_output_bytes= to increase the limit."
                    )
                wnext += 1
                if wnext == _MAXWIN:
                    wnext = 0
                    first = False
        else:
            # ── Literal byte ───────────────────────────────────────────
            sym = _decode_table(reader, _lit_count_c, _lit_symbol_c) if lit else reader.bits(8)
            window_c[wnext] = <unsigned char>sym
            output.append(sym)
            if len(output) > max_output_bytes:
                raise BlastError(
                    f"Decompressed output exceeded {max_output_bytes} bytes. "
                    "File may be corrupt or malicious. Use max_output_bytes= to increase the limit."
                )
            wnext += 1
            if wnext == _MAXWIN:
                wnext = 0
                first = False

    return bytes(output)
