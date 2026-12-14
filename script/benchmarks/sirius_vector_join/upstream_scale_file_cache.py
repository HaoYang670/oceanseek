"""Inspect or evict the Linux page cache of the requested FP32 scale-fixture prefix.

Use immediately before starting a fresh benchmark process. POSIX_FADV_DONTNEED
is advisory. The reported mincore counts make an unsuccessful eviction visible.
"""
import argparse
import ctypes as ct
import json
import mmap
import os
from pathlib import Path
import stat


PAGE = os.sysconf('SC_PAGE_SIZE')
LOW_BIT = bytes(i & 1 for i in range(256))


def residency(fd, length):
    pages = (length + PAGE - 1) // PAGE
    libc = ct.CDLL(None, use_errno=True)
    libc.mincore.argtypes = (ct.c_void_p, ct.c_size_t, ct.c_void_p)
    libc.mincore.restype = ct.c_int
    # A private writable mapping can supply a pointer to mincore without
    # faulting the corresponding document pages or modifying the file.
    with mmap.mmap(fd, length, access=mmap.ACCESS_COPY) as mapping:
        address = ct.addressof(ct.c_char.from_buffer(mapping))
        output = (ct.c_ubyte * pages)()
        if libc.mincore(address, length, output) != 0:
            err = ct.get_errno()
            raise OSError(err, os.strerror(err))
        resident = bytes(output).translate(LOW_BIT).count(b'\x01')
    return dict(resident_pages=resident, total_pages=pages, resident_fraction=resident/pages,
                resident_bytes_upper=resident*PAGE)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('file', type=Path)
    parser.add_argument('--rows', type=int, required=True)
    parser.add_argument('--dimensions', type=int, default=18)
    parser.add_argument('--evict', action='store_true', help='Request eviction of this prefix before measuring')
    args = parser.parse_args()
    if not 1 <= args.dimensions <= 16384:
        parser.error('Expected a vector dimension between 1 and 16384')
    length = args.rows * args.dimensions * 4
    with args.file.open('rb') as source:
        fd = source.fileno()
        info = os.fstat(fd)
        if length <= 0 or not stat.S_ISREG(info.st_mode) or info.st_size < length:
            parser.error('Expected a regular file containing the requested positive FP32 row count')
        before = residency(fd, length)
        eviction_bytes = 0
        after = before
        if args.evict:
            eviction_bytes = length
            os.posix_fadvise(fd, 0, eviction_bytes, os.POSIX_FADV_DONTNEED)
            after = residency(fd, length)
            if after['resident_pages'] and length < info.st_size:
                # Linux may retain a large page-cache folio shared with the next row.
                # Include its tail in the advisory eviction; measure only the requested rows.
                alignment = 2 * 1024 * 1024
                eviction_bytes = min(info.st_size, (length + alignment - 1) // alignment * alignment)
                if eviction_bytes > length:
                    os.posix_fadvise(fd, 0, eviction_bytes, os.POSIX_FADV_DONTNEED)
                    after = residency(fd, length)
    print(json.dumps(dict(eviction_requested=args.evict, prefix_bytes=length,
                          eviction_bytes=eviction_bytes, page_bytes=PAGE, before=before, after=after)))


if __name__ == '__main__':
    main()
