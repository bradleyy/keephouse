"""Hash the bytes of a sparse file that are not zero, with their places."""
import hashlib, os, sys

digest, at = hashlib.sha256(), 0
fd = os.open(sys.argv[1], os.O_RDONLY)
end = os.fstat(fd).st_size
while at < end:
    try:
        at = os.lseek(fd, at, os.SEEK_DATA)
    except OSError:
        break
    stop = os.lseek(fd, at, os.SEEK_HOLE)
    while at < stop:
        block = os.pread(fd, min(1 << 16, stop - at), at)
        if block.strip(b"\0"):
            digest.update(at.to_bytes(8, "little") + block)
        at += len(block)
print(digest.hexdigest())
