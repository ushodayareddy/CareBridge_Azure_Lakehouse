"""Portable advisory lock for cooperative run/verify processes on one local root."""
from contextlib import contextmanager
import errno
import os
import time

@contextmanager
def repository_lock(root):
    path = root / "checkpoints" / ".jyothsna_ingestion.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    # Never unlink the lock file: waiters must share the same inode.
    with path.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"\0")
                handle.flush()
            while True:
                handle.seek(0)
                try:
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK) and getattr(exc,"winerror",None) not in (32,33,36):
                        raise
                    time.sleep(0.1)
            try:
                yield
            finally:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
