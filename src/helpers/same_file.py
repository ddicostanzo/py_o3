"""Whether two paths name one file: the CLIs refuse to read and write, or write twice, the same file."""
from __future__ import annotations

import os
from pathlib import Path


def _resolved(path: str) -> str:
    try:
        return os.path.normcase(str(Path(path).resolve()))
    except (OSError, RuntimeError, ValueError):  # a symlink loop or an embedded NUL compares by its absolute spelling
        return os.path.normcase(os.path.abspath(path))


def _inode(path: str) -> int:
    return os.stat(path).st_ino


def _fingerprint(path: str) -> tuple[int, int, int, int]:
    st = os.stat(path)
    return st.st_dev, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def same_file(first: str, second: str) -> bool:
    """True when both paths name the same file: equal resolved forms, or both exist and are one file on disk.

    ``samefile`` is trusted only when both inode numbers are not 0. An SMB share can report inode 0 for every file;
    there two existing files count as one when device, size, modification and change times all match, so a hard link
    is still caught (a false match only refuses the run). An ``OSError`` or ``ValueError`` while comparing falls back
    to the resolved compare.
    """
    if _resolved(first) == _resolved(second):
        return True
    try:
        if os.path.exists(first) and os.path.exists(second):
            if _inode(first) != 0 and _inode(second) != 0:
                return os.path.samefile(first, second)
            return _fingerprint(first) == _fingerprint(second)
    except (OSError, ValueError):
        pass
    return False


if __name__ == "__main__":
    pass
