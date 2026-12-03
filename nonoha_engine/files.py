"""Writing a file whole: a reader sees the old content or the new one, never a part."""

from __future__ import annotations

import os
import sys
import time
import uuid
from pathlib import Path

# On Windows, a file another program holds open for a moment (an antivirus, a
# sync client, the search indexer) refuses to be replaced: try again shortly.
# Elsewhere a replace that fails will fail again.
_REPLACE_TRIES = 5 if sys.platform == "win32" else 1
_REPLACE_PAUSE_S = 0.05
_CREATE = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)


def replace_file(path: Path, data: bytes, *, private: bool = False) -> None:
    """Write ``path`` whole, through a new file in the same folder and ``os.replace``.

    The temporary file has its own name (never a leftover of a crashed
    writer, never shared with another writer). ``private``: on POSIX the
    folder is made 0700 and the file 0600; otherwise the umask decides.
    A symbolic link is followed: its target is replaced.
    """
    if path.is_symlink():
        path = path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700 if private else 0o777)
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    fd = os.open(tmp, _CREATE, 0o600 if private else 0o666)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        for attempt in range(_REPLACE_TRIES):
            try:
                os.replace(tmp, path)
                break
            except PermissionError:
                if attempt == _REPLACE_TRIES - 1:
                    raise
                time.sleep(_REPLACE_PAUSE_S)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
