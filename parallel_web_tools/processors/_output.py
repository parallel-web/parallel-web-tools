"""Publish file-based enrichment results only after serialization succeeds."""

import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TextIO


@contextmanager
def output_file(target: str, *, newline: str | None = None) -> Iterator[TextIO]:
    """Keep partial writes out of regular files, including in-place enrichments."""
    path = Path(target)
    try:
        info = path.stat()
    except FileNotFoundError:
        info = None

    if info is not None:
        # Pipes and devices (including /dev/stdout) must be streamed to directly.
        if not stat.S_ISREG(info.st_mode):
            with path.open("w", newline=newline) as stream:
                yield stream
            return
        # Replacing a directory entry alone would bypass a read-only target.
        if not os.access(path, os.W_OK):
            raise PermissionError(f"Cannot write to {path}")

    # Follow the final symlink as open() does. Stage on the same filesystem
    # so replacement is atomic, and close first to surface buffered write errors.
    if path.is_symlink():
        path = path.resolve()
    with TemporaryDirectory(dir=path.parent) as staging:
        pending = Path(staging) / "output"
        with pending.open("w", newline=newline) as stream:
            yield stream
        if info is not None:
            pending.chmod(info.st_mode & 0o777)
        os.replace(pending, path)
