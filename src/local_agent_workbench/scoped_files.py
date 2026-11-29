from __future__ import annotations

import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path, PurePosixPath


class ScopedFileError(ValueError):
    """A file is invalid, unavailable or outside the approved root."""


_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


def relative_path(value: object, *, allow_root: bool = False) -> PurePosixPath:
    if not isinstance(value, str) or not 1 <= len(value) <= 1024 or "\\" in value:
        raise ScopedFileError("Use a relative path inside the project.")
    if allow_root and value == ".":
        return PurePosixPath(value)
    path = PurePosixPath(value)
    if (
        not value.isprintable()
        or not path.parts
        or path.is_absolute()
        or path.as_posix() != value
        or any(part.startswith(".") or part.strip() != part or ":" in part for part in path.parts)
    ):
        raise ScopedFileError("Use a relative path inside the project.")
    return path


@contextmanager
def directory_at(root: Path, parts: tuple[str, ...]) -> Iterator[int]:
    """Keep lookup anchored to directories opened without following aliases."""
    descriptor = None
    try:
        if not root.is_absolute() or root.resolve(strict=True) != root:
            raise ScopedFileError("Project root must be canonical.")
        before = root.stat(follow_symlinks=False)
        descriptor = os.open(root, _DIRECTORY)
        active = os.fstat(descriptor)
        if (active.st_dev, active.st_ino) != (before.st_dev, before.st_ino):
            raise ScopedFileError("Project root identity changed.")
        for part in parts:
            child = os.open(part, _DIRECTORY, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
            if os.fstat(descriptor).st_dev != active.st_dev:
                raise ScopedFileError("Path crosses a filesystem boundary.")
            try:
                os.stat(".git", dir_fd=descriptor, follow_symlinks=False)
            except FileNotFoundError:
                continue
            raise ScopedFileError("Nested repositories are outside this project.")
        yield descriptor
    except (OSError, RuntimeError):
        raise ScopedFileError("Path is unavailable inside the project.") from None
    finally:
        if descriptor is not None:
            os.close(descriptor)


def read_file(root: Path, path: PurePosixPath, *, maximum_bytes: int) -> bytes:
    with directory_at(root, path.parts[:-1]) as parent:
        descriptor = os.open(path.name, _FILE, dir_fd=parent)
        with os.fdopen(descriptor, "rb") as handle:
            before = os.fstat(handle.fileno())
            if before.st_size > maximum_bytes:
                raise ScopedFileError("File exceeds the size limit.")
            if (
                not stat.S_ISREG(before.st_mode)
                or before.st_nlink != 1
                or before.st_dev != os.fstat(parent).st_dev
            ):
                raise ScopedFileError("File is not an eligible bounded regular file.")
            data = handle.read(maximum_bytes + 1)
            after = os.fstat(handle.fileno())
            if (
                len(data) > maximum_bytes
                or len(data) != after.st_size
                or after.st_nlink != 1
                or (before.st_mtime_ns, before.st_ctime_ns)
                != (after.st_mtime_ns, after.st_ctime_ns)
            ):
                raise ScopedFileError("File changed while it was being read.")
        return data


def list_directory(root: Path, path: PurePosixPath, *, limit: int) -> tuple[list[dict], bool]:
    results = []
    with directory_at(root, path.parts) as directory, os.scandir(directory) as scan:
        device = os.fstat(directory).st_dev
        for entry in scan:
            try:
                name = relative_path(entry.name)
                info = entry.stat(follow_symlinks=False)
                if info.st_dev != device:
                    continue
                if stat.S_ISDIR(info.st_mode):
                    with directory_at(root, (*path.parts, entry.name)):
                        kind = "directory"
                elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    kind = "file"
                else:
                    continue
            except (ScopedFileError, OSError):
                continue
            results.append({"path": (path / name).as_posix(), "kind": kind})
            if len(results) > limit:
                break
    return sorted(results[:limit], key=lambda item: (item["kind"], item["path"])), len(
        results
    ) > limit
