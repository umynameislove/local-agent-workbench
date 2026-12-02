"""Read approved documents on the local host and keep bounded, versioned extracts."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shutil
import stat
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from selectors import EVENT_READ, DefaultSelector

from .engine import ConfigurationError, PermissionMode, ProjectConfig, RuntimeHome
from .scoped_files import ScopedFileError, read_file
from .scoped_files import relative_path as document_path

_SOURCE_BYTES = 16 * 1024 * 1024
_TEXT_BYTES = 2 * 1024 * 1024
_CACHE_BYTES = 6 * _TEXT_BYTES + 4096
_PDF_PAGES = 128
_PDF_SECONDS = 10
_CHUNK_CHARS = 1600
_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
_TEXT_TYPES = {".md", ".rst", ".txt"}


class DocumentError(ValueError):
    """Document access, extraction or storage failed."""


@dataclass(frozen=True)
class DocumentChunk:
    number: int
    page: int | None
    line: int | None
    text: str = field(repr=False)


@dataclass(frozen=True)
class DocumentIndex:
    path: str
    version: str
    chunks: tuple[DocumentChunk, ...]
    pages_without_text: tuple[int, ...]


class DocumentLibrary:
    def __init__(
        self, runtime: RuntimeHome, project: ProjectConfig, directories: tuple[str, ...]
    ) -> None:
        self.runtime = runtime
        self.project = project
        self.directories = tuple(document_path(item) for item in directories)

    def index(self, relative_path: str) -> DocumentIndex:
        try:
            path = document_path(relative_path)
            suffix = path.suffix.lower()
            if self.project.permission_mode == PermissionMode.NEVER or not any(
                directory in path.parents for directory in self.directories
            ):
                raise DocumentError("Document is outside the approved project directories.")
            if suffix not in _TEXT_TYPES and suffix != ".pdf":
                raise DocumentError("Use a UTF-8 text file or a text-bearing PDF.")
            root = Path(self.project.root)
            if root.resolve(strict=True) != root:
                raise DocumentError("Document access requires a canonical project root.")
            if self.runtime.root.is_relative_to(root):
                raise DocumentError("Use a private runtime directory outside the source project.")
            data = _read_source(root, path)
            medium = b"pdf\0" if suffix == ".pdf" else b"text\0"
            source = hashlib.sha256(b"workbench-document-source-v1\0" + medium + data).hexdigest()
            cache = self._cache_file(path, source)
            pages = _read_cache(cache, source, is_pdf=suffix == ".pdf")
            if pages is None:
                pages = _pdf_text(data) if suffix == ".pdf" else [_utf8_text(data)]
                if not _valid_pages(pages, is_pdf=suffix == ".pdf"):
                    raise DocumentError("Extracted text exceeds its limits or is not readable.")
                pages = _publish_cache(cache, source, pages, is_pdf=suffix == ".pdf")
        except ScopedFileError as error:
            raise DocumentError(str(error)) from None
        except (OSError, RuntimeError, ConfigurationError):
            raise DocumentError("Document or its private cache could not be accessed.") from None

        # Pin the extraction as well as the bytes. A different parser output can move anchors.
        version = hashlib.sha256(
            f"workbench-document-chunks-v1:{source}:{_pages_digest(pages)}".encode()
        ).hexdigest()
        return _index_pages(path, version, pages, is_pdf=suffix == ".pdf")

    def _cache_file(self, path: PurePosixPath, source: str) -> Path:
        parent = self.runtime.cache
        if parent.resolve(strict=True) != parent:
            raise DocumentError("Document cache must be inside the runtime directory.")
        cache = parent / "documents"
        cache.mkdir(mode=0o700, exist_ok=True)
        info = cache.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise DocumentError("Document cache must be a private local directory.")
        identity = json.dumps(
            (self.project.id, self.project.root, path.as_posix(), source)
        ).encode()
        return cache / (hashlib.sha256(identity).hexdigest() + ".json")


def _read_source(root: Path, path: PurePosixPath) -> bytes:
    limit = _SOURCE_BYTES if path.suffix.lower() == ".pdf" else _TEXT_BYTES
    return read_file(root, path, maximum_bytes=limit)


def _utf8_text(data: bytes) -> str:
    try:
        return data.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n")
    except UnicodeError:
        raise DocumentError("Document text must be valid UTF-8.") from None


def _pdf_text(data: bytes) -> list[str]:
    executable = shutil.which("pdftotext")
    if executable is None or not Path(executable).is_absolute():
        raise DocumentError("Install Poppler to extract text from PDF files.")
    with tempfile.TemporaryFile() as source:
        source.write(data)
        source.seek(0)
        with (
            subprocess.Popen(
                [executable, "-enc", "UTF-8", "-l", str(_PDF_PAGES + 1), "-", "-"],
                stdin=source,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                cwd="/",
                env={"LC_ALL": "C"},
            ) as process,
            DefaultSelector() as selector,
        ):
            assert process.stdout is not None
            output = bytearray()
            deadline = time.monotonic() + _PDF_SECONDS
            selector.register(process.stdout, EVENT_READ)
            try:
                while (remaining := deadline - time.monotonic()) > 0 and selector.select(remaining):
                    block = os.read(process.stdout.fileno(), 16_384)
                    if not block:
                        break
                    output.extend(block)
                    if len(output) > _TEXT_BYTES:
                        raise DocumentError("PDF text exceeds the extraction size limit.")
                else:
                    raise DocumentError("PDF extraction timed out.")
                if process.wait(timeout=max(0, deadline - time.monotonic())) != 0:
                    raise DocumentError("PDF text could not be extracted.")
            except subprocess.TimeoutExpired:
                raise DocumentError("PDF extraction timed out.") from None
            finally:
                if process.poll() is None:
                    process.kill()
    return _utf8_text(bytes(output)).removesuffix("\f").split("\f")


def _valid_pages(pages: object, *, is_pdf: bool) -> bool:
    return (
        isinstance(pages, list)
        and 1 <= len(pages) <= (_PDF_PAGES if is_pdf else 1)
        and all(isinstance(page, str) and "\0" not in page for page in pages)
        and sum(len(page.encode("utf-8")) for page in pages) <= _TEXT_BYTES
    )


def _read_cache(path: Path, source: str, *, is_pdf: bool) -> list[str] | None:
    try:
        descriptor = os.open(path, _FILE_FLAGS)
        with os.fdopen(descriptor, "rb") as handle:
            info = os.fstat(handle.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
            ):
                raise DocumentError("Document cache entry must be a private regular file.")
            data = handle.read(_CACHE_BYTES + 1)
            if len(data) > _CACHE_BYTES:
                return None
            value = json.loads(data)
        if (
            isinstance(value, dict)
            and value.get("source") == source
            and _valid_pages(value.get("pages"), is_pdf=is_pdf)
            and value.get("pages_digest") == _pages_digest(value["pages"])
        ):
            return value["pages"]
    except DocumentError:
        raise
    except (FileNotFoundError, ValueError, RecursionError):
        pass
    return None


def _pages_digest(pages: list[str]) -> str:
    raw = json.dumps(pages, ensure_ascii=False, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


def _publish_cache(path: Path, source: str, pages: list[str], *, is_pdf: bool) -> list[str]:
    guard = path.parent.parent / ".document-cache.lock"
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(guard, flags, 0o600), "rb+") as lock:
        info = os.fstat(lock.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
        ):
            raise DocumentError("Document cache lock must be a private regular file.")
        # Parse independently. Serialize publication so both callers return the same extract.
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        saved = _read_cache(path, source, is_pdf=is_pdf)
        if saved is not None:
            return saved
        _write_cache(path, source, pages)
        return pages


def _write_cache(path: Path, source: str, pages: list[str]) -> None:
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as handle:
            temporary = Path(handle.name)
            json.dump(
                {"source": source, "pages": pages, "pages_digest": _pages_digest(pages)},
                handle,
                ensure_ascii=False,
            )
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _index_pages(
    path: PurePosixPath, version: str, pages: list[str], *, is_pdf: bool
) -> DocumentIndex:
    chunks: list[DocumentChunk] = []
    empty: list[int] = []
    for page, content in enumerate(pages, 1):
        if is_pdf and not content.strip():
            empty.append(page)
        line = 1
        for start in range(0, len(content), _CHUNK_CHARS):
            text = content[start : start + _CHUNK_CHARS]
            if text.strip():
                chunks.append(
                    DocumentChunk(
                        len(chunks) + 1, page if is_pdf else None, None if is_pdf else line, text
                    )
                )
            line += text.count("\n")
    return DocumentIndex(path.as_posix(), version, tuple(chunks), tuple(empty))
