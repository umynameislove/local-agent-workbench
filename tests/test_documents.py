from __future__ import annotations

import json
import os
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import pytest

from local_agent_workbench import documents
from local_agent_workbench.app import main
from local_agent_workbench.documents import DocumentError, DocumentLibrary
from local_agent_workbench.engine import (
    RUNTIME_ENV,
    ConfigurationError,
    PermissionMode,
    ProjectConfig,
    RuntimeHome,
    Sensitivity,
    WorkbenchConfig,
)


@pytest.fixture
def library(tmp_path):
    root = (tmp_path / "repository").resolve()
    (root / "docs").mkdir(parents=True)
    runtime = RuntimeHome((tmp_path / "runtime").resolve())
    runtime.bootstrap()
    return DocumentLibrary(
        runtime,
        ProjectConfig("demo", str(root), Sensitivity.INTERNAL, False, PermissionMode.READ_ONLY),
        ("docs",),
    )


def test_versioned_text_chunks_and_new_process_cache(library, monkeypatch):
    path = Path(library.project.root) / "docs" / "review notes.md"
    content = "# Tiêu đề\n" + "first line\n" * 250
    path.write_text(content, encoding="utf-8")
    original = path.stat()
    first = library.index("docs/review notes.md")
    assert first.chunks[0].line == 1 and first.chunks[1].line > 1
    assert all(len(chunk.text) <= 1600 for chunk in first.chunks)
    cache = library.runtime.cache / "documents"
    assert cache.stat().st_mode & 0o777 == 0o700
    assert next(cache.iterdir()).stat().st_mode & 0o777 == 0o600
    restarted = DocumentLibrary(library.runtime, library.project, ("docs",))
    with monkeypatch.context() as patch:
        patch.setattr(documents, "_utf8_text", lambda data: pytest.fail("missed cached document"))
        assert restarted.index("docs/review notes.md") == first
    path.write_text(content.replace("first", "other"), encoding="utf-8")
    os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns))
    assert path.stat().st_size == original.st_size
    second = restarted.index("docs/review notes.md")
    assert second.version != first.version and "other line" in second.chunks[0].text
    assert len(list(cache.iterdir())) == 2
    path.write_text(content, encoding="utf-8")
    with monkeypatch.context() as patch:
        patch.setattr(documents, "_utf8_text", lambda data: pytest.fail("missed original version"))
        assert restarted.index("docs/review notes.md") == first
    with pytest.raises(DocumentError, match="approved"):
        DocumentLibrary(library.runtime, library.project, ()).index("docs/review notes.md")


@pytest.mark.parametrize(
    "path",
    [
        "../in.txt",
        "docs/../in.txt",
        "docs/.secret.txt",
        "/a.txt",
        "docs/a//b.txt",
        "docs-extra/a.txt",
        "docs/test.py",
    ],
)
def test_unapproved_paths_fail_before_cache(library, path):
    with pytest.raises(DocumentError):
        library.index(path)
    assert not (library.runtime.cache / "documents").exists()


def test_links_nested_project_nonregular_file_and_never_policy(library, tmp_path):
    root = Path(library.project.root)
    outside = tmp_path / "other"
    outside.mkdir()
    foreign = outside / "note.txt"
    foreign.write_text("other project", encoding="utf-8")
    (root / "docs/foreign").symlink_to(outside, target_is_directory=True)
    (root / "docs/symbolic.txt").symlink_to(foreign)
    os.link(foreign, root / "docs/hard.txt")
    os.mkfifo(root / "docs/pipe.txt")
    nested = root / "docs/nested"
    nested.mkdir()
    (nested / ".git").write_text("gitdir: elsewhere", encoding="utf-8")
    (nested / "own.txt").write_text("nested project", encoding="utf-8")
    for path in ("foreign/note.txt", "symbolic.txt", "hard.txt", "nested/own.txt", "pipe.txt"):
        with pytest.raises(DocumentError):
            library.index(f"docs/{path}")
    local = root / "docs/local.txt"
    local.write_text("local", encoding="utf-8")
    blocked = replace(library.project, permission_mode=PermissionMode.NEVER)
    with pytest.raises(DocumentError, match="approved"):
        DocumentLibrary(library.runtime, blocked, ("docs",)).index("docs/local.txt")


def test_text_size_encoding_and_corrupt_cache(library, monkeypatch):
    source = Path(library.project.root) / "docs/file.txt"
    monkeypatch.setattr(documents, "_TEXT_BYTES", 32)
    source.write_bytes(b"a" * 33)
    with pytest.raises(DocumentError, match="size limit"):
        library.index("docs/file.txt")
    source.write_bytes(b"\xff")
    with pytest.raises(DocumentError, match="UTF-8"):
        library.index("docs/file.txt")
    source.write_bytes(b"Small text")
    expected = library.index("docs/file.txt")
    cache = next((library.runtime.cache / "documents").iterdir())
    cache.write_bytes(b"\xff")
    assert library.index("docs/file.txt") == expected
    cache.unlink()
    cache.symlink_to(source)
    with pytest.raises(DocumentError, match="cache"):
        library.index("docs/file.txt")
    assert source.read_bytes() == b"Small text"


def _sample_pdf():
    blank = b"0 0 2 2 re f"
    page_text = b"BT /F1 12 Tf 10 30 Td (Second page) Tj ET"
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R 4 0 R] /Count 2 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 100 100] /Contents 5 0 R >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 100 100] /Contents 6 0 R "
        b"/Resources << /Font << /F1 7 0 R >> >> >>",
        *(
            f"<< /Length {len(data)} >>\nstream\n".encode() + data + b"\nendstream"
            for data in (blank, page_text)
        ),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    pdf = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for index, value in enumerate(objects, 1):
        offsets.append(len(pdf))
        pdf.extend(f"{index} 0 obj\n".encode() + value + b"\nendobj\n")
    xref = len(pdf)
    pdf.extend(f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode())
    for offset in offsets[1:]:
        pdf.extend(f"{offset:010d} 00000 n \n".encode())
    pdf.extend(
        f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    )
    return bytes(pdf)


@pytest.mark.skipif(shutil.which("pdftotext") is None, reason="Poppler is an optional local tool")
def test_real_pdf_preserves_page_numbers_and_reports_missing_text(library, monkeypatch):
    path = Path(library.project.root) / "docs/source.pdf"
    path.write_bytes(_sample_pdf())
    result = library.index("docs/source.pdf")
    assert result.pages_without_text == (1,)
    assert result.chunks[0].text.strip() == "Second page"
    assert result.chunks[0].page == 2 and result.chunks[0].line is None
    with monkeypatch.context() as patch:
        patch.setattr(documents.shutil, "which", lambda command: None)
        assert library.index("docs/source.pdf") == result


def test_changed_extraction_has_a_new_version_even_when_source_bytes_match(library, monkeypatch):
    path = Path(library.project.root) / "docs/source.pdf"
    path.write_bytes(_sample_pdf())
    monkeypatch.setattr(documents, "_pdf_text", lambda _: ["", "Approved passage."])
    first = library.index("docs/source.pdf")
    next((library.runtime.cache / "documents").iterdir()).unlink()
    monkeypatch.setattr(documents, "_pdf_text", lambda _: ["Approved passage.", ""])
    revised = library.index("docs/source.pdf")
    assert first.version != revised.version
    assert (first.chunks[0].page, revised.chunks[0].page) == (2, 1)


def test_concurrent_extraction_returns_the_published_anchors(library, monkeypatch):
    (Path(library.project.root) / "docs/source.pdf").write_bytes(_sample_pdf())
    both_extracted = Barrier(2, timeout=5)
    outputs = iter([["", "Page two extract"], ["Page one extract", ""]])

    def extract(_):
        pages = next(outputs)
        both_extracted.wait()
        return pages

    monkeypatch.setattr(documents, "_pdf_text", extract)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(library.index, "docs/source.pdf")
        second = pool.submit(library.index, "docs/source.pdf")
        assert first.result() == second.result() == library.index("docs/source.pdf")


def test_pdf_unavailable_and_extraction_limits(library, tmp_path, monkeypatch):
    (Path(library.project.root) / "docs/probe.pdf").write_bytes(b"%PDF-1.4")
    monkeypatch.setattr(documents.shutil, "which", lambda command: None)
    with pytest.raises(DocumentError, match="Poppler"):
        library.index("docs/probe.pdf")
    parser = tmp_path / "local-pdf-parser"
    parser.write_text("#!/bin/sh\nprintf '0123456789abcdef'\n", encoding="utf-8")
    parser.chmod(0o700)
    monkeypatch.setattr(documents.shutil, "which", lambda command: str(parser))
    monkeypatch.setattr(documents, "_TEXT_BYTES", 8)
    with pytest.raises(DocumentError, match="size limit"):
        library.index("docs/probe.pdf")
    parser.write_text("#!/bin/sh\nexec /bin/sleep 2\n", encoding="utf-8")
    monkeypatch.setattr(documents, "_PDF_SECONDS", 0.05)
    with pytest.raises(DocumentError, match="timed out"):
        library.index("docs/probe.pdf")


def test_cli_uses_runtime_approval_and_prints_only_metadata(library, monkeypatch, capsys):
    root = Path(library.project.root)
    subprocess.run(["git", "init", "-q", str(root)], check=True, capture_output=True)
    (root / "docs/notes.txt").write_text("fixture text", encoding="utf-8")
    config = {"version": 2, "projects": [{"id": "demo", "root": str(root)}]}
    monkeypatch.setenv(RUNTIME_ENV, str(library.runtime.root))
    library.runtime.config.write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(SystemExit, match="1"):
        main(["document", "demo", "docs/notes.txt"])
    config["document_roots"] = {"demo": ["docs"]}
    library.runtime.config.write_text(json.dumps(config), encoding="utf-8")
    main(["document", "demo", "docs/notes.txt"])
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "indexed" and result["chunks"] == 1
    assert "fixture text" not in json.dumps(result)
    config["version"] = 1
    with pytest.raises(ConfigurationError):
        WorkbenchConfig.from_dict(config)
