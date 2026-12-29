"""Exercise file publication through the enrichment processors."""

import json
import os
import stat
from unittest.mock import patch

import pytest

from parallel_web_tools.core.schema import Column, InputSchema, SourceType
from parallel_web_tools.processors.csv import process_csv
from parallel_web_tools.processors.json import process_json


@pytest.fixture(params=["csv", "json"])
def enrichment(request, tmp_path):
    fmt = request.param
    source = tmp_path / f"source.{fmt}"
    source.write_text("name\nAda\nGrace\n" if fmt == "csv" else '[{"name":"Ada"},{"name":"Grace"}]')
    process = process_csv if fmt == "csv" else process_json

    def run(target, rows):
        schema = InputSchema(
            source=str(source),
            target=str(target),
            source_type=SourceType(fmt),
            source_columns=[Column("name", "Name")],
            enriched_columns=[Column("city", "City")],
        )
        with patch(f"parallel_web_tools.processors.{fmt}.run_tasks", return_value=rows):
            process(schema)

    return source, run


@pytest.mark.parametrize("destination", ["new", "existing", "in-place"])
def test_late_serialization_error_preserves_files(enrichment, tmp_path, destination):
    source, run = enrichment
    target = source if destination == "in-place" else tmp_path / "target"
    if destination == "existing":
        target.write_bytes(b"previous results\n")
    before = {p: p.read_bytes() for p in tmp_path.iterdir()}
    # A real writer emits at least one valid record before rejecting the next.
    if source.suffix == ".csv":
        bad, error = {"name": "Grace", "unexpected": True}, ValueError
    else:
        bad, error = {"name": "Grace", "city": object()}, TypeError
    with pytest.raises(error):
        run(target, [{"name": "Ada", "city": "London"}, bad])
    assert {p: p.read_bytes() for p in tmp_path.iterdir()} == before


def test_successful_in_place_write(enrichment, tmp_path):
    source, run = enrichment
    source.chmod(0o600)
    mode = stat.S_IMODE(source.stat().st_mode)
    rows = [{"name": "Ada", "city": "London, UK"}, {"name": "Grace", "city": "New York"}]
    run(source, rows)
    if source.suffix == ".csv":
        assert source.read_bytes() == b'name,city\r\nAda,"London, UK"\r\nGrace,New York\r\n'
    else:
        assert source.read_text() == json.dumps(rows, indent=2)
    assert stat.S_IMODE(source.stat().st_mode) == mode
    assert list(tmp_path.iterdir()) == [source]


def test_replace_error_preserves_output(enrichment, tmp_path):
    source, run = enrichment
    before = source.read_bytes()
    with patch("os.replace", side_effect=PermissionError("busy")), pytest.raises(PermissionError, match="busy"):
        run(source, [{"name": "Ada", "city": "London"}])
    assert source.read_bytes() == before
    assert list(tmp_path.iterdir()) == [source]


@pytest.mark.skipif(os.name == "nt", reason="Creating symlinks may require elevated permissions")
def test_write_through_relative_symlink(enrichment, tmp_path):
    source, run = enrichment
    link = tmp_path / "latest"
    link.symlink_to(source.name)
    run(link, [{"name": "Ada", "city": "London"}])
    assert link.is_symlink()
    assert "London" in source.read_text()


@pytest.mark.skipif(os.name == "nt", reason="POSIX file permissions")
def test_read_only_target_is_not_replaced(enrichment):
    source, run = enrichment
    before = source.read_bytes()
    source.chmod(0o400)
    if os.access(source, os.W_OK):
        pytest.skip("User can write to read-only files")
    with pytest.raises(PermissionError):
        run(source, [{"name": "Ada", "city": "London"}])
    assert source.read_bytes() == before


def test_output_stays_visible_until_close(tmp_path):
    from parallel_web_tools.processors._output import output_file

    target = tmp_path / "results"
    target.write_text("before")
    with output_file(str(target)) as stream:
        stream.write("after")
        stream.flush()
        assert target.read_text() == "before"
    assert target.read_text() == "after"
