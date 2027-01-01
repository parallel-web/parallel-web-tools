"""Exercise recovery across SDK clients using a real SSE stream over mock HTTP."""

import json
from contextlib import contextmanager
from unittest.mock import patch

import httpx
import pytest
from parallel import Parallel

from parallel_web_tools.core.resume import resume_results as download


def resume_results(client, group_id, db, *, expected):
    output = db.with_suffix(".json")
    download(client, group_id, db, expected=expected, output=output)
    rows = json.loads(output.read_text())
    output.unlink()
    return rows


def event(i):
    data = {
        "type": "task_run.state",
        "event_id": f"cursor-{i}",
        "run": {
            "run_id": f"r{i}",
            "status": "completed",
            "processor": "core-fast",
            "is_active": False,
            "interaction_id": "i",
            "taskgroup_id": "tg",
        },
        "input": {"input": {"company": "A"}, "processor": "core-fast"},
        "output": {"type": "json", "basis": [], "content": {"value": i}},
    }
    return f"event: task_run.state\ndata: {json.dumps(data)}\n\n".encode()


@contextmanager
def service(stream, cursors, revision="v1", total=3):
    def handle(req, **kwargs):
        assert req.method == "GET"
        if req.url.path.endswith("/runs"):
            cursors.append(req.url.params.get("last_event_id"))
            if isinstance(stream, httpx.SyncByteStream):
                return httpx.Response(200, request=req, headers={"content-type": "text/event-stream"}, stream=stream)
            return httpx.Response(200, request=req, headers={"content-type": "text/event-stream"}, content=stream)
        return httpx.Response(
            200,
            request=req,
            json={
                "taskgroup_id": "tg",
                "status": {
                    "is_active": False,
                    "num_task_runs": total,
                    "modified_at": revision,
                    "task_run_status_counts": {"completed": total},
                },
            },
        )

    with patch.object(httpx.Client, "send", side_effect=handle), Parallel(api_key="offline", max_retries=0) as client:
        yield client


def test_resume_after_truncated_stream(tmp_path):
    db = tmp_path / "recovery.db"
    cursors = []
    with service(event(1) + event(2), cursors) as client, pytest.raises(ValueError, match="2 of 3"):
        resume_results(client, "tg", db, expected=3)
    with service(event(3), cursors) as client:
        rows = resume_results(client, "tg", db, expected=3)
        assert [r["output"]["value"] for r in rows] == [1, 2, 3]
        assert resume_results(client, "tg", db, expected=3) == rows
    assert cursors == [None, "cursor-2"]
    assert db.stat().st_mode & 0o077 == 0
    with service(b"", cursors, revision="changed") as client, pytest.raises(ValueError, match="revision"):
        resume_results(client, "tg", db, expected=3)


def test_refuse_partial_group(tmp_path):
    cursors = []
    with service(b"", cursors, total=2) as client, pytest.raises(ValueError, match="complete group"):
        resume_results(client, "tg", tmp_path / "db", expected=3)
    assert not cursors


def test_duplicate_cannot_advance_cursor(tmp_path):
    db = tmp_path / "db"
    cursors = []
    with (
        service(event(1) + event(2).replace(b'"r2"', b'"r1"'), cursors) as client,
        pytest.raises(ValueError, match="Duplicate"),
    ):
        resume_results(client, "tg", db, expected=3)
    with service(event(2) + event(3), cursors) as client:
        assert len(resume_results(client, "tg", db, expected=3)) == 3
    assert cursors == [None, "cursor-1"]


def test_resume_after_connection_drops_mid_event(tmp_path):
    class Interrupted(httpx.SyncByteStream):
        def __iter__(self):
            yield event(1)
            yield event(2)[:35]
            raise httpx.ReadError("disconnected")

    db = tmp_path / "recovery.db"
    cursors = []
    with service(Interrupted(), cursors) as client, pytest.raises(httpx.ReadError):
        resume_results(client, "tg", db, expected=3)
    with service(event(2) + event(3), cursors) as client:
        rows = resume_results(client, "tg", db, expected=3)
    assert [r["run_id"] for r in rows] == ["r1", "r2", "r3"]
    assert cursors == [None, "cursor-1"]


@pytest.mark.parametrize(
    "invalid",
    [
        event(1).replace(b'"cursor-1"', b"null"),
        event(1).replace(b'"completed"', b'"failed"'),
        event(1).replace(b'"tg"', b'"different"'),
    ],
)
def test_invalid_result_never_advances_cursor(tmp_path, invalid):
    db = tmp_path / "db"
    cursors = []
    with service(invalid, cursors) as client, pytest.raises(ValueError):
        resume_results(client, "tg", db, expected=3)
    with service(event(1) + event(2) + event(3), cursors) as client:
        assert len(resume_results(client, "tg", db, expected=3)) == 3
    assert cursors == [None, None]


def test_excess_event_never_seals_checkpoint(tmp_path):
    db = tmp_path / "db"
    cursors = []
    with service(event(1) + event(2) + event(3) + event(4), cursors) as client, pytest.raises(ValueError):
        resume_results(client, "tg", db, expected=3)
    assert not db.with_suffix(".json").exists()
    with service(event(3), cursors) as client:
        assert len(resume_results(client, "tg", db, expected=3)) == 3
    assert cursors == [None, "cursor-2"]


def test_late_output_collision_allows_export_without_redownload(tmp_path):
    db = tmp_path / "db"
    output = tmp_path / "out.json"
    cursors = []

    def collide(src, dest):
        dest.write_text("other writer")
        raise FileExistsError()

    with service(event(1), cursors, total=1) as client:
        with patch("parallel_web_tools.core.resume.os.link", side_effect=collide), pytest.raises(FileExistsError):
            download(client, "tg", db, expected=1, output=output)
        assert output.read_text() == "other writer"
        assert set(tmp_path.iterdir()) == {db, output}
        download(client, "tg", db, expected=1, output=tmp_path / "new.json")
    assert cursors == [None]


@pytest.mark.parametrize("suffix", ["", "-journal", "-wal", "-shm"])
def test_reject_output_alias(tmp_path, suffix):
    with service(b"", []) as client, pytest.raises(ValueError, match="separate"):
        download(client, "tg", tmp_path / "db", expected=1, output=tmp_path / ("db" + suffix))
    assert not list(tmp_path.iterdir())


def test_cli_interrupted_then_resumed(tmp_path):
    from click.testing import CliRunner

    from parallel_web_tools.cli.commands import main

    output = tmp_path / "new.json"
    checkpoint = tmp_path / "private.db"
    args = ["enrich", "resume", "tg", "--expected", "3", "--checkpoint", str(checkpoint), "-o", str(output), "--json"]
    cursors = []
    for stream, code in [(event(1), 4), (event(2) + event(3), 0), (b"", 2)]:
        with (
            service(stream, cursors) as client,
            patch("parallel_web_tools.core.auth.create_client", return_value=client),
        ):
            result = CliRunner().invoke(main, args)
            assert result.exit_code == code, result.output
            payload = json.loads(result.stdout)
            if code == 4:
                assert "1 of 3" in payload["error"]["message"]
                assert not output.exists()
            elif code == 0:
                assert payload["num_runs"] == 3
    assert cursors == [None, "cursor-1"]
    assert [r["run_id"] for r in json.loads(output.read_text())] == ["r1", "r2", "r3"]
