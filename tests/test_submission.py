"""Recovery after a task group exists but not all submissions are confirmed."""

import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from parallel_web_tools.cli.commands import EXIT_API_ERROR, main
from parallel_web_tools.core.auth import ReauthenticationRequired


@pytest.fixture
def submission_client(monkeypatch):
    from parallel_web_tools.core import batch
    from parallel_web_tools.processors import csv

    # CSV can be imported lazily while another test patches the batch helper.
    # Ensure --no-wait exercises the real helper and mock only the SDK boundary.
    monkeypatch.setattr(csv, "create_task_group", batch.create_task_group)
    with patch.object(batch, "create_client") as client:
        yield client.return_value


@pytest.mark.parametrize("no_wait", [False, True])
@pytest.mark.parametrize("fault", ["short", "extra", "duplicate", "reused", "blank", "lost"])
def test_incomplete_submission_stops_and_reports_group(tmp_path, no_wait, fault, submission_client):
    source = tmp_path / "input.csv"
    source.write_text("company\n" + "".join(f"C{i}\n" for i in range(250)))
    target = tmp_path / "output.csv"
    target.write_text("previous results")
    args = [
        "enrich",
        "run",
        "--json",
        "--source-type",
        "csv",
        "--source",
        str(source),
        "--target",
        str(target),
        "--source-columns",
        '[{"name":"company","description":"Name"}]',
        "--enriched-columns",
        '[{"name":"ceo","description":"CEO"}]',
    ]
    if no_wait:
        args.append("--no-wait")

    ids = [f"run_{i}" for i in range(100, 200)]
    if fault == "short":
        ids.pop()
    elif fault == "extra":
        ids.append("extra")
    elif fault == "duplicate":
        ids[1] = ids[0]
    elif fault == "reused":
        ids[0] = "run_0"
    elif fault == "blank":
        ids[0] = " "

    group = submission_client.task_group
    group.create.return_value.task_group_id = "tgrp_recover"
    submission_client.with_options.return_value.task_group.add_runs.side_effect = [
        SimpleNamespace(run_ids=[f"run_{i}" for i in range(100)]),
        ConnectionError("response lost") if fault == "lost" else SimpleNamespace(run_ids=ids),
    ]
    result = CliRunner().invoke(main, args)

    assert submission_client.with_options.return_value.task_group.add_runs.call_count == 2
    group.retrieve.assert_not_called()
    assert target.read_text() == "previous results"
    assert result.exit_code == EXIT_API_ERROR
    error = json.loads(result.stdout)["error"]
    assert error["taskgroup_id"] == "tgrp_recover"
    assert (error["confirmed"], error["unconfirmed"], error["unsent"]) == (100, 100, 50)
    assert "parallel-cli enrich status tgrp_recover" in error["message"]
    if fault == "lost":
        assert error["type"] == "ConnectionError"
        assert "response lost" in error["message"]


@pytest.mark.parametrize(
    ("response", "code", "kind"),
    [
        (SimpleNamespace(run_ids="x"), 4, "ValueError"),
        (TimeoutError("timeout"), 5, "TimeoutError"),
        (ReauthenticationRequired("login required"), 3, "ReauthenticationRequired"),
    ],
)
def test_first_submission_error_preserves_exit_code(tmp_path, response, code, kind, submission_client):
    args = [
        "enrich",
        "run",
        "--data",
        '[{"company":"A"}]',
        "--target",
        str(tmp_path / "out.csv"),
        "--enriched-columns",
        '[{"name":"ceo","description":"CEO"}]',
        "--no-wait",
        "--json",
    ]
    group = submission_client.task_group
    group.create.return_value.task_group_id = "tgrp_first"
    submission_client.with_options.return_value.task_group.add_runs.side_effect = [response]
    result = CliRunner().invoke(main, args)
    assert result.exit_code == code, result.output
    error = json.loads(result.stdout)["error"]
    assert error["type"] == kind
    assert (error["confirmed"], error["unconfirmed"], error["unsent"]) == (0, 1, 0)


@pytest.mark.parametrize("oauth", [False, True])
@pytest.mark.parametrize("failure", ["timeout", "503"])
def test_sdk_does_not_replay_uncertain_batch(oauth, failure):
    """Exercise the SDK retry loop below add_runs, including OAuth client copies."""
    import httpx
    from pydantic import BaseModel

    from parallel_web_tools.core import auth, batch

    class Row(BaseModel):
        company: str

    accepted = []
    reads = 0

    def send(request, **kwargs):
        nonlocal reads
        if oauth:
            assert request.headers["Authorization"] == "Bearer offline-token"
        if request.method == "GET":
            reads += 1
            return httpx.Response(503 if reads == 1 else 200, request=request, json={"taskgroup_id": "tg"})
        if not request.url.path.endswith("/runs"):
            return httpx.Response(200, request=request, json={"taskgroup_id": "tg"})
        inputs = json.loads(request.content)["inputs"]
        ids = [f"run_{len(accepted) + i}" for i in range(len(inputs))]
        accepted.extend(ids)
        if len(accepted) == 100:
            if failure == "timeout":
                raise httpx.ReadTimeout("lost reply", request=request)
            return httpx.Response(503, request=request, json={"message": "unavailable"})
        return httpx.Response(200, request=request, json={"run_ids": ids})

    with (
        auth._build_client(None if oauth else "offline", "https://example.invalid", "cli") as client,
        patch.object(auth, "get_product_api_access_token", return_value="offline-token"),
        patch.object(batch, "create_client", return_value=client),
        patch.object(httpx.Client, "send", side_effect=send),
        patch("time.sleep"),
    ):
        with pytest.raises(batch.TaskGroupSubmissionError) as caught:
            batch.create_task_group([{"company": str(i)} for i in range(101)], Row, Row)
        exc = caught.value
        assert (exc.taskgroup_id, exc.confirmed, exc.unconfirmed, exc.unsent) == ("tg", 0, 100, 1)
        assert len(accepted) == 100
        # A transient read still uses the original client's retry policy.
        client.task_group.retrieve("tg")
        assert reads == 2
