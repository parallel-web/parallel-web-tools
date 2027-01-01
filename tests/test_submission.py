"""Recovery after a task group exists but not all submissions are confirmed."""

import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from parallel_web_tools.cli.commands import EXIT_API_ERROR, main
from parallel_web_tools.core.auth import ReauthenticationRequired


@pytest.mark.parametrize("no_wait", [False, True])
@pytest.mark.parametrize("fault", ["short", "extra", "duplicate", "reused", "blank", "lost"])
def test_incomplete_submission_stops_and_reports_group(tmp_path, no_wait, fault):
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

    with patch("parallel_web_tools.core.batch.create_client") as client:
        group = client.return_value.task_group
        group.create.return_value.task_group_id = "tgrp_recover"
        group.add_runs.side_effect = [
            SimpleNamespace(run_ids=[f"run_{i}" for i in range(100)]),
            ConnectionError("response lost") if fault == "lost" else SimpleNamespace(run_ids=ids),
        ]
        result = CliRunner().invoke(main, args)

    assert group.add_runs.call_count == 2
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
def test_first_submission_error_preserves_exit_code(tmp_path, response, code, kind):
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
    with patch("parallel_web_tools.core.batch.create_client") as client:
        group = client.return_value.task_group
        group.create.return_value.task_group_id = "tgrp_first"
        group.add_runs.side_effect = [response]
        result = CliRunner().invoke(main, args)
    assert result.exit_code == code, result.output
    error = json.loads(result.stdout)["error"]
    assert error["type"] == kind
    assert (error["confirmed"], error["unconfirmed"], error["unsent"]) == (0, 1, 0)
