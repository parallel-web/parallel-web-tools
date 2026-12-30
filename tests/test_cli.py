"""Tests for the CLI commands."""

import importlib
import json
import os
import re
import sys
from datetime import date, datetime, timezone
from unittest import mock

import pytest
from click.testing import CliRunner
from parallel.types.decision_response import DecisionResponse

from parallel_web_tools.cli.commands import (
    EXIT_API_ERROR,
    EXIT_AUTH_ERROR,
    EXIT_BAD_INPUT,
    EXIT_TIMEOUT,
    _content_to_markdown,
    _handle_error,
    build_config_from_args,
    build_extract_v1_kwargs,
    build_search_v1_kwargs,
    main,
    parse_columns,
    parse_comma_separated,
    parse_inline_data,
    suggest_from_intent,
    validate_enrich_args,
    write_json_output,
)
from parallel_web_tools.core import credentials, service
from parallel_web_tools.core.service_types import UsageResponse


@pytest.fixture
def runner():
    """Create a CLI test runner."""
    return CliRunner()


@pytest.fixture
def mock_cli_client():
    """Patch CLI client creation and return the injected mock client."""
    client = mock.MagicMock()
    with mock.patch("parallel_web_tools.core.auth.get_client", return_value=client):
        yield client


class TestParseCommaSeparated:
    """Tests for parse_comma_separated helper function."""

    def test_single_value(self):
        """Should handle single value."""
        result = parse_comma_separated(("example.com",))
        assert result == ["example.com"]

    def test_comma_separated(self):
        """Should split comma-separated values."""
        result = parse_comma_separated(("google.com,github.com",))
        assert result == ["google.com", "github.com"]

    def test_repeated_flags(self):
        """Should handle repeated flags."""
        result = parse_comma_separated(("google.com", "github.com"))
        assert result == ["google.com", "github.com"]

    def test_mixed_usage(self):
        """Should handle mix of comma-separated and repeated."""
        result = parse_comma_separated(("google.com,github.com", "twitter.com"))
        assert result == ["google.com", "github.com", "twitter.com"]

    def test_whitespace_handling(self):
        """Should trim whitespace around values."""
        result = parse_comma_separated(("google.com , github.com",))
        assert result == ["google.com", "github.com"]

    def test_empty_tuple(self):
        """Should return empty list for empty tuple."""
        result = parse_comma_separated(())
        assert result == []

    def test_skips_empty_strings(self):
        """Should skip empty strings from trailing commas."""
        result = parse_comma_separated(("google.com,",))
        assert result == ["google.com"]


class TestParseColumns:
    """Tests for parse_columns helper function."""

    def test_parse_valid_columns(self):
        """Should parse valid JSON columns."""
        json_str = '[{"name": "company", "description": "Company name"}]'
        result = parse_columns(json_str)
        assert result == [{"name": "company", "description": "Company name"}]

    def test_parse_multiple_columns(self):
        """Should parse multiple columns."""
        json_str = '[{"name": "a", "description": "A"}, {"name": "b", "description": "B"}]'
        result = parse_columns(json_str)
        assert result is not None
        assert len(result) == 2
        assert result[0]["name"] == "a"
        assert result[1]["name"] == "b"

    def test_parse_none(self):
        """Should return None for None input."""
        assert parse_columns(None) is None

    def test_parse_invalid_json(self):
        """Should raise BadParameter for invalid JSON."""
        from click import BadParameter

        with pytest.raises(BadParameter):
            parse_columns("not valid json")

    def test_parse_not_array(self):
        """Should raise BadParameter for non-array JSON."""
        from click import BadParameter

        with pytest.raises(BadParameter):
            parse_columns('{"name": "test"}')

    def test_parse_missing_name(self):
        """Should raise BadParameter for missing name field."""
        from click import BadParameter

        with pytest.raises(BadParameter):
            parse_columns('[{"description": "test"}]')

    def test_parse_missing_description(self):
        """Should raise BadParameter for missing description field."""
        from click import BadParameter

        with pytest.raises(BadParameter):
            parse_columns('[{"name": "test"}]')


class TestBuildConfigFromArgs:
    """Tests for build_config_from_args helper function."""

    def test_build_config(self):
        """Should build config dict from args."""
        config = build_config_from_args(
            source_type="csv",
            source="input.csv",
            target="output.csv",
            source_columns=[{"name": "a", "description": "A"}],
            enriched_columns=[{"name": "b", "description": "B"}],
            processor="core-fast",
        )

        assert config["source_type"] == "csv"
        assert config["source"] == "input.csv"
        assert config["target"] == "output.csv"
        assert config["processor"] == "core-fast"
        assert len(config["source_columns"]) == 1
        assert len(config["enriched_columns"]) == 1


class TestParseInlineData:
    """Tests for parse_inline_data helper function."""

    def test_parse_valid_data(self):
        """Should parse valid JSON array and create temp CSV."""
        data = '[{"company": "Google", "industry": "Tech"}, {"company": "Apple", "industry": "Tech"}]'
        csv_path, source_columns = parse_inline_data(data)

        try:
            # Verify temp file was created
            assert os.path.exists(csv_path)
            assert csv_path.endswith(".csv")

            # Verify source columns were inferred
            assert len(source_columns) == 2
            col_names = [c["name"] for c in source_columns]
            assert "company" in col_names
            assert "industry" in col_names

            # Verify CSV content
            import csv as csv_module

            with open(csv_path) as f:
                reader = csv_module.DictReader(f)
                rows = list(reader)
                assert len(rows) == 2
                assert rows[0]["company"] == "Google"
                assert rows[1]["company"] == "Apple"
        finally:
            os.unlink(csv_path)

    def test_parse_single_item(self):
        """Should work with a single item array."""
        data = '[{"name": "Test"}]'
        csv_path, source_columns = parse_inline_data(data)

        try:
            assert os.path.exists(csv_path)
            assert len(source_columns) == 1
            assert source_columns[0]["name"] == "name"
        finally:
            os.unlink(csv_path)

    def test_parse_invalid_json(self):
        """Should raise BadParameter for invalid JSON."""
        from click import BadParameter

        with pytest.raises(BadParameter, match="Invalid JSON"):
            parse_inline_data("not valid json")

    def test_parse_not_array(self):
        """Should raise BadParameter for non-array JSON."""
        from click import BadParameter

        with pytest.raises(BadParameter, match="must be a JSON array"):
            parse_inline_data('{"name": "test"}')

    def test_parse_empty_array(self):
        """Should raise BadParameter for empty array."""
        from click import BadParameter

        with pytest.raises(BadParameter, match="cannot be empty"):
            parse_inline_data("[]")

    def test_parse_not_objects(self):
        """Should raise BadParameter for array of non-objects."""
        from click import BadParameter

        with pytest.raises(BadParameter, match="array of objects"):
            parse_inline_data('["a", "b", "c"]')


class TestMainCLI:
    """Tests for the main CLI group."""

    def test_help(self, runner):
        """Should show help message."""
        result = runner.invoke(main, ["--help"])
        assert result.exit_code == 0
        assert "Parallel CLI" in result.output
        assert "auth" in result.output
        assert "login" in result.output
        assert "search" in result.output
        assert "extract" in result.output
        assert "enrich" in result.output
        assert "skills" in result.output

    def test_version(self, runner):
        """Should show version."""
        result = runner.invoke(main, ["--version"])
        assert result.exit_code == 0
        from parallel_web_tools import __version__

        assert __version__ in result.output


class TestAuthCommand:
    """Tests for the auth command."""

    def test_auth_with_env_var(self, runner, tmp_path):
        """Should show authenticated via environment when no stored credentials."""
        token_file = tmp_path / "nonexistent.json"
        with mock.patch.dict(os.environ, {"PARALLEL_API_KEY": "test-key"}):
            with (
                mock.patch("parallel_web_tools.core.credentials.CREDENTIALS_FILE", token_file),
                mock.patch("parallel_web_tools.core.credentials.LEGACY_CREDENTIALS_FILE", token_file),
            ):
                result = runner.invoke(main, ["auth"])
                assert result.exit_code == 0
                assert "PARALLEL_API_KEY" in result.output or "environment" in result.output

    def test_auth_not_authenticated(self, runner, tmp_path):
        """Should show not authenticated when no credentials."""
        token_file = tmp_path / "nonexistent.json"

        with mock.patch.dict(os.environ, {}, clear=True):
            os.environ.pop("PARALLEL_API_KEY", None)
            with (
                mock.patch("parallel_web_tools.core.credentials.CREDENTIALS_FILE", token_file),
                mock.patch("parallel_web_tools.core.credentials.LEGACY_CREDENTIALS_FILE", token_file),
            ):
                result = runner.invoke(main, ["auth"])
                assert result.exit_code == 0
                assert "Not authenticated" in result.output or "not" in result.output.lower()

    def test_auth_warns_when_env_var_overrides_stored(self, runner):
        """When PARALLEL_API_KEY is set AND stored creds exist, the override must be obvious."""
        status = {
            "authenticated": True,
            "method": "environment",
            "env_var_set": True,
            "has_stored_credentials": True,
            "stored_overridden_by_env": True,
            "token_file": "/tmp/auth.json",
            "version": 1,
            "selected_org_id": "org_123",
            "selected_org_name": "Acme Org",
            "has_control_api_tokens": True,
        }
        with mock.patch("parallel_web_tools.cli.commands.get_auth_status", return_value=status):
            result = runner.invoke(main, ["auth"])

        assert result.exit_code == 0
        # Active source labelled.
        assert "PARALLEL_API_KEY" in result.output
        # Override is loud.
        assert "OVERRIDES" in result.output
        # Stored org is shown so the user knows what's being shadowed.
        assert "Acme Org" in result.output
        assert "inactive" in result.output

    def test_auth_json_includes_selected_org_name(self, runner):
        """Should include selected org name in JSON output for OAuth auth."""
        status = {
            "authenticated": True,
            "method": "oauth",
            "token_file": "/tmp/auth.json",
            "version": 1,
            "selected_org_id": "org_123",
            "selected_org_name": "Acme Org",
            "has_control_api_tokens": True,
        }

        with mock.patch("parallel_web_tools.cli.commands.get_auth_status", return_value=status):
            result = runner.invoke(main, ["auth", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.output)
        assert output["selected_org_name"] == "Acme Org"


class TestLogoutCommand:
    """Tests for the logout command."""

    def test_logout_no_credentials(self, runner, tmp_path):
        """Should handle logout when no credentials exist."""
        token_file = tmp_path / "nonexistent.json"

        with (
            mock.patch("parallel_web_tools.core.credentials.CREDENTIALS_FILE", token_file),
            mock.patch("parallel_web_tools.core.credentials.LEGACY_CREDENTIALS_FILE", token_file),
        ):
            result = runner.invoke(main, ["logout"])
            assert result.exit_code == 0
            assert "No stored credentials" in result.output or "no" in result.output.lower()


class TestSearchCommandHelp:
    """Tests for the search command help and validation."""

    def test_search_help(self, runner):
        """Should show search help."""
        result = runner.invoke(main, ["search", "--help"])
        assert result.exit_code == 0
        assert "Search the web" in result.output
        assert "--json" in result.output

    def test_search_help_shows_comma_separated(self, runner):
        """Should mention comma-separated in domain options help."""
        result = runner.invoke(main, ["search", "--help"])
        assert result.exit_code == 0
        assert "--include-domains" in result.output
        assert "--exclude-domains" in result.output
        assert "comma-separated" in result.output

    def test_search_help_prioritizes_native_modes(self, runner):
        """Should list V1-native modes before deprecated aliases."""
        result = runner.invoke(main, ["search", "--help"])
        assert result.exit_code == 0
        assert "--mode [turbo|fast|basic|advanced|one-shot|agentic]" in result.output
        assert "Deprecated aliases" in result.output

    def test_search_help_describes_after_date_as_inclusive(self, runner):
        """Should reflect the API's inclusive after_date behavior."""
        result = runner.invoke(main, ["search", "--help"])
        assert result.exit_code == 0
        assert "published on or after" in result.output

    def test_search_help_does_not_claim_excerpt_minimum(self, runner):
        """Search accepts excerpt sizes below the removed 1000-character minimum."""
        result = runner.invoke(main, ["search", "--help"])
        assert result.exit_code == 0
        assert "--excerpt-max-chars-per-result" in result.output
        assert "min 1000" not in result.output

    def test_search_no_args(self, runner):
        """Should error without objective or query."""
        result = runner.invoke(main, ["search"])
        assert result.exit_code != 0
        assert "objective" in result.output.lower() or "query" in result.output.lower()


class TestExtractCommandHelp:
    """Tests for the extract command help."""

    def test_extract_help(self, runner):
        """Should show extract help."""
        result = runner.invoke(main, ["extract", "--help"])
        assert result.exit_code == 0
        assert "Extract content" in result.output
        assert "--json" in result.output

    def test_extract_help_does_not_claim_excerpt_minimum(self, runner):
        """Extract accepts excerpt sizes below the removed 1000-character minimum."""
        result = runner.invoke(main, ["extract", "--help"])
        assert result.exit_code == 0
        assert "--excerpt-max-chars-per-result" in result.output
        assert "min 1000" not in result.output


class TestFetchCommand:
    """Tests for the fetch command (alias for extract)."""

    def test_fetch_help(self, runner):
        """Should show fetch help (same as extract)."""
        result = runner.invoke(main, ["fetch", "--help"])
        assert result.exit_code == 0
        assert "Extract content" in result.output
        assert "--json" in result.output

    def test_fetch_in_main_help(self, runner):
        """Should show fetch as a command in main help."""
        result = runner.invoke(main, ["--help"])
        assert result.exit_code == 0
        assert "fetch" in result.output


class TestEnrichGroup:
    """Tests for the enrich command group."""

    def test_enrich_help(self, runner):
        """Should show enrich subcommands."""
        result = runner.invoke(main, ["enrich", "--help"])
        assert result.exit_code == 0
        assert "run" in result.output
        assert "plan" in result.output
        assert "suggest" in result.output
        assert "deploy" in result.output


class TestEnrichRunCommand:
    """Tests for the enrich run command."""

    @pytest.mark.parametrize("output_json", [False, True])
    def test_timeout_preserves_target_and_reports_group(self, runner, tmp_path, output_json):
        target = tmp_path / "results.csv"
        target.write_bytes(b"previous results\n")
        args = [
            "enrich",
            "run",
            "--data",
            json.dumps([{"company": "A"}, {"company": "B"}]),
            "--target",
            str(target),
            "--enriched-columns",
            json.dumps([{"name": "ceo", "type": "str", "description": "CEO name"}]),
        ]
        if output_json:
            args.append("--json")

        # The group is still active when the wait budget expires. One row is already available.
        with (
            mock.patch("parallel_web_tools.core.batch.create_task_group", return_value={"taskgroup_id": "tgrp_test"}),
            mock.patch("parallel_web_tools.core.batch.create_client") as client,
            mock.patch("parallel_web_tools.core.batch.time") as clock,
        ):
            clock.time.side_effect = [0, 0, 3601]
            group = client.return_value.task_group
            group.retrieve.return_value.status.is_active = True
            group.get_runs.return_value = [
                mock.Mock(
                    type="task_run.state",
                    input=mock.Mock(input={"company": "A"}),
                    output=mock.Mock(content={"ceo": "Jane"}),
                )
            ]
            result = runner.invoke(main, args)

        assert target.read_bytes() == b"previous results\n"
        group.retrieve.assert_called_once_with("tgrp_test")
        group.get_runs.assert_not_called()
        assert result.exit_code == EXIT_TIMEOUT
        if output_json:
            error = json.loads(result.stdout)["error"]
            assert error["type"] == "TimeoutError"
            message = error["message"]
        else:
            message = result.output

        message = " ".join(message.split())
        assert "Polling won't update the original target" in message
        assert "parallel-cli enrich poll tgrp_test --output tgrp_test.json" in message

    @pytest.mark.parametrize("command", ["run", "poll"])
    @pytest.mark.parametrize("run_ids", [["a"], ["a", "a"], []], ids=["short", "duplicate", "empty"])
    def test_incomplete_stream_preserves_target(self, runner, tmp_path, command, run_ids):
        target = tmp_path / ("results.csv" if command == "run" else "results.json")
        target.write_bytes(b"previous results\n")
        args = ["enrich", command, "--json"]
        if command == "run":
            args.extend(
                [
                    "--data",
                    json.dumps([{"company": "A"}, {"company": "B"}]),
                    "--target",
                    str(target),
                    "--enriched-columns",
                    json.dumps([{"name": "ceo", "type": "str", "description": "CEO name"}]),
                ]
            )
        else:
            args.extend(["tgrp_test", "--output", str(target)])

        with (
            mock.patch("parallel_web_tools.core.batch.create_task_group", return_value={"taskgroup_id": "tgrp_test"}),
            mock.patch("parallel_web_tools.core.batch.create_client") as client,
        ):
            group = client.return_value.task_group
            group.retrieve.return_value.status = mock.Mock(
                is_active=False, num_task_runs=2, task_run_status_counts={"completed": 2}
            )
            group.get_runs.return_value = [
                mock.Mock(
                    type="task_run.state",
                    run=mock.Mock(run_id=run_id, status="completed"),
                    input=mock.Mock(input={"company": "A"}),
                    output=mock.Mock(content={"ceo": "Jane"}),
                )
                for run_id in run_ids
            ]
            result = runner.invoke(main, args)

        assert target.read_bytes() == b"previous results\n"
        assert result.exit_code == EXIT_API_ERROR
        message = json.loads(result.stdout)["error"]["message"]
        assert f"{len(set(run_ids))} of 2" in message
        assert "parallel-cli enrich poll tgrp_test" in message

    @pytest.mark.parametrize(
        ("status", "content", "reason"),
        [
            ("failed", None, "1 unsuccessful"),
            ("cancelled", None, "1 unsuccessful"),
            ("completed", None, "1 missing output"),
            ("completed", {"ceo": {"private": "sensitive-value"}}, "1 invalid"),
        ],
    )
    def test_unusable_run_preserves_json_target(self, runner, tmp_path, status, content, reason, caplog):
        source = tmp_path / "companies.json"
        source.write_text('[{"company":"A"},{"company":"B"}]')
        target = tmp_path / "results.json"
        target.write_bytes(b'[{"previous":true}]')
        args = [
            "enrich",
            "run",
            "--json",
            "--source-type",
            "json",
            "--source",
            str(source),
            "--target",
            str(target),
            "--source-columns",
            '[{"name":"company","description":"Company"}]',
            "--enriched-columns",
            '[{"name":"ceo","description":"CEO name"}]',
        ]
        with (
            mock.patch("parallel_web_tools.core.batch.create_task_group", return_value={"taskgroup_id": "tgrp_test"}),
            mock.patch("parallel_web_tools.core.batch.create_client") as client,
        ):
            group = client.return_value.task_group
            group.retrieve.return_value.status = mock.Mock(
                is_active=False,
                num_task_runs=2,
                task_run_status_counts={"completed": 2} if status == "completed" else {"completed": 1, status: 1},
            )
            group.get_runs.return_value = [
                mock.Mock(
                    type="task_run.state",
                    run=mock.Mock(run_id="a", status="completed"),
                    input=mock.Mock(input={"company": "A"}),
                    output=mock.Mock(content={"ceo": "Jane"}),
                ),
                mock.Mock(
                    type="task_run.state",
                    run=mock.Mock(run_id="b", status=status),
                    input=mock.Mock(input={"company": "B"}),
                    output=mock.Mock(content=content) if content else None,
                ),
            ]
            result = runner.invoke(main, args)
        assert target.read_bytes() == b'[{"previous":true}]'
        assert result.exit_code == EXIT_API_ERROR
        message = json.loads(result.stdout)["error"]["message"]
        assert "1 of 2" in message and reason in message
        assert "parallel-cli enrich poll tgrp_test --output tgrp_test.json" in message
        assert "sensitive-value" not in result.output + caplog.text

    def test_enrich_run_help(self, runner):
        """Should show enrich run help."""
        result = runner.invoke(main, ["enrich", "run", "--help"])
        assert result.exit_code == 0
        assert "--source-type" in result.output
        assert "--source" in result.output
        assert "--target" in result.output
        assert "--intent" in result.output

    def test_enrich_run_no_args(self, runner):
        """Should error without config or CLI args."""
        result = runner.invoke(main, ["enrich", "run"])
        assert result.exit_code != 0
        assert "config" in result.output.lower() or "arguments" in result.output.lower()

    def test_enrich_run_missing_required(self, runner):
        """Should error with partial CLI args."""
        result = runner.invoke(main, ["enrich", "run", "--source-type", "csv"])
        assert result.exit_code != 0
        assert "Missing" in result.output or "required" in result.output.lower()

    def test_enrich_run_both_enriched_and_intent(self, runner):
        """Should error when both --enriched-columns and --intent provided."""
        result = runner.invoke(
            main,
            [
                "enrich",
                "run",
                "--source-type",
                "csv",
                "--source",
                "input.csv",
                "--target",
                "output.csv",
                "--source-columns",
                '[{"name": "a", "description": "A"}]',
                "--enriched-columns",
                '[{"name": "b", "description": "B"}]',
                "--intent",
                "Find something",
            ],
        )
        assert result.exit_code != 0
        assert "either" in result.output.lower() or "not both" in result.output.lower()

    def test_enrich_run_help_shows_data_option(self, runner):
        """Should show --data option in help."""
        result = runner.invoke(main, ["enrich", "run", "--help"])
        assert result.exit_code == 0
        assert "--data" in result.output
        assert "Inline JSON data" in result.output

    def test_enrich_run_data_and_source_error(self, runner):
        """Should error when both --data and --source provided."""
        result = runner.invoke(
            main,
            [
                "enrich",
                "run",
                "--data",
                '[{"company": "Google"}]',
                "--source",
                "input.csv",
                "--target",
                "output.csv",
                "--intent",
                "Find CEO",
            ],
        )
        assert result.exit_code != 0
        assert "data" in result.output.lower() and "source" in result.output.lower()

    def test_enrich_run_data_with_non_csv_error(self, runner):
        """Should error when --data used with non-csv source type."""
        result = runner.invoke(
            main,
            [
                "enrich",
                "run",
                "--data",
                '[{"company": "Google"}]',
                "--source-type",
                "duckdb",
                "--target",
                "output.csv",
                "--intent",
                "Find CEO",
            ],
        )
        assert result.exit_code != 0
        assert "csv" in result.output.lower()

    def test_enrich_run_data_invalid_json(self, runner):
        """Should error with invalid JSON data."""
        result = runner.invoke(
            main,
            [
                "enrich",
                "run",
                "--data",
                "not valid json",
                "--target",
                "output.csv",
                "--intent",
                "Find CEO",
            ],
        )
        assert result.exit_code != 0
        assert "invalid" in result.output.lower() or "json" in result.output.lower()


class TestEnrichPlanCommand:
    """Tests for the enrich plan command."""

    def test_enrich_plan_help(self, runner):
        """Should show enrich plan help."""
        result = runner.invoke(main, ["enrich", "plan", "--help"])
        assert result.exit_code == 0
        assert "--output" in result.output or "-o" in result.output
        assert "--intent" in result.output

    def test_enrich_plan_non_interactive(self, runner, tmp_path):
        """Should create config file in non-interactive mode."""
        output_file = tmp_path / "config.yaml"

        result = runner.invoke(
            main,
            [
                "enrich",
                "plan",
                "-o",
                str(output_file),
                "--source-type",
                "csv",
                "--source",
                "input.csv",
                "--target",
                "output.csv",
                "--source-columns",
                '[{"name": "company", "description": "Company name"}]',
                "--enriched-columns",
                '[{"name": "ceo", "description": "CEO name", "type": "str"}]',
            ],
        )

        assert result.exit_code == 0
        assert output_file.exists()

        # Verify YAML content
        import yaml

        with open(output_file) as f:
            config = yaml.safe_load(f)

        assert config["source_type"] == "csv"
        assert config["source"] == "input.csv"
        assert config["target"] == "output.csv"


class TestEnrichSuggestCommand:
    """Tests for the enrich suggest command."""

    def test_enrich_suggest_help(self, runner):
        """Should show enrich suggest help."""
        result = runner.invoke(main, ["enrich", "suggest", "--help"])
        assert result.exit_code == 0
        assert "--json" in result.output

    def test_enrich_suggest_with_json_output(self, runner):
        """Should output JSON format."""
        mock_response = {
            "output_schema": {
                "properties": {
                    "ceo": {"type": "string", "description": "CEO name"},
                    "revenue": {"type": "number", "description": "Annual revenue"},
                }
            },
            "title": "Company info",
            "warnings": [],
        }

        client = mock.MagicMock()
        client.post.side_effect = lambda path, **kwargs: (
            mock_response if path == "/v1beta/tasks/suggest" else {"recommended_processors": ["core"]}
        )
        with mock.patch("parallel_web_tools.core.auth.get_client", return_value=client):
            result = runner.invoke(main, ["enrich", "suggest", "Find CEO and revenue", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.output)
        assert "enriched_columns" in output
        assert output["processor"] == "core"


class TestEnrichDeployCommand:
    """Tests for the enrich deploy command."""

    def test_enrich_deploy_help(self, runner):
        """Should show enrich deploy help."""
        result = runner.invoke(main, ["enrich", "deploy", "--help"])
        assert result.exit_code == 0
        assert "--system" in result.output
        assert "--project" in result.output
        assert "bigquery" in result.output

    def test_enrich_deploy_bigquery_no_project(self, runner):
        """Should error without --project for BigQuery."""
        result = runner.invoke(main, ["enrich", "deploy", "--system", "bigquery"])
        assert result.exit_code != 0
        assert "project" in result.output.lower()

    def test_enrich_deploy_without_api_key_is_a_usage_error(self, runner):
        """An OAuth login has no API key to store in the deployed function."""
        with mock.patch(
            "parallel_web_tools.core.auth.get_api_key", side_effect=ValueError("Parallel API key required.")
        ):
            result = runner.invoke(main, ["enrich", "deploy", "--system", "bigquery", "--project", "p"])
        assert result.exit_code == 2
        assert "--api-key" in result.output


class TestSuggestFromIntent:
    """Tests for suggest_from_intent helper function."""

    @staticmethod
    def _client(suggest: dict, processor: dict | Exception) -> mock.MagicMock:
        """A Parallel client stub that answers both suggest endpoints."""

        def post(path, **kwargs):
            if path == "/v1beta/tasks/suggest":
                return suggest
            if isinstance(processor, Exception):
                raise processor
            return processor

        client = mock.MagicMock()
        client.post.side_effect = post
        return client

    def test_suggest_from_intent_basic(self):
        """Should call Parallel API through the SDK client and parse the response."""
        suggest = {
            "output_schema": {"properties": {"ceo": {"type": "string", "description": "CEO name"}}},
            "title": "Find CEO",
            "warnings": [],
        }
        client = self._client(suggest, {"recommended_processors": ["pro"]})

        with mock.patch("parallel_web_tools.core.auth.get_client", return_value=client) as mock_get_client:
            result = suggest_from_intent("Find the CEO")

        mock_get_client.assert_called_once_with(source="cli")
        assert result["enriched_columns"] == [{"name": "ceo", "description": "CEO name", "type": "str"}]
        assert result["processor"] == "pro"
        assert result["title"] == "Find CEO"

    def test_suggest_from_intent_with_source_columns(self):
        """Should include source columns context in intent."""
        suggest = {"output_schema": {"properties": {"ceo": {"type": "string", "description": "CEO"}}}}
        client = self._client(suggest, {"recommended_processors": []})

        with mock.patch("parallel_web_tools.core.auth.get_client", return_value=client):
            source_cols = [{"name": "company", "description": "Company name"}]
            result = suggest_from_intent("Find CEO", source_cols)

        assert "enriched_columns" in result
        first_call = client.post.call_args_list[0]
        assert "- company: Company name" in first_call.kwargs["body"]["user_intent"]

    def test_processor_suggestion_failure_uses_default(self):
        suggest = {"output_schema": {"properties": {}}}
        client = self._client(suggest, RuntimeError("boom"))

        with mock.patch("parallel_web_tools.core.auth.get_client", return_value=client):
            result = suggest_from_intent("Find CEO")

        assert result["processor"] == "core-fast"


class TestCLIExtrasAndStandaloneMode:
    """Tests for CLI extras detection and standalone mode behavior.

    The standalone CLI (PyInstaller binary) has limited features:
    - No YAML config file support (requires pyyaml)
    - No interactive planner (requires questionary)
    - Only CSV source type (no DuckDB/BigQuery)

    These tests verify the graceful degradation when extras aren't available.
    """

    def test_cli_extras_available_when_installed(self):
        """CLI extras should be available when pyyaml and questionary are installed."""
        from parallel_web_tools.cli import commands

        # In test environment, extras are installed
        assert commands._CLI_EXTRAS_AVAILABLE is True

    def test_enrich_plan_registered_when_extras_available(self, runner):
        """enrich plan command should be available when CLI extras are installed."""
        result = runner.invoke(main, ["enrich", "--help"])
        assert result.exit_code == 0
        assert "plan" in result.output

    def test_cli_extras_available_without_duckdb(self):
        """The [cli] extra alone should enable the planner; DuckDB is a separate extra."""
        import parallel_web_tools.cli as cli_pkg

        # A None entry in sys.modules makes `import duckdb` raise ImportError.
        with mock.patch.dict(sys.modules, {"duckdb": None}), mock.patch.dict(cli_pkg.__dict__):
            sys.modules.pop("parallel_web_tools.cli.commands", None)
            sys.modules.pop("parallel_web_tools.cli.planner", None)

            commands = importlib.import_module("parallel_web_tools.cli.commands")

            assert commands._CLI_EXTRAS_AVAILABLE is True
            assert "plan" in commands.enrich.commands
            assert sys.modules["parallel_web_tools.cli.planner"].get_duckdb_columns("data.db", "companies") == []

    def test_enrich_run_yaml_config_works_when_extras_available(self, runner, tmp_path):
        """YAML config should work when CLI extras are installed."""
        import yaml

        config_file = tmp_path / "config.yaml"
        config = {
            "source_type": "csv",
            "source": "input.csv",
            "target": "output.csv",
            "source_columns": [{"name": "company", "description": "Company name"}],
            "enriched_columns": [{"name": "ceo", "description": "CEO name"}],
        }
        with open(config_file, "w") as f:
            yaml.dump(config, f)

        # Should not show "YAML config files require the CLI extras" error
        result = runner.invoke(main, ["enrich", "run", str(config_file)])
        assert "YAML config files require the CLI extras" not in result.output

    def test_enrich_run_yaml_error_when_extras_missing(self, runner, tmp_path):
        """Should show helpful error when trying YAML config without extras."""
        from parallel_web_tools.cli import commands

        config_file = tmp_path / "config.yaml"
        config_file.write_text("source_type: csv")

        # Patch the flag to simulate missing extras
        with mock.patch.object(commands, "_CLI_EXTRAS_AVAILABLE", False):
            result = runner.invoke(main, ["enrich", "run", str(config_file)])
            assert "YAML config files require the CLI extras" in result.output
            assert "pip install parallel-web-tools" in result.output

    def test_source_types_include_duckdb_bigquery_when_not_standalone(self, runner):
        """Non-standalone CLI should support duckdb and bigquery source types."""
        from parallel_web_tools.cli import commands

        # When not in standalone mode, all source types are available
        assert commands._STANDALONE_MODE is False
        assert "csv" in commands.AVAILABLE_SOURCE_TYPES
        assert "json" in commands.AVAILABLE_SOURCE_TYPES
        assert "duckdb" in commands.AVAILABLE_SOURCE_TYPES
        assert "bigquery" in commands.AVAILABLE_SOURCE_TYPES


class TestUpdateCommand:
    """Tests for the update command."""

    def test_update_shows_pip_message_when_not_standalone(self, runner):
        """Update command should show pip instructions when not in standalone mode."""
        result = runner.invoke(main, ["update"])
        assert result.exit_code == 0
        assert "only available for standalone CLI" in result.output
        assert "pip install --upgrade" in result.output

    def test_update_check_shows_pip_message_when_not_standalone(self, runner):
        """Update --check should also show pip instructions when not in standalone mode."""
        result = runner.invoke(main, ["update", "--check"])
        assert result.exit_code == 0
        assert "only available for standalone CLI" in result.output

    def test_update_command_exists_in_help(self, runner):
        """Update command should appear in CLI help."""
        result = runner.invoke(main, ["--help"])
        assert result.exit_code == 0
        assert "update" in result.output


class TestConfigCommand:
    """Tests for the config command."""

    def test_config_shows_standalone_message_when_not_standalone(self, runner):
        """Config command should show standalone-only message when not in standalone mode."""
        result = runner.invoke(main, ["config"])
        assert result.exit_code == 0
        assert "only available for standalone CLI" in result.output

    def test_config_command_exists_in_help(self, runner):
        """Config command should appear in CLI help."""
        result = runner.invoke(main, ["--help"])
        assert result.exit_code == 0
        assert "config" in result.output

    def test_config_show_all_in_standalone(self, runner):
        """Config command should show all settings in standalone mode."""
        from parallel_web_tools.cli import commands

        with mock.patch.object(commands, "_STANDALONE_MODE", True):
            with mock.patch("parallel_web_tools.cli.updater.is_auto_update_check_enabled", return_value=True):
                result = runner.invoke(main, ["config"])
                assert result.exit_code == 0
                assert "auto-update-check" in result.output
                assert "on" in result.output

    def test_config_get_specific_key_in_standalone(self, runner):
        """Config command should show a specific key value in standalone mode."""
        from parallel_web_tools.cli import commands

        with mock.patch.object(commands, "_STANDALONE_MODE", True):
            with mock.patch("parallel_web_tools.cli.updater.is_auto_update_check_enabled", return_value=False):
                result = runner.invoke(main, ["config", "auto-update-check"])
                assert result.exit_code == 0
                assert "off" in result.output

    def test_config_set_key_in_standalone(self, runner):
        """Config command should set a key value in standalone mode."""
        from parallel_web_tools.cli import commands

        with mock.patch.object(commands, "_STANDALONE_MODE", True):
            with mock.patch("parallel_web_tools.cli.updater.set_auto_update_check") as mock_set:
                with mock.patch("parallel_web_tools.cli.updater.is_auto_update_check_enabled", return_value=True):
                    result = runner.invoke(main, ["config", "auto-update-check", "on"])
                    assert result.exit_code == 0
                    assert "Set" in result.output
                    mock_set.assert_called_once_with(True)

    def test_config_invalid_key_in_standalone(self, runner):
        """Config command should reject invalid keys in standalone mode."""
        from parallel_web_tools.cli import commands

        with mock.patch.object(commands, "_STANDALONE_MODE", True):
            result = runner.invoke(main, ["config", "invalid-key"])
            assert result.exit_code != 0
            assert "Unknown config key" in result.output


class TestHandleError:
    """Tests for the _handle_error helper function."""

    def test_handle_error_console_output(self):
        """Should print rich error and exit with given code."""
        with pytest.raises(SystemExit) as exc_info:
            _handle_error(ValueError("something broke"), exit_code=EXIT_BAD_INPUT, prefix="Validation")

        assert exc_info.value.code == EXIT_BAD_INPUT

    def test_handle_error_json_output(self, capsys):
        """Should output JSON error and exit."""
        with pytest.raises(SystemExit) as exc_info:
            _handle_error(RuntimeError("api down"), output_json=True, exit_code=EXIT_API_ERROR)

        assert exc_info.value.code == EXIT_API_ERROR
        output = json.loads(capsys.readouterr().out)
        assert output["error"]["message"] == "api down"
        assert output["error"]["type"] == "RuntimeError"

    def test_handle_error_default_exit_code(self):
        """Should default to EXIT_API_ERROR."""
        with pytest.raises(SystemExit) as exc_info:
            _handle_error(Exception("test"))

        assert exc_info.value.code == EXIT_API_ERROR

    def test_handle_error_legacy_account_api_failure(self, capsys, tmp_path, monkeypatch):
        """ReauthenticationRequired on a legacy-migrated creds file should explain the API split."""
        from parallel_web_tools.core import credentials
        from parallel_web_tools.core.auth import ReauthenticationRequired

        monkeypatch.delenv("PARALLEL_API_KEY", raising=False)
        auth_file = tmp_path / "auth.json"
        monkeypatch.setattr(credentials, "CREDENTIALS_FILE", auth_file)
        monkeypatch.setattr(credentials, "AUTH_FILE", auth_file)
        credentials.save(
            credentials.Credentials(
                selected_org_id=credentials.LEGACY_ORG_ID,
                orgs={credentials.LEGACY_ORG_ID: credentials.OrgCredentials(api_key="old-v0-key")},
            )
        )

        error = ReauthenticationRequired("no refresh token available; run 'parallel-cli login'")

        with pytest.raises(SystemExit) as exc_info:
            _handle_error(error, output_json=True)

        assert exc_info.value.code == EXIT_AUTH_ERROR
        output = json.loads(capsys.readouterr().out)
        assert "Account API credentials" in output["error"]["message"]
        assert "parallel-cli login" in output["error"]["message"]

    def test_handle_error_legacy_message_skipped_when_env_var_set(self, capsys, tmp_path, monkeypatch):
        """Env-var keys override stored creds, so we shouldn't blame legacy creds."""
        from parallel_web_tools.core import credentials
        from parallel_web_tools.core.auth import ReauthenticationRequired

        monkeypatch.setenv("PARALLEL_API_KEY", "env-key")
        auth_file = tmp_path / "auth.json"
        monkeypatch.setattr(credentials, "CREDENTIALS_FILE", auth_file)
        monkeypatch.setattr(credentials, "AUTH_FILE", auth_file)
        credentials.save(
            credentials.Credentials(
                selected_org_id=credentials.LEGACY_ORG_ID,
                orgs={credentials.LEGACY_ORG_ID: credentials.OrgCredentials(api_key="old-v0-key")},
            )
        )

        error = ReauthenticationRequired("authorization grant has expired")

        with pytest.raises(SystemExit):
            _handle_error(error, output_json=True)

        output = json.loads(capsys.readouterr().out)
        assert "Account API credentials" not in output["error"]["message"]
        assert "authorization grant has expired" in output["error"]["message"]


class TestWriteJsonOutput:
    """Tests for write_json_output helper function."""

    def test_write_to_file(self, tmp_path):
        """Should write JSON to file."""
        output_file = tmp_path / "output.json"
        data = {"key": "value", "count": 42}

        write_json_output(data, str(output_file), output_json=False)

        assert output_file.exists()
        loaded = json.loads(output_file.read_text())
        assert loaded == data

    def test_write_to_stdout(self, capsys):
        """Should print JSON to stdout when output_json is True."""
        data = {"results": [1, 2, 3]}

        write_json_output(data, None, output_json=True)

        output = json.loads(capsys.readouterr().out)
        assert output == data

    def test_write_to_both(self, tmp_path, capsys):
        """Should write to file AND stdout when both specified."""
        output_file = tmp_path / "output.json"
        data = {"result": "ok"}

        write_json_output(data, str(output_file), output_json=True)

        # File should be written
        assert output_file.exists()
        file_data = json.loads(output_file.read_text())
        assert file_data == data

        # stdout should contain the JSON data
        captured = capsys.readouterr().out
        assert '"result"' in captured
        assert '"ok"' in captured

    def test_write_neither(self, tmp_path, capsys):
        """Should do nothing when no output_file and output_json is False."""
        data = {"result": "ok"}

        write_json_output(data, None, output_json=False)

        assert capsys.readouterr().out == ""


class TestContentToMarkdown:
    """Tests for _content_to_markdown function."""

    def test_none_returns_empty(self):
        """Should return empty string for None."""
        assert _content_to_markdown(None) == ""

    def test_string_returned_as_is(self):
        """Should return strings unchanged."""
        assert _content_to_markdown("hello world") == "hello world"

    def test_dict_with_text_key(self):
        """Should extract text from {text: '...'} structure."""
        assert _content_to_markdown({"text": "the content"}) == "the content"

    def test_dict_with_multiple_keys(self):
        """Should convert dict keys to markdown headings."""
        result = _content_to_markdown({"summary": "A summary.", "conclusion": "Done."})
        assert "# Summary" in result
        assert "A summary." in result
        assert "# Conclusion" in result
        assert "Done." in result

    def test_dict_with_list_values(self):
        """Should convert list values to bullet points."""
        result = _content_to_markdown({"findings": ["item 1", "item 2"]})
        assert "# Findings" in result
        assert "- item 1" in result
        assert "- item 2" in result

    def test_dict_with_nested_dict(self):
        """Should recursively convert nested dicts."""
        result = _content_to_markdown({"section": {"sub_topic": "content here"}})
        assert "# Section" in result
        assert "## Sub Topic" in result
        assert "content here" in result

    def test_list_of_strings(self):
        """Should convert list of strings to bullet points."""
        result = _content_to_markdown(["a", "b", "c"])
        assert "- a" in result
        assert "- b" in result
        assert "- c" in result

    def test_list_of_dicts(self):
        """Should recursively process list of dicts."""
        result = _content_to_markdown([{"name": "Alice"}, {"name": "Bob"}])
        assert "Name" in result
        assert "Alice" in result
        assert "Bob" in result

    def test_non_string_non_dict_non_list(self):
        """Should convert other types to string."""
        assert _content_to_markdown(42) == "42"
        assert _content_to_markdown(True) == "True"

    def test_heading_level_capped_at_6(self):
        """Should not exceed 6 levels of headings."""
        # Deeply nested
        result = _content_to_markdown({"a": {"b": {"c": {"d": {"e": {"f": {"g": "deep"}}}}}}})
        # The deepest heading should still be ######
        assert "#######" not in result

    def test_key_underscores_converted_to_spaces_and_titled(self):
        """Should convert underscored keys to title case."""
        result = _content_to_markdown({"key_findings_summary": "text"})
        assert "# Key Findings Summary" in result

    def test_dict_with_non_string_value(self):
        """Should convert non-string/non-dict/non-list values to strings."""
        result = _content_to_markdown({"count": 42})
        assert "42" in result

    def test_dict_list_with_nested_dicts(self):
        """Should handle list of dicts inside a dict."""
        content = {
            "sources": [
                {"url": "https://example.com", "title": "Example"},
            ]
        }
        result = _content_to_markdown(content)
        assert "# Sources" in result
        assert "example.com" in result


class TestValidateEnrichArgs:
    """Tests for validate_enrich_args function."""

    def test_valid_args_with_enriched_columns(self):
        """Should not raise with all required args and enriched_columns."""
        validate_enrich_args("csv", "input.csv", "output.csv", "[]", "[]", None)

    def test_valid_args_with_intent(self):
        """Should not raise with all required args and intent."""
        validate_enrich_args("csv", "input.csv", "output.csv", "[]", None, "Find CEO")

    def test_both_enriched_and_intent_raises(self):
        """Should raise when both enriched_columns and intent are provided."""
        import click

        with pytest.raises(click.UsageError, match="not both"):
            validate_enrich_args("csv", "input.csv", "output.csv", "[]", "[]", "intent")

    def test_missing_source_type(self):
        """Should raise when source_type is missing."""
        import click

        with pytest.raises(click.UsageError, match="--source-type"):
            validate_enrich_args(None, "input.csv", "output.csv", "[]", "[]", None)

    def test_no_output_spec_raises(self):
        """Should raise when neither enriched_columns nor intent provided."""
        import click

        with pytest.raises(click.UsageError, match="--enriched-columns OR --intent"):
            validate_enrich_args("csv", "input.csv", "output.csv", "[]", None, None)

    def test_all_none_does_not_raise(self):
        """Should not raise when all args are None (no partial args)."""
        validate_enrich_args(None, None, None, None, None, None)


@pytest.fixture
def decide_response(mock_cli_client):
    def set_answers(answers):
        response = DecisionResponse.model_validate(
            {
                "answers": answers,
                "citations": [{"title": "Example forecast", "url": "https://example.com/", "excerpts": []}],
                "decision_id": "decisions_test",
                "mode": "fast",
                "usage": {"input_tokens": 42, "output_tokens": 0},
            }
        )
        mock_cli_client.decisions.create.return_value = response
        return response

    return set_answers


class TestDecideCommand:
    @pytest.mark.parametrize(
        ("probability", "display"),
        [(0.72, "true (72% chance true)"), (0.5, "true (50% chance true)"), (0.42, "false (42% chance true)")],
    )
    def test_default_noul_from_stdin(self, runner, mock_cli_client, decide_response, probability, display):
        decide_response({"answer": {"type": "noul", "noul": probability}})
        result = runner.invoke(main, ["decide", "-"], input="Will it rain tomorrow?\n")

        assert result.exit_code == 0
        assert result.output.strip() == display
        mock_cli_client.decisions.create.assert_called_once_with(
            questions={"answer": {"type": "noul", "instructions": "Will it rain tomorrow?"}},
            state=None,
            advanced_settings=None,
        )

    def test_mixed_questions_and_settings(self, runner, mock_cli_client, decide_response, tmp_path):
        questions_file = tmp_path / "questions.json"
        extra = {"type": "noul", "instructions": "Is it windy?", "criteria": {"true": "Windy", "false": "Still"}}
        questions_file.write_text(json.dumps({"wind": extra}))
        state_file = tmp_path / "state.json"
        state_file.write_text('{"city":"San Francisco"}')
        out = tmp_path / "output.json"
        response = decide_response(
            {
                "answer": {"type": "noul", "noul": 0.72},
                "wind": {"type": "refusal"},
                "gear": {"type": "choice", "choice": "umbrella", "probabilities": {"umbrella": 0.8, "none": 0.2}},
                "rain": {
                    "type": "score",
                    "score": 0.65,
                    "legend": {"0": "Dry", "1": "Wet"},
                    "probabilities": {"0": 0.35, "1": 0.65},
                    "confidence": 0.9,
                },
            }
        )
        result = runner.invoke(
            main,
            [
                "decide",
                "Will it rain tomorrow?",
                "--questions-file",
                str(questions_file),
                "--choice",
                "gear=What should I bring?",
                "--option",
                "gear.umbrella=An umbrella",
                "--option",
                "gear.none=Nothing",
                "--score",
                "rain=How wet?",
                "--level",
                "rain=Dry",
                "--level",
                "rain=Wet",
                "--state-file",
                str(state_file),
                "--after-date",
                "2026-01-01",
                "--location",
                "us",
                "--no-excerpts",
                "-o",
                str(out),
            ],
            terminal_width=120,
        )

        assert result.exit_code == 0
        for text in ("Question", "Probabilities", "Confidence", "true: 72%", "refused", "umbrella", "0.65", "90%"):
            assert text in result.output
        assert result.output.index("Example forecast — https://example.com/") < result.output.index("decisions_test")
        assert json.loads(out.read_text()) == response.to_dict()
        mock_cli_client.decisions.create.assert_called_once_with(
            questions={
                "answer": {"type": "noul", "instructions": "Will it rain tomorrow?"},
                "wind": extra,
                "gear": {
                    "type": "choice",
                    "instructions": "What should I bring?",
                    "criteria": {"umbrella": "An umbrella", "none": "Nothing"},
                },
                "rain": {"type": "score", "instructions": "How wet?", "criteria": ["Dry", "Wet"]},
            },
            state={"city": "San Francisco"},
            advanced_settings={"after_date": "2026-01-01", "location": "us", "include_excerpts": False},
        )

    @pytest.mark.parametrize(
        ("args", "stdin", "state"), [(["--state", "-"], "[1, null]", [1, None]), (["--state", "false"], "", False)]
    )
    def test_json_flags_and_state(self, runner, mock_cli_client, decide_response, args, stdin, state):
        questions = {"rain": {"type": "noul", "instructions": "Is it raining?"}}
        response = decide_response({"rain": {"type": "noul", "noul": 0.01}, "wind": {"type": "noul", "noul": 0.7}})
        result = runner.invoke(
            main,
            ["decide", "--questions", json.dumps(questions), "--noul", "wind=Is it windy?", "--json", *args],
            input=stdin,
        )

        assert result.exit_code == 0
        assert json.loads(result.output) == response.to_dict()
        mock_cli_client.decisions.create.assert_called_once_with(
            questions={**questions, "wind": {"type": "noul", "instructions": "Is it windy?"}},
            state=state,
            advanced_settings=None,
        )

    @pytest.mark.parametrize(
        ("args", "message"),
        [
            ([], "Provide at least one question"),
            (["--questions", "{}"], "Provide at least one question"),
            (["--questions", "[]"], "require a JSON object"),
            (["--questions", "{"], "Could not read JSON for --questions"),
            (["Will it rain?", "--state-file", "missing.json"], "Could not read JSON for --state"),
            (["--noul", "foo"], "--noul expects NAME=TEXT"),
            (["Will it rain?", "--noul", "answer=Is it windy?"], "Duplicate question name: 'answer'"),
            (
                ["--questions", '{"wind":{"type":"noul","instructions":"Windy?"}}', "--noul", "wind=Same?"],
                "Duplicate question name: 'wind'",
            ),
            (["--choice", "foo=Which?", "--option", "foo=Missing dot"], "--option expects NAME.OPT=DESC"),
            (["--choice", "foo=Which?"], "needs at least two --option values"),
            (["--option", "foo.first=First"], "--option has no matching --choice"),
            (["--score", "foo=How much?", "--level", "foo=Low"], "needs at least two --level values"),
            (["--level", "foo=Low"], "--level has no matching --score"),
            (["-", "--state", "-"], "Read either QUESTION or --state from stdin, not both."),
        ],
    )
    def test_invalid_input(self, runner, mock_cli_client, args, message):
        result = runner.invoke(main, ["decide", *args])

        assert result.exit_code == EXIT_BAD_INPUT
        assert message in result.output
        mock_cli_client.decisions.create.assert_not_called()

    def test_api_error(self, runner, mock_cli_client):
        mock_cli_client.decisions.create.side_effect = RuntimeError("Decisions unavailable")
        result = runner.invoke(main, ["decide", "Will it rain?", "--json"])

        assert result.exit_code == EXIT_API_ERROR
        assert json.loads(result.output) == {"error": {"message": "Decisions unavailable", "type": "RuntimeError"}}


class TestSearchCommandMocked:
    """Tests for the search command with mocked Parallel SDK."""

    def test_search_successful_json_output(self, runner, mock_cli_client):
        """Should output JSON for successful search."""
        mock_search_result = mock.MagicMock()
        mock_search_result.search_id = "search_123"
        mock_search_result.results = [
            mock.MagicMock(
                url="https://example.com",
                title="Example",
                publish_date="2024-01-01",
                excerpts=["An excerpt"],
            )
        ]
        mock_search_result.session_id = None
        mock_search_result.usage = None
        mock_search_result.warnings = []

        mock_cli_client.search.return_value = mock_search_result
        result = runner.invoke(main, ["search", "test query", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.output)
        assert output["search_id"] == "search_123"
        assert output["status"] == "ok"
        assert len(output["results"]) == 1
        assert output["results"][0]["url"] == "https://example.com"

    def test_search_warnings_serialized_in_json_output(self, runner, mock_cli_client):
        """Should serialize SDK Warning objects as dicts in JSON output."""
        mock_search_result = mock.MagicMock()
        mock_search_result.search_id = "search_456"
        mock_search_result.results = [
            mock.MagicMock(
                url="https://example.com",
                title="Example",
                publish_date="2024-01-01",
                excerpts=["An excerpt"],
            )
        ]
        # Simulate SDK returning Warning objects matching the API schema
        warning_obj = mock.MagicMock()
        warning_obj.type = "warning"
        warning_obj.message = "Excerpts truncated to 500 characters"
        warning_obj.detail = {"max_chars_total": 500}
        mock_search_result.session_id = None
        mock_search_result.usage = None
        mock_search_result.warnings = [warning_obj]

        mock_cli_client.search.return_value = mock_search_result
        result = runner.invoke(main, ["search", "test query", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.output)
        assert len(output["warnings"]) == 1
        warning = output["warnings"][0]
        assert warning["type"] == "warning"
        assert warning["message"] == "Excerpts truncated to 500 characters"
        assert warning["detail"] == {"max_chars_total": 500}

    def test_search_api_error_json_mode(self, runner, mock_cli_client):
        """Should output JSON error when API fails in --json mode."""
        mock_cli_client.search.side_effect = RuntimeError("API unavailable")
        result = runner.invoke(main, ["search", "test query", "--json"])

        assert result.exit_code == EXIT_API_ERROR
        output = json.loads(result.output)
        assert output["error"]["message"] == "API unavailable"
        assert output["error"]["type"] == "RuntimeError"

    def test_search_api_error_console_mode(self, runner, mock_cli_client):
        """Should output formatted error when API fails in console mode."""
        mock_cli_client.search.side_effect = RuntimeError("API unavailable")
        result = runner.invoke(main, ["search", "test query"])

        assert result.exit_code == EXIT_API_ERROR
        assert "API unavailable" in result.output


class TestBuildSearchV1Kwargs:
    """Tests for the Beta -> V1 search kwarg translator."""

    def test_minimal_objective_only(self):
        """Should fall back to using objective as the single search query."""
        kwargs = build_search_v1_kwargs(
            objective="latest news on AI",
            query=(),
            mode=None,
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["search_queries"] == ["latest news on AI"]
        assert kwargs["objective"] == "latest news on AI"
        assert "advanced_settings" not in kwargs

    def test_explicit_queries_override_objective_fallback(self):
        """Should use explicit queries instead of falling back to objective."""
        kwargs = build_search_v1_kwargs(
            objective="overarching goal",
            query=("first query", "second query"),
            mode=None,
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["search_queries"] == ["first query", "second query"]
        assert kwargs["objective"] == "overarching goal"

    def test_mode_one_shot_maps_to_basic(self):
        """Should map old `one-shot` mode to V1 `basic`."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode="one-shot",
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["mode"] == "basic"

    def test_mode_agentic_maps_to_advanced(self):
        """Should map old `agentic` mode to V1 `advanced`."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode="agentic",
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["mode"] == "advanced"

    def test_new_mode_values_pass_through(self):
        """Should accept V1-native `turbo`/`fast`/`basic`/`advanced` values directly."""
        for new_mode in ("turbo", "fast", "basic", "advanced"):
            kwargs = build_search_v1_kwargs(
                objective=None,
                query=("q",),
                mode=new_mode,
                max_results=None,
                source_policy=None,
                excerpt_max_chars_per_result=None,
                excerpt_max_chars_total=None,
                fetch_policy=None,
            )
            assert kwargs["mode"] == new_mode

    def test_excerpt_total_promoted_to_top_level(self):
        """Should move excerpt_max_chars_total to top-level max_chars_total."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode=None,
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=50000,
            fetch_policy=None,
        )
        assert kwargs["max_chars_total"] == 50000

    def test_excerpt_per_result_nested_under_advanced_settings(self):
        """Should nest excerpt_max_chars_per_result under advanced_settings.excerpt_settings."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode=None,
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=2000,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["advanced_settings"]["excerpt_settings"] == {"max_chars_per_result": 2000}

    def test_max_results_nested_under_advanced_settings(self):
        """Should nest max_results under advanced_settings."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode=None,
            max_results=25,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["advanced_settings"]["max_results"] == 25

    def test_source_policy_nested_under_advanced_settings(self):
        """Should nest source_policy under advanced_settings."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode=None,
            max_results=None,
            source_policy={"include_domains": ["example.com"]},
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["advanced_settings"]["source_policy"] == {"include_domains": ["example.com"]}

    def test_fetch_policy_nested_under_advanced_settings(self):
        """Should nest fetch_policy under advanced_settings."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode=None,
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy={"max_age_seconds": 3600},
        )
        assert kwargs["advanced_settings"]["fetch_policy"] == {"max_age_seconds": 3600}

    def test_location_nested_under_advanced_settings(self):
        """Should nest location under advanced_settings."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode=None,
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
            location="us",
        )
        assert kwargs["advanced_settings"]["location"] == "us"

    def test_session_id_top_level(self):
        """Should keep session_id at top level."""
        kwargs = build_search_v1_kwargs(
            objective=None,
            query=("q",),
            mode=None,
            max_results=None,
            source_policy=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
            session_id="sess_abc",
        )
        assert kwargs["session_id"] == "sess_abc"

    def test_full_translation(self):
        """Should produce a fully-shaped V1 payload from old-style inputs."""
        kwargs = build_search_v1_kwargs(
            objective="find recent papers",
            query=("transformer architecture",),
            mode="agentic",
            max_results=15,
            source_policy={"include_domains": ["arxiv.org"], "after_date": "2024-01-01"},
            excerpt_max_chars_per_result=5000,
            excerpt_max_chars_total=80000,
            fetch_policy={"max_age_seconds": 7200, "disable_cache_fallback": True},
            location="us",
            session_id="sess_xyz",
        )
        assert kwargs["search_queries"] == ["transformer architecture"]
        assert kwargs["objective"] == "find recent papers"
        assert kwargs["mode"] == "advanced"
        assert kwargs["max_chars_total"] == 80000
        assert kwargs["session_id"] == "sess_xyz"
        adv = kwargs["advanced_settings"]
        assert adv["max_results"] == 15
        assert adv["source_policy"]["include_domains"] == ["arxiv.org"]
        assert adv["source_policy"]["after_date"] == "2024-01-01"
        assert adv["fetch_policy"] == {"max_age_seconds": 7200, "disable_cache_fallback": True}
        assert adv["excerpt_settings"] == {"max_chars_per_result": 5000}
        assert adv["location"] == "us"


class TestBuildExtractV1Kwargs:
    """Tests for the Beta -> V1 extract kwarg translator."""

    def test_minimal_urls_only(self):
        """Should produce minimal kwargs with just urls."""
        kwargs = build_extract_v1_kwargs(
            urls=("https://example.com",),
            objective=None,
            query=(),
            full_content=False,
            full_content_max_chars=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs == {"urls": ["https://example.com"]}

    def test_full_content_flag_nests_under_advanced_settings(self):
        """Should put full_content=True under advanced_settings."""
        kwargs = build_extract_v1_kwargs(
            urls=("https://example.com",),
            objective=None,
            query=(),
            full_content=True,
            full_content_max_chars=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["advanced_settings"]["full_content"] is True

    def test_full_content_max_chars_takes_precedence(self):
        """full_content_max_chars should produce a settings dict, overriding the flag."""
        kwargs = build_extract_v1_kwargs(
            urls=("https://example.com",),
            objective=None,
            query=(),
            full_content=True,
            full_content_max_chars=20000,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["advanced_settings"]["full_content"] == {"max_chars_per_result": 20000}

    def test_excerpt_total_promoted_to_top_level(self):
        """excerpt_max_chars_total should become top-level max_chars_total."""
        kwargs = build_extract_v1_kwargs(
            urls=("https://example.com",),
            objective=None,
            query=(),
            full_content=False,
            full_content_max_chars=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=40000,
            fetch_policy=None,
        )
        assert kwargs["max_chars_total"] == 40000

    def test_excerpt_per_result_nested_under_advanced_settings(self):
        """excerpt_max_chars_per_result nests under advanced_settings.excerpt_settings."""
        kwargs = build_extract_v1_kwargs(
            urls=("https://example.com",),
            objective=None,
            query=(),
            full_content=False,
            full_content_max_chars=None,
            excerpt_max_chars_per_result=3000,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["advanced_settings"]["excerpt_settings"] == {"max_chars_per_result": 3000}

    def test_objective_and_queries_passed_through(self):
        """Objective and search_queries stay top-level."""
        kwargs = build_extract_v1_kwargs(
            urls=("https://example.com",),
            objective="when was UN founded",
            query=("united nations history",),
            full_content=False,
            full_content_max_chars=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
        )
        assert kwargs["objective"] == "when was UN founded"
        assert kwargs["search_queries"] == ["united nations history"]

    def test_session_id_top_level(self):
        """session_id stays top-level."""
        kwargs = build_extract_v1_kwargs(
            urls=("https://example.com",),
            objective=None,
            query=(),
            full_content=False,
            full_content_max_chars=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy=None,
            session_id="sess_abc",
        )
        assert kwargs["session_id"] == "sess_abc"

    def test_fetch_policy_nested_under_advanced_settings(self):
        """fetch_policy nests under advanced_settings."""
        kwargs = build_extract_v1_kwargs(
            urls=("https://example.com",),
            objective=None,
            query=(),
            full_content=False,
            full_content_max_chars=None,
            excerpt_max_chars_per_result=None,
            excerpt_max_chars_total=None,
            fetch_policy={"max_age_seconds": 1200},
        )
        assert kwargs["advanced_settings"]["fetch_policy"] == {"max_age_seconds": 1200}


class TestSearchExtractV1Validation:
    """Tests for V1 input validation (URL count, objective length, domain count)."""

    def test_extract_rejects_more_than_20_urls(self, runner):
        """V1 caps URLs at 20; extra URLs should fail fast with a clear message."""
        urls = [f"https://example.com/{i}" for i in range(21)]
        result = runner.invoke(main, ["extract", *urls, "--json"])
        assert result.exit_code != 0
        assert "20 URLs" in result.output

    def test_extract_accepts_exactly_20_urls(self, runner, mock_cli_client):
        """At-the-limit case should not be blocked by the check."""
        urls = [f"https://example.com/{i}" for i in range(20)]
        mock_result = mock.MagicMock()
        mock_result.extract_id = "ext_20"
        mock_result.session_id = None
        mock_result.results = []
        mock_result.errors = []
        mock_result.usage = None
        mock_result.warnings = None
        mock_cli_client.extract.return_value = mock_result
        result = runner.invoke(main, ["extract", *urls, "--json"])
        assert result.exit_code == 0

    def test_extract_rejects_objective_over_5000_chars(self, runner):
        """V1 caps objective at 5000 characters."""
        long_obj = "a" * 5001
        result = runner.invoke(main, ["extract", "https://example.com", "--objective", long_obj, "--json"])
        assert result.exit_code != 0
        assert "5000 characters" in result.output

    def test_search_rejects_combined_domain_count_over_200(self, runner):
        """V1 caps include + exclude domains combined at 200."""
        domains = ",".join(f"example{i}.com" for i in range(150))
        more_domains = ",".join(f"other{i}.com" for i in range(60))
        result = runner.invoke(
            main,
            [
                "search",
                "test",
                "--include-domains",
                domains,
                "--exclude-domains",
                more_domains,
                "--json",
            ],
        )
        assert result.exit_code != 0
        assert "200" in result.output


class TestV1ResponseFieldsSurfaced:
    """Tests that V1 response fields (session_id, usage) are surfaced in output."""

    def test_search_output_includes_session_id_and_usage(self, runner, mock_cli_client):
        """Search output should include session_id and usage fields when present."""
        mock_result = mock.MagicMock()
        mock_result.search_id = "search_v1"
        mock_result.session_id = "sess_xyz"
        mock_result.results = []
        usage_item = mock.MagicMock()
        usage_item.name = "search_basic"
        usage_item.count = 1
        mock_result.usage = [usage_item]
        mock_result.warnings = []

        mock_cli_client.search.return_value = mock_result
        result = runner.invoke(main, ["search", "test", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.stdout)
        assert output["session_id"] == "sess_xyz"
        assert output["usage"] == [{"name": "search_basic", "count": 1}]

    def test_extract_output_includes_session_id_and_usage(self, runner, mock_cli_client):
        """Extract output should include session_id and usage fields when present."""
        mock_result = mock.MagicMock()
        mock_result.extract_id = "ext_v1"
        mock_result.session_id = "sess_abc"
        page = mock.MagicMock()
        page.url = "https://example.com"
        page.title = "Example"
        page.publish_date = None
        page.excerpts = []
        page.full_content = None
        mock_result.results = [page]
        mock_result.errors = []
        usage_item = mock.MagicMock()
        usage_item.name = "extract"
        usage_item.count = 1
        mock_result.usage = [usage_item]
        mock_result.warnings = None

        mock_cli_client.extract.return_value = mock_result
        result = runner.invoke(main, ["extract", "https://example.com", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.stdout)
        assert output["session_id"] == "sess_abc"
        assert output["usage"] == [{"name": "extract", "count": 1}]


class TestSearchDeprecationWarnings:
    """Tests for deprecation warnings in the search command."""

    def _setup_mock_search(self, mock_client):
        mock_result = mock.MagicMock()
        mock_result.search_id = "search_dep"
        mock_result.session_id = None
        mock_result.results = []
        mock_result.usage = None
        mock_result.warnings = []
        mock_client.search.return_value = mock_result

    @pytest.mark.parametrize(
        "deprecated_mode,expected_new",
        [
            ("one-shot", "basic"),
            ("agentic", "advanced"),
        ],
    )
    def test_deprecated_modes_emit_warning_to_stderr(self, runner, mock_cli_client, deprecated_mode, expected_new):
        """Should warn on deprecated mode values and translate them."""
        self._setup_mock_search(mock_cli_client)
        result = runner.invoke(
            main,
            ["search", "test", "--mode", deprecated_mode, "--json"],
        )

        assert result.exit_code == 0
        assert result.stderr.strip() == (
            f"[deprecated] --mode {deprecated_mode} is a deprecated alias. Use --mode {expected_new} instead."
        )
        # JSON stdout must remain clean
        json.loads(result.stdout)
        # SDK call uses translated mode
        call_kwargs = mock_cli_client.search.call_args.kwargs
        assert call_kwargs["mode"] == expected_new

    @pytest.mark.parametrize("new_mode", ["turbo", "fast", "basic", "advanced"])
    def test_new_modes_do_not_emit_warning(self, runner, mock_cli_client, new_mode):
        """Should not warn when V1-native mode values are used."""
        self._setup_mock_search(mock_cli_client)
        result = runner.invoke(
            main,
            ["search", "test", "--mode", new_mode, "--json"],
        )

        assert result.exit_code == 0
        assert "[deprecated]" not in result.stderr
        assert mock_cli_client.search.call_args.kwargs["mode"] == new_mode


class TestExtractDeprecationWarnings:
    """Tests for deprecation warnings in the extract command."""

    def _setup_mock_extract(self, mock_client, with_excerpts=True):
        mock_result = mock.MagicMock()
        mock_result.extract_id = "ext_dep"
        mock_result.session_id = None
        page = mock.MagicMock()
        page.url = "https://example.com"
        page.title = "Example"
        page.publish_date = None
        page.excerpts = ["a server-side excerpt"] if with_excerpts else None
        page.full_content = None
        mock_result.results = [page]
        mock_result.errors = []
        mock_result.usage = None
        mock_result.warnings = None
        mock_client.extract.return_value = mock_result

    def test_no_excerpts_emits_warning_and_strips_excerpts_from_output(self, runner, mock_cli_client):
        """--no-excerpts should warn (semantics changed) and strip excerpts client-side."""
        self._setup_mock_extract(mock_cli_client)
        result = runner.invoke(
            main,
            ["extract", "https://example.com", "--no-excerpts", "--json"],
        )

        assert result.exit_code == 0
        assert "[deprecated]" in result.stderr
        assert "--no-excerpts" in result.stderr
        output = json.loads(result.stdout)
        # Excerpts should be stripped from the CLI output
        assert "excerpts" not in output["results"][0]

    def test_no_no_excerpts_keeps_excerpts_and_no_warning(self, runner, mock_cli_client):
        """Default extract should not warn and should include excerpts."""
        self._setup_mock_extract(mock_cli_client)
        result = runner.invoke(
            main,
            ["extract", "https://example.com", "--json"],
        )

        assert result.exit_code == 0
        assert "[deprecated]" not in result.stderr
        output = json.loads(result.stdout)
        assert output["results"][0]["excerpts"] == ["a server-side excerpt"]


class TestExtractCommandMocked:
    """Tests for the extract command with mocked Parallel SDK."""

    def test_extract_api_error_json_mode(self, runner, mock_cli_client):
        """Should output JSON error when extract API fails in --json mode."""
        mock_cli_client.extract.side_effect = ConnectionError("Network error")
        result = runner.invoke(main, ["extract", "https://example.com", "--json"])

        assert result.exit_code == EXIT_API_ERROR
        output = json.loads(result.output)
        assert output["error"]["type"] == "ConnectionError"
        assert "Network error" in output["error"]["message"]

    def test_extract_successful_json_output(self, runner, mock_cli_client):
        """Should output structured JSON for successful extraction."""
        mock_extract_result = mock.MagicMock()
        mock_extract_result.extract_id = "ext_123"
        mock_page = mock.MagicMock()
        mock_page.url = "https://example.com"
        mock_page.title = "Example Page"
        mock_page.publish_date = "2025-01-15"
        mock_page.excerpts = ["Some excerpt"]
        mock_page.full_content = None
        mock_extract_result.results = [mock_page]
        mock_extract_result.errors = []
        mock_extract_result.session_id = None
        mock_extract_result.usage = None
        mock_extract_result.warnings = None

        mock_cli_client.extract.return_value = mock_extract_result
        result = runner.invoke(main, ["extract", "https://example.com", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.output)
        assert output["extract_id"] == "ext_123"
        assert output["status"] == "ok"
        assert len(output["results"]) == 1
        assert output["results"][0]["url"] == "https://example.com"
        assert output["results"][0]["publish_date"] == "2025-01-15"
        assert output["warnings"] == []

    def test_extract_warnings_serialized_in_json_output(self, runner, mock_cli_client):
        """Should serialize SDK Warning objects as dicts in JSON output."""
        mock_extract_result = mock.MagicMock()
        mock_extract_result.extract_id = "ext_456"
        mock_page = mock.MagicMock()
        mock_page.url = "https://example.com"
        mock_page.title = "Example"
        mock_page.publish_date = None
        mock_page.excerpts = ["An excerpt"]
        mock_page.full_content = None
        mock_extract_result.results = [mock_page]
        mock_extract_result.errors = []
        warning_obj = mock.MagicMock()
        warning_obj.type = "input_validation_warning"
        warning_obj.message = "Excerpts truncated"
        warning_obj.detail = {"max_chars_total": 500}
        mock_extract_result.session_id = None
        mock_extract_result.usage = None
        mock_extract_result.warnings = [warning_obj]

        mock_cli_client.extract.return_value = mock_extract_result
        result = runner.invoke(main, ["extract", "https://example.com", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.output)
        assert len(output["warnings"]) == 1
        warning = output["warnings"][0]
        assert warning["type"] == "input_validation_warning"
        assert warning["message"] == "Excerpts truncated"
        assert warning["detail"] == {"max_chars_total": 500}

    def test_extract_errors_serialized_in_json_output(self, runner, mock_cli_client):
        """Should serialize extract errors with correct API field names."""
        mock_extract_result = mock.MagicMock()
        mock_extract_result.extract_id = "ext_789"
        mock_extract_result.results = []
        mock_error = mock.MagicMock()
        mock_error.url = "https://example.com/broken"
        mock_error.error_type = "fetch_error"
        mock_error.http_status_code = 500
        mock_error.content = "Internal Server Error"
        mock_extract_result.errors = [mock_error]
        mock_extract_result.session_id = None
        mock_extract_result.usage = None
        mock_extract_result.warnings = None

        mock_cli_client.extract.return_value = mock_extract_result
        result = runner.invoke(main, ["extract", "https://example.com/broken", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.output)
        assert len(output["errors"]) == 1
        error = output["errors"][0]
        assert error["url"] == "https://example.com/broken"
        assert error["error_type"] == "fetch_error"
        assert error["http_status_code"] == 500
        assert error["content"] == "Internal Server Error"


class TestEnrichDeploySnowflake:
    """Tests for the enrich deploy command Snowflake path."""

    def test_deploy_snowflake_missing_account(self, runner):
        """Should error without --account for Snowflake."""
        result = runner.invoke(main, ["enrich", "deploy", "--system", "snowflake", "--user", "testuser"])
        assert result.exit_code != 0
        assert "account" in result.output.lower()

    def test_deploy_snowflake_missing_user(self, runner):
        """Should error without --user for Snowflake."""
        result = runner.invoke(
            main,
            ["enrich", "deploy", "--system", "snowflake", "--account", "abc123.us-east-1"],
        )
        assert result.exit_code != 0
        assert "user" in result.output.lower()


class TestOutputResearchResultJsonPath:
    """Tests for _output_research_result JSON output path."""

    def test_json_output_to_stdout(self, runner, tmp_path, monkeypatch):
        """Should output JSON to stdout via research run --json."""
        with mock.patch("parallel_web_tools.cli.commands.run_research") as mock_run:
            mock_run.return_value = {
                "run_id": "trun_json",
                "result_url": "https://platform.parallel.ai/play/deep-research/trun_json",
                "status": "completed",
                "output": {"content": {"text": "findings"}, "basis": []},
            }

            result = runner.invoke(
                main,
                ["research", "run", "Q?", "--poll-interval", "1", "--json"],
            )

        assert result.exit_code == 0
        # Extract JSON from mixed output (console + JSON)
        lines = result.output.strip().split("\n")
        json_start = None
        for i, line in enumerate(lines):
            if line.strip().startswith("{"):
                json_start = i
                break

        assert json_start is not None
        json_text = "\n".join(lines[json_start:])
        output = json.loads(json_text)
        assert output["run_id"] == "trun_json"
        assert output["status"] == "completed"

    def test_json_output_with_file_replaces_content(self, runner, tmp_path):
        """JSON output should reference content_file when output file is set."""
        output_base = tmp_path / "report"

        with mock.patch("parallel_web_tools.cli.commands.run_research") as mock_run:
            mock_run.return_value = {
                "run_id": "trun_both",
                "result_url": "https://platform.parallel.ai/play/deep-research/trun_both",
                "status": "completed",
                "output": {"content": "text content", "basis": []},
            }

            result = runner.invoke(
                main,
                ["research", "run", "Q?", "-o", str(output_base), "--poll-interval", "1", "--json"],
            )

        assert result.exit_code == 0

        # JSON file should have content_file reference instead of content
        json_file = tmp_path / "report.json"
        data = json.loads(json_file.read_text())
        assert "content" not in data["output"]
        assert data["output"]["content_file"] == "report.md"


class TestExitCodes:
    """Tests for distinct CLI exit codes."""

    def test_exit_code_values(self):
        """Exit codes should have distinct expected values."""
        assert EXIT_BAD_INPUT == 2
        assert EXIT_AUTH_ERROR == 3
        assert EXIT_API_ERROR == 4
        assert EXIT_TIMEOUT == 5

    def test_research_timeout_exit_code(self, runner):
        """Research run should exit with EXIT_TIMEOUT on timeout."""
        with mock.patch("parallel_web_tools.cli.commands.run_research") as mock_run:
            mock_run.side_effect = TimeoutError("timed out after 10s")

            result = runner.invoke(
                main,
                ["research", "run", "Q?", "--poll-interval", "1", "--timeout", "10"],
            )

        assert result.exit_code == EXIT_TIMEOUT

    def test_research_timeout_json_output(self, runner):
        """Research timeout should output JSON error in --json mode."""
        with mock.patch("parallel_web_tools.cli.commands.run_research") as mock_run:
            mock_run.side_effect = TimeoutError("timed out")

            result = runner.invoke(
                main,
                ["research", "run", "Q?", "--poll-interval", "1", "--json"],
            )

        assert result.exit_code == EXIT_TIMEOUT
        # Parse JSON from output
        lines = result.output.strip().split("\n")
        json_start = None
        for i, line in enumerate(lines):
            if line.strip().startswith("{"):
                json_start = i
                break
        assert json_start is not None
        json_text = "\n".join(lines[json_start:])
        output = json.loads(json_text)
        assert output["error"]["type"] == "TimeoutError"

    def test_login_failure_exit_code(self, runner):
        """Login failure should exit with EXIT_AUTH_ERROR."""
        with mock.patch("parallel_web_tools.cli.commands.login_flow") as mock_login:
            mock_login.side_effect = Exception("auth failed")
            result = runner.invoke(main, ["login"])

        assert result.exit_code == EXIT_AUTH_ERROR


class TestEnrichNoWait:
    """Tests for enrich run --no-wait."""

    def test_enrich_run_no_wait_prints_taskgroup_id(self, runner):
        """Should print taskgroup_id and hints when --no-wait is used."""
        with mock.patch("parallel_web_tools.cli.commands.run_enrichment_from_dict") as mock_run:
            mock_run.return_value = {
                "taskgroup_id": "tgrp_nowait_123",
                "url": "https://platform.parallel.ai/view/task-run-group/tgrp_nowait_123",
                "num_runs": 5,
            }

            result = runner.invoke(
                main,
                [
                    "enrich",
                    "run",
                    "--no-wait",
                    "--source-type",
                    "csv",
                    "--source",
                    "input.csv",
                    "--target",
                    "output.csv",
                    "--source-columns",
                    '[{"name": "company", "description": "Company name"}]',
                    "--enriched-columns",
                    '[{"name": "ceo", "description": "CEO name"}]',
                ],
            )

        assert result.exit_code == 0
        assert "tgrp_nowait_123" in result.output
        assert "enrich status" in result.output
        assert "enrich poll" in result.output
        mock_run.assert_called_once()
        assert mock_run.call_args.kwargs["no_wait"] is True

    def test_enrich_run_help_shows_no_wait(self, runner):
        """Should show --no-wait in help."""
        result = runner.invoke(main, ["enrich", "run", "--help"])
        assert result.exit_code == 0
        assert "--no-wait" in result.output


class TestEnrichStatusCommand:
    """Tests for the enrich status command."""

    def test_enrich_status_help(self, runner):
        """Should show enrich status help."""
        result = runner.invoke(main, ["enrich", "status", "--help"])
        assert result.exit_code == 0
        assert "TASKGROUP_ID" in result.output
        assert "--json" in result.output

    def test_enrich_status_shows_formatted_output(self, runner):
        """Should show formatted status info."""
        with mock.patch("parallel_web_tools.cli.commands.get_task_group_status") as mock_status:
            mock_status.return_value = {
                "taskgroup_id": "tgrp_status_123",
                "status_counts": {"completed": 3, "failed": 1},
                "is_active": False,
                "num_runs": 4,
                "url": "https://platform.parallel.ai/view/task-run-group/tgrp_status_123",
            }

            result = runner.invoke(main, ["enrich", "status", "tgrp_status_123"])

        assert result.exit_code == 0
        assert "tgrp_status_123" in result.output
        assert "3 completed" in result.output
        assert "1 failed" in result.output
        assert "4 total" in result.output

    def test_enrich_status_json_output(self, runner):
        """Should output JSON when --json flag is set."""
        with mock.patch("parallel_web_tools.cli.commands.get_task_group_status") as mock_status:
            mock_status.return_value = {
                "taskgroup_id": "tgrp_json",
                "status_counts": {"completed": 2},
                "is_active": False,
                "num_runs": 2,
                "url": "https://platform.parallel.ai/view/task-run-group/tgrp_json",
            }

            result = runner.invoke(main, ["enrich", "status", "tgrp_json", "--json"])

        assert result.exit_code == 0
        output = json.loads(result.output)
        assert output["taskgroup_id"] == "tgrp_json"
        assert output["num_runs"] == 2

    def test_enrich_status_running_group(self, runner):
        """Should show running status for active groups."""
        with mock.patch("parallel_web_tools.cli.commands.get_task_group_status") as mock_status:
            mock_status.return_value = {
                "taskgroup_id": "tgrp_running",
                "status_counts": {"completed": 1, "running": 4},
                "is_active": True,
                "num_runs": 5,
                "url": "https://platform.parallel.ai/view/task-run-group/tgrp_running",
            }

            result = runner.invoke(main, ["enrich", "status", "tgrp_running"])

        assert result.exit_code == 0
        assert "running" in result.output


class TestEnrichPollCommand:
    """Tests for the enrich poll command."""

    def test_enrich_poll_help(self, runner):
        """Should show enrich poll help."""
        result = runner.invoke(main, ["enrich", "poll", "--help"])
        assert result.exit_code == 0
        assert "TASKGROUP_ID" in result.output
        assert "--timeout" in result.output
        assert "--poll-interval" in result.output
        assert "--json" in result.output
        assert "--output" in result.output

    def test_enrich_poll_waits_and_outputs_summary(self, runner):
        """Should wait for completion and show summary."""
        with mock.patch("parallel_web_tools.cli.commands.poll_task_group") as mock_poll:
            mock_poll.return_value = [
                {"input": {"company": "A"}, "output": {"ceo": "CEO A"}},
                {"input": {"company": "B"}, "output": {"ceo": "CEO B"}},
            ]

            result = runner.invoke(main, ["enrich", "poll", "tgrp_poll_123"])

        assert result.exit_code == 0
        assert "complete" in result.output.lower()
        assert "2 completed" in result.output

    def test_enrich_poll_json_output(self, runner):
        """Should output full results as JSON with --json flag."""
        with mock.patch("parallel_web_tools.cli.commands.poll_task_group") as mock_poll:
            mock_poll.return_value = [
                {"input": {"company": "A"}, "output": {"ceo": "CEO A"}},
            ]

            result = runner.invoke(main, ["enrich", "poll", "tgrp_json", "--json"])

        assert result.exit_code == 0
        # Extract JSON from mixed output
        lines = result.output.strip().split("\n")
        json_start = None
        for i, line in enumerate(lines):
            if line.strip().startswith("["):
                json_start = i
                break
        assert json_start is not None
        json_text = "\n".join(lines[json_start:])
        output = json.loads(json_text)
        assert len(output) == 1
        assert output[0]["output"]["ceo"] == "CEO A"

    def test_enrich_poll_saves_to_file(self, runner, tmp_path):
        """Should save results to file with --output."""
        output_file = tmp_path / "results.json"

        with mock.patch("parallel_web_tools.cli.commands.poll_task_group") as mock_poll:
            mock_poll.return_value = [
                {"input": {"company": "A"}, "output": {"ceo": "CEO A"}},
            ]

            result = runner.invoke(main, ["enrich", "poll", "tgrp_file", "--output", str(output_file)])

        assert result.exit_code == 0
        assert output_file.exists()
        data = json.loads(output_file.read_text())
        assert len(data) == 1
        assert data[0]["output"]["ceo"] == "CEO A"

    def test_enrich_poll_timeout(self, runner):
        """Should exit with timeout code on TimeoutError."""
        with mock.patch("parallel_web_tools.cli.commands.poll_task_group") as mock_poll:
            mock_poll.side_effect = TimeoutError("timed out after 10s")

            result = runner.invoke(main, ["enrich", "poll", "tgrp_timeout", "--timeout", "10"])

        assert result.exit_code == EXIT_TIMEOUT
        assert "Timeout" in result.output or "timed out" in result.output

    def test_enrich_poll_timeout_json_output(self, runner):
        """Should output JSON error on timeout with --json."""
        with mock.patch("parallel_web_tools.cli.commands.poll_task_group") as mock_poll:
            mock_poll.side_effect = TimeoutError("timed out")

            result = runner.invoke(main, ["enrich", "poll", "tgrp_timeout", "--json"])

        assert result.exit_code == EXIT_TIMEOUT
        lines = result.output.strip().split("\n")
        json_start = None
        for i, line in enumerate(lines):
            if line.strip().startswith("{"):
                json_start = i
                break
        assert json_start is not None
        json_text = "\n".join(lines[json_start:])
        output = json.loads(json_text)
        assert output["error"]["type"] == "TimeoutError"


class TestEnrichRunJsonSourceType:
    """Tests for enrich run with --source-type json."""

    def test_enrich_run_accepts_json_source_type(self, runner):
        """CLI should accept --source-type json."""
        result = runner.invoke(main, ["enrich", "run", "--help"])
        assert result.exit_code == 0
        assert "json" in result.output

    def test_enrich_run_json_source_type_valid(self, runner):
        """Should accept json as a valid source type option."""
        with mock.patch("parallel_web_tools.cli.commands.run_enrichment_from_dict") as mock_run:
            mock_run.return_value = None

            result = runner.invoke(
                main,
                [
                    "enrich",
                    "run",
                    "--source-type",
                    "json",
                    "--source",
                    "input.json",
                    "--target",
                    "output.json",
                    "--source-columns",
                    '[{"name": "company", "description": "Company name"}]',
                    "--enriched-columns",
                    '[{"name": "ceo", "description": "CEO name"}]',
                ],
            )

        assert result.exit_code == 0
        mock_run.assert_called_once()
        config = mock_run.call_args[0][0]
        assert config["source_type"] == "json"

    def test_enrich_plan_accepts_json_source_type(self, runner, tmp_path):
        """enrich plan should accept json as a valid source type."""
        output_file = tmp_path / "config.yaml"

        result = runner.invoke(
            main,
            [
                "enrich",
                "plan",
                "-o",
                str(output_file),
                "--source-type",
                "json",
                "--source",
                "input.json",
                "--target",
                "output.json",
                "--source-columns",
                '[{"name": "company", "description": "Company name"}]',
                "--enriched-columns",
                '[{"name": "ceo", "description": "CEO name"}]',
            ],
        )

        assert result.exit_code == 0
        assert output_file.exists()

        import yaml

        with open(output_file) as f:
            config = yaml.safe_load(f)

        assert config["source_type"] == "json"


class TestCleanJsonOutput:
    """Tests that --json mode produces clean, parseable JSON without Rich console messages."""

    def test_enrich_poll_json_clean_output(self, runner):
        """enrich poll --json should produce clean parseable JSON (no extra lines)."""
        with mock.patch("parallel_web_tools.cli.commands.poll_task_group") as mock_poll:
            mock_poll.return_value = [
                {"input": {"company": "A"}, "output": {"ceo": "CEO A"}},
            ]

            result = runner.invoke(main, ["enrich", "poll", "tgrp_clean", "--json"])

        assert result.exit_code == 0
        # The entire output should be valid JSON - no Rich console messages before it
        output = json.loads(result.output.strip())
        assert isinstance(output, list)
        assert len(output) == 1
        assert output[0]["output"]["ceo"] == "CEO A"

    def test_research_run_json_clean_output(self, runner, tmp_path, monkeypatch):
        """research run --json should produce clean parseable JSON."""
        with mock.patch("parallel_web_tools.cli.commands.run_research") as mock_run:
            mock_run.return_value = {
                "run_id": "trun_clean",
                "result_url": "https://platform.parallel.ai/play/deep-research/trun_clean",
                "status": "completed",
                "output": {"content": {"text": "findings"}, "basis": []},
            }

            result = runner.invoke(
                main,
                ["research", "run", "test query", "--poll-interval", "1", "--json"],
            )

        assert result.exit_code == 0
        # The entire output should be valid JSON
        output = json.loads(result.output.strip())
        assert output["run_id"] == "trun_clean"
        assert output["status"] == "completed"

    def test_research_run_no_wait_json_clean_output(self, runner):
        """research run --no-wait --json should produce clean JSON."""
        with mock.patch("parallel_web_tools.cli.commands.create_research_task") as mock_create:
            mock_create.return_value = {
                "run_id": "trun_nowait",
                "result_url": "https://platform.parallel.ai/play/deep-research/trun_nowait",
            }

            result = runner.invoke(
                main,
                ["research", "run", "test query", "--no-wait", "--json"],
            )

        assert result.exit_code == 0
        output = json.loads(result.output.strip())
        assert output["run_id"] == "trun_nowait"

    def test_research_poll_json_clean_output(self, runner, tmp_path, monkeypatch):
        """research poll --json should produce clean parseable JSON."""
        with mock.patch("parallel_web_tools.cli.commands.poll_research") as mock_poll:
            mock_poll.return_value = {
                "run_id": "trun_poll_clean",
                "result_url": "https://platform.parallel.ai/play/deep-research/trun_poll_clean",
                "status": "completed",
                "output": {"content": "Research results", "basis": []},
            }

            result = runner.invoke(
                main,
                ["research", "poll", "trun_poll_clean", "--poll-interval", "1", "--json"],
            )

        assert result.exit_code == 0
        output = json.loads(result.output.strip())
        assert output["run_id"] == "trun_poll_clean"
        assert output["status"] == "completed"


class TestEnrichRunJsonOutput:
    """Tests for enrich run --json and --output flags."""

    def test_enrich_run_help_shows_json_and_output(self, runner):
        """Should show --json and --output in help."""
        result = runner.invoke(main, ["enrich", "run", "--help"])
        assert result.exit_code == 0
        assert "--json" in result.output
        assert "--output" in result.output

    def test_enrich_run_no_wait_json_output(self, runner):
        """enrich run --no-wait --json should output taskgroup info as JSON."""
        with mock.patch("parallel_web_tools.cli.commands.run_enrichment_from_dict") as mock_run:
            mock_run.return_value = {
                "taskgroup_id": "tgrp_json_nowait",
                "url": "https://platform.parallel.ai/view/task-run-group/tgrp_json_nowait",
                "num_runs": 3,
            }

            result = runner.invoke(
                main,
                [
                    "enrich",
                    "run",
                    "--no-wait",
                    "--json",
                    "--source-type",
                    "csv",
                    "--source",
                    "input.csv",
                    "--target",
                    "output.csv",
                    "--source-columns",
                    '[{"name": "company", "description": "Company name"}]',
                    "--enriched-columns",
                    '[{"name": "ceo", "description": "CEO name"}]',
                ],
            )

        assert result.exit_code == 0
        output = json.loads(result.output.strip())
        assert output["taskgroup_id"] == "tgrp_json_nowait"
        assert output["num_runs"] == 3

    def test_enrich_run_no_wait_output_file(self, runner, tmp_path):
        """enrich run --no-wait --output should save taskgroup info to file."""
        output_file = tmp_path / "taskgroup.json"

        with mock.patch("parallel_web_tools.cli.commands.run_enrichment_from_dict") as mock_run:
            mock_run.return_value = {
                "taskgroup_id": "tgrp_file_nowait",
                "url": "https://platform.parallel.ai/view/task-run-group/tgrp_file_nowait",
                "num_runs": 2,
            }

            result = runner.invoke(
                main,
                [
                    "enrich",
                    "run",
                    "--no-wait",
                    "--output",
                    str(output_file),
                    "--source-type",
                    "csv",
                    "--source",
                    "input.csv",
                    "--target",
                    "output.csv",
                    "--source-columns",
                    '[{"name": "company", "description": "Company name"}]',
                    "--enriched-columns",
                    '[{"name": "ceo", "description": "CEO name"}]',
                ],
            )

        assert result.exit_code == 0
        assert output_file.exists()
        data = json.loads(output_file.read_text())
        assert data["taskgroup_id"] == "tgrp_file_nowait"

    def test_enrich_run_wait_json_reads_target_csv(self, runner, tmp_path):
        """enrich run --json (wait mode) should read target CSV and output as JSON."""
        target_csv = tmp_path / "enriched.csv"
        # Write a mock target CSV that enrichment would produce
        target_csv.write_text("company,ceo\nGoogle,Sundar Pichai\nApple,Tim Cook\n")

        with mock.patch("parallel_web_tools.cli.commands.run_enrichment_from_dict") as mock_run:
            mock_run.return_value = None  # Wait mode returns None

            result = runner.invoke(
                main,
                [
                    "enrich",
                    "run",
                    "--json",
                    "--source-type",
                    "csv",
                    "--source",
                    "input.csv",
                    "--target",
                    str(target_csv),
                    "--source-columns",
                    '[{"name": "company", "description": "Company name"}]',
                    "--enriched-columns",
                    '[{"name": "ceo", "description": "CEO name"}]',
                ],
            )

        assert result.exit_code == 0
        output = json.loads(result.output.strip())
        assert isinstance(output, list)
        assert len(output) == 2
        assert output[0]["company"] == "Google"
        assert output[0]["ceo"] == "Sundar Pichai"

    def test_enrich_run_wait_output_file(self, runner, tmp_path):
        """enrich run --output (wait mode) should save results to output file."""
        target_csv = tmp_path / "enriched.csv"
        target_csv.write_text("company,ceo\nGoogle,Sundar Pichai\n")
        output_file = tmp_path / "results.json"

        with mock.patch("parallel_web_tools.cli.commands.run_enrichment_from_dict") as mock_run:
            mock_run.return_value = None

            result = runner.invoke(
                main,
                [
                    "enrich",
                    "run",
                    "--output",
                    str(output_file),
                    "--source-type",
                    "csv",
                    "--source",
                    "input.csv",
                    "--target",
                    str(target_csv),
                    "--source-columns",
                    '[{"name": "company", "description": "Company name"}]',
                    "--enriched-columns",
                    '[{"name": "ceo", "description": "CEO name"}]',
                ],
            )

        assert result.exit_code == 0
        assert output_file.exists()
        data = json.loads(output_file.read_text())
        assert isinstance(data, list)
        assert len(data) == 1
        assert data[0]["company"] == "Google"


class TestSkillsCommands:
    def test_skills_help_mentions_updates_cdn_and_managed_replacement(self, runner):
        result = runner.invoke(main, ["skills", "--help"])

        assert result.exit_code == 0
        help_text = " ".join(result.output.split())
        assert "parallel-cli skills install to install or update managed skills" in help_text
        assert "skills.parallel.ai" in result.output
        assert "PARALLEL_SKILLS_INDEX_URL" in result.output

        result = runner.invoke(main, ["skills", "install", "--help"])

        assert result.exit_code == 0
        help_text = " ".join(result.output.split())
        assert "Install or update Parallel skills" in help_text
        assert "Unmanaged skills are never overwritten or removed" in help_text
        assert "Other managed skills will be removed" in help_text

        result = runner.invoke(main, ["skills", "reinstall", "--help"])

        assert result.exit_code == 0
        assert "Other managed skills will be removed" in " ".join(result.output.split())

    def test_skills_list_json(self, runner):
        with (
            mock.patch("parallel_web_tools.core.skills.get_remote_skills_channel", return_value="main"),
            mock.patch(
                "parallel_web_tools.core.skills.list_remote_skills",
                return_value=["parallel-web-extract", "parallel-web-search"],
            ),
        ):
            result = runner.invoke(main, ["skills", "list", "--json"])

        assert result.exit_code == 0
        payload = json.loads(result.output)
        assert payload == {
            "ref": "main",
            "skills": ["parallel-web-extract", "parallel-web-search"],
            "count": 2,
        }

    def test_skills_install_global_default(self, runner):
        with (
            mock.patch(
                "parallel_web_tools.core.skills.resolve_install_dirs", return_value=["/tmp/.agents/skills"]
            ) as mock_dir,
            mock.patch(
                "parallel_web_tools.core.skills.install_skills",
                return_value={
                    "install_dirs": ["/tmp/.agents/skills"],
                    "ref": "main",
                    "installed_skills": ["parallel-web-search"],
                    "count": 1,
                },
            ) as mock_install,
        ):
            result = runner.invoke(main, ["skills", "install", "--json"])

        assert result.exit_code == 0
        payload = json.loads(result.output)
        assert payload["count"] == 1
        mock_dir.assert_called_once_with(project=False)
        mock_install.assert_called_once()

    def test_skills_install_project_sets_project_flag(self, runner):
        with (
            mock.patch(
                "parallel_web_tools.core.skills.resolve_install_dirs", return_value=["/repo/.agents/skills"]
            ) as mock_dir,
            mock.patch(
                "parallel_web_tools.core.skills.install_skills",
                return_value={
                    "install_dirs": ["/repo/.agents/skills"],
                    "ref": "main",
                    "installed_skills": ["parallel-web-search"],
                    "count": 1,
                },
            ),
        ):
            result = runner.invoke(main, ["skills", "install", "--project", "--json"])

        assert result.exit_code == 0
        mock_dir.assert_called_once_with(project=True)

    def test_skills_install_project_root_not_found(self, runner):
        from parallel_web_tools.core.skills import SkillsInstallLocationError

        with mock.patch(
            "parallel_web_tools.core.skills.resolve_install_dirs",
            side_effect=SkillsInstallLocationError("no project root"),
        ):
            result = runner.invoke(main, ["skills", "install", "--project", "--json"])

        assert result.exit_code == EXIT_BAD_INPUT
        payload = json.loads(result.output)
        assert payload["error"]["message"] == "no project root"

    def test_skills_install_invalid_skill_is_bad_input(self, runner):
        from parallel_web_tools.core.skills import SkillsInputError

        with (
            mock.patch("parallel_web_tools.core.skills.resolve_install_dirs", return_value=["/tmp/.agents/skills"]),
            mock.patch(
                "parallel_web_tools.core.skills.install_skills",
                side_effect=SkillsInputError("unknown skill"),
            ),
        ):
            result = runner.invoke(main, ["skills", "install", "--skill", "does-not-exist", "--json"])

        assert result.exit_code == EXIT_BAD_INPUT
        payload = json.loads(result.output)
        assert payload["error"]["message"] == "unknown skill"

    def test_skills_install_reports_every_location(self, runner):
        with (
            mock.patch(
                "parallel_web_tools.core.skills.resolve_install_dirs",
                return_value=["/tmp/.agents/skills", "/tmp/.claude/skills"],
            ),
            mock.patch(
                "parallel_web_tools.core.skills.install_skills",
                return_value={
                    "install_dirs": ["/tmp/.agents/skills", "/tmp/.claude/skills"],
                    "ref": "main",
                    "installed_skills": ["parallel-web-search"],
                    "count": 1,
                    "file_count": 2,
                },
            ),
        ):
            result = runner.invoke(main, ["skills", "install"])

        assert result.exit_code == 0
        assert "Locations:" in result.output
        assert "/tmp/.claude/skills" in result.output

    def test_skills_uninstall_json(self, runner):
        with (
            mock.patch("parallel_web_tools.core.skills.resolve_install_dirs", return_value=["/tmp/.agents/skills"]),
            mock.patch(
                "parallel_web_tools.core.skills.uninstall_skills",
                return_value={
                    "install_dirs": ["/tmp/.agents/skills"],
                    "removed_skills": ["parallel-web-search"],
                    "count": 1,
                },
            ),
        ):
            result = runner.invoke(main, ["skills", "uninstall", "--json"])

        assert result.exit_code == 0
        payload = json.loads(result.output)
        assert payload["removed_skills"] == ["parallel-web-search"]

    def test_skills_reinstall_json(self, runner):
        with (
            mock.patch("parallel_web_tools.core.skills.resolve_install_dirs", return_value=["/tmp/.agents/skills"]),
            mock.patch(
                "parallel_web_tools.core.skills.reinstall_skills",
                return_value={
                    "install_dirs": ["/tmp/.agents/skills"],
                    "ref": "main",
                    "removed_skills": ["parallel-web-search"],
                    "installed_skills": ["parallel-web-extract"],
                    "removed_count": 1,
                    "installed_count": 1,
                },
            ),
        ):
            result = runner.invoke(main, ["skills", "reinstall", "--json"])

        assert result.exit_code == 0
        payload = json.loads(result.output)
        assert payload["installed_skills"] == ["parallel-web-extract"]


class TestCompletion:
    """Tests for the shell completion commands."""

    def test_completion_show_bash(self, runner):
        """Should output bash completion script."""
        result = runner.invoke(main, ["completion", "show", "--shell", "bash"])
        assert result.exit_code == 0
        assert "_PARALLEL_CLI_COMPLETE=bash_source" in result.output

    def test_completion_show_zsh(self, runner):
        """Should output zsh completion script."""
        result = runner.invoke(main, ["completion", "show", "--shell", "zsh"])
        assert result.exit_code == 0
        assert "_PARALLEL_CLI_COMPLETE=zsh_source" in result.output

    def test_completion_show_fish(self, runner):
        """Should output fish completion script."""
        result = runner.invoke(main, ["completion", "show", "--shell", "fish"])
        assert result.exit_code == 0
        assert "_PARALLEL_CLI_COMPLETE=fish_source" in result.output

    def test_completion_show_auto_detect(self, runner):
        """Should auto-detect shell from SHELL env var."""
        with mock.patch.dict(os.environ, {"SHELL": "/bin/zsh"}):
            result = runner.invoke(main, ["completion", "show"])
        assert result.exit_code == 0
        assert "_PARALLEL_CLI_COMPLETE=zsh_source" in result.output

    def test_completion_show_unknown_shell(self, runner):
        """Should fail gracefully when shell cannot be detected."""
        with mock.patch.dict(os.environ, {"SHELL": "/bin/unknown"}, clear=False):
            result = runner.invoke(main, ["completion", "show"])
        assert result.exit_code != 0

    def test_completion_install_creates_config(self, runner, tmp_path):
        """Should append completion line to shell config."""
        config_file = tmp_path / ".zshrc"
        config_file.write_text("# existing config\n")

        with mock.patch(
            "parallel_web_tools.cli.commands._SHELL_CONFIG_FILES",
            {"bash": str(tmp_path / ".bashrc"), "zsh": str(config_file), "fish": str(tmp_path / "config.fish")},
        ):
            result = runner.invoke(main, ["completion", "install", "--shell", "zsh"])

        assert result.exit_code == 0
        content = config_file.read_text()
        assert "# parallel-cli shell completion" in content
        assert "_PARALLEL_CLI_COMPLETE=zsh_source" in content

    def test_completion_install_idempotent(self, runner, tmp_path):
        """Should not add duplicate completion lines."""
        config_file = tmp_path / ".zshrc"
        config_file.write_text("# parallel-cli shell completion\neval ...\n")

        with mock.patch(
            "parallel_web_tools.cli.commands._SHELL_CONFIG_FILES",
            {"bash": str(tmp_path / ".bashrc"), "zsh": str(config_file), "fish": str(tmp_path / "config.fish")},
        ):
            result = runner.invoke(main, ["completion", "install", "--shell", "zsh"])

        assert result.exit_code == 0
        assert "already installed" in result.output

    def test_completion_install_standalone_rejected(self, runner):
        """Should reject install in standalone binary mode."""
        with mock.patch("parallel_web_tools.cli.commands._STANDALONE_MODE", True):
            result = runner.invoke(main, ["completion", "install", "--shell", "bash"])
        assert result.exit_code != 0


# ---------------------------------------------------------------------------
# login → single command device OAuth flow
# ---------------------------------------------------------------------------


class TestLoginCommand:
    def test_runs_device_oauth_login(self, runner):
        with mock.patch("parallel_web_tools.cli.commands.login_flow") as mock_login:
            result = runner.invoke(main, ["login"])

        assert result.exit_code == 0
        assert mock_login.call_count == 1
        assert callable(mock_login.call_args.kwargs["on_device_code"])

    def test_login_json_emits_device_events(self, runner):
        from parallel_web_tools.core.auth import DeviceCodeInfo

        info = DeviceCodeInfo(
            device_code="dc_xyz",
            user_code="ABCD-1234",
            verification_uri="http://verif.example",
            verification_uri_complete="http://verif.example?user_code=ABCD-1234",
            expires_in=600,
            interval=5,
        )

        def fake_login_flow(*_, **kwargs):
            kwargs["on_device_code"](info)

        with (
            mock.patch("parallel_web_tools.cli.commands.login_flow", side_effect=fake_login_flow),
            mock.patch("parallel_web_tools.core.auth.is_headless", return_value=True),
        ):
            result = runner.invoke(main, ["login", "--json"])

        assert result.exit_code == 0
        lines = [line for line in result.output.strip().splitlines() if line.strip()]
        events = [json.loads(line) for line in lines]
        assert events[0]["event"] == "auth_start"
        assert events[1]["event"] == "device_code"
        assert events[1]["user_code"] == "ABCD-1234"
        assert events[2]["event"] == "auth_waiting"
        assert events[3]["event"] == "auth_success"

    def test_login_json_errors_are_machine_readable(self, runner):
        with mock.patch("parallel_web_tools.cli.commands.login_flow", side_effect=Exception("auth failed")):
            result = runner.invoke(main, ["login", "--json"])

        assert result.exit_code == EXIT_AUTH_ERROR
        lines = [line for line in result.output.strip().splitlines() if line.strip()]
        events = [json.loads(line) for line in lines]
        assert events[0]["event"] == "auth_start"
        assert events[1]["event"] == "auth_error"
        assert "auth failed" in events[1]["error"]["message"]

    def test_reauthentication_from_a_data_command_exits_with_auth_code(self, runner):
        from parallel_web_tools.core.auth import ReauthenticationRequired

        with mock.patch(
            "parallel_web_tools.core.auth.get_client", side_effect=ReauthenticationRequired("run 'parallel-cli login'")
        ):
            result = runner.invoke(main, ["search", "anything", "--json"])
        assert result.exit_code == EXIT_AUTH_ERROR

    def test_subcommands_are_removed(self, runner):
        result = runner.invoke(main, ["login", "google"])
        assert result.exit_code != 0


# ---------------------------------------------------------------------------
# balance get / balance add
# ---------------------------------------------------------------------------


def _balance_model(**overrides):
    """Build a BalanceResponse pydantic instance for CLI-level mocking."""
    from parallel_web_tools.core.service_types import BalanceResponse

    base = BalanceResponse(
        org_id="org_abc",
        credit_balance_cents=1500,
        pending_debit_balance_cents=0,
        will_invoice=False,
    )
    return base.model_copy(update=overrides) if overrides else base


class TestBalanceGroup:
    def test_group_help_lists_subcommands(self, runner):
        result = runner.invoke(main, ["balance", "--help"])
        assert result.exit_code == 0
        assert "get" in result.output
        assert "add" in result.output

    def test_get_help(self, runner):
        result = runner.invoke(main, ["balance", "get", "--help"])
        assert result.exit_code == 0
        assert "credit balance" in result.output.lower()

    def test_add_help(self, runner):
        result = runner.invoke(main, ["balance", "add", "--help"])
        assert result.exit_code == 0
        assert "AMOUNT_CENTS" in result.output
        assert "--idempotency-key" in result.output


class TestBalanceGetCommand:
    def test_json_output(self, runner):
        balance = _balance_model(credit_balance_cents=1234, pending_debit_balance_cents=56)
        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.get_balance", return_value=balance) as mock_get,
        ):
            result = runner.invoke(main, ["balance", "--json", "get"])

        assert result.exit_code == 0
        mock_get.assert_called_once_with("atk")
        output = json.loads(result.output)
        assert output["org_id"] == "org_abc"
        assert output["credit_balance_cents"] == 1234
        assert output["pending_debit_balance_cents"] == 56

    def test_console_output(self, runner):
        balance = _balance_model(credit_balance_cents=250)
        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.get_balance", return_value=balance),
        ):
            result = runner.invoke(main, ["balance", "get"])

        assert result.exit_code == 0
        assert "org_abc" in result.output
        # $2.50 with a cents-in-parens suffix.
        assert "$2.50" in result.output
        assert "250" in result.output

    def test_will_invoice_flag_shown(self, runner):
        balance = _balance_model(credit_balance_cents=0, will_invoice=True)
        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.get_balance", return_value=balance),
        ):
            result = runner.invoke(main, ["balance", "get"])
        assert result.exit_code == 0
        assert "invoice" in result.output.lower()

    def test_reauth_required_exits_auth_error(self, runner):
        from parallel_web_tools.core.auth import ReauthenticationRequired

        with mock.patch(
            "parallel_web_tools.cli.commands.get_control_api_access_token",
            side_effect=ReauthenticationRequired("not logged in"),
        ):
            result = runner.invoke(main, ["balance", "get"])

        assert result.exit_code == EXIT_AUTH_ERROR
        assert "Authentication required" in result.output

    def test_service_api_error_exits_api_error(self, runner):
        from parallel_web_tools.core.service import ServiceApiError

        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.get_balance", side_effect=ServiceApiError("boom")),
        ):
            result = runner.invoke(main, ["balance", "get"])

        assert result.exit_code == EXIT_API_ERROR
        assert "Balance API error" in result.output


class TestUsageGetCommand:
    @pytest.fixture
    def control_tokens(self, monkeypatch, tmp_path):
        monkeypatch.setattr(credentials, "CREDENTIALS_FILE", tmp_path / "auth.json")
        monkeypatch.setattr(credentials, "LEGACY_CREDENTIALS_FILE", tmp_path / "credentials.json")
        tokens = credentials.ControlApiTokens(access_token="atk", access_token_scopes=["usage:read"])
        state = credentials.Credentials(
            selected_org_id="org",
            orgs={"org": credentials.OrgCredentials(control_api=tokens)},
        )
        credentials.save(state)
        return state

    @pytest.fixture
    def usage_response(self):
        item = {"product": "Search", "processor": "fast", "currency": "USD"}
        return {
            "usage": [
                {
                    "start_time": "2026-12-01T00:00:00Z",
                    "end_time": "2026-12-02T00:00:00Z",
                    "line_items": [
                        {**item, "app_name": "one", "api_key_id": "a", "quantity": 2, "total_cost_cents": 0.25},
                        {**item, "app_name": "two", "api_key_id": "b", "quantity": 3, "total_cost_cents": 1},
                        {**item, "processor": "other", "quantity": 4, "total_cost_cents": 200},
                    ],
                },
            ],
        }

    @pytest.mark.parametrize(
        ("flags", "expected_start", "expected_end"),
        [
            ([], date(2026, 11, 26), date(2026, 12, 3)),
            (["--end", "2026-12-01"], date(2026, 11, 24), date(2026, 12, 1)),
            (["--last", "1d"], date(2026, 12, 2), date(2026, 12, 3)),
            (["--last", "7d"], date(2026, 11, 26), date(2026, 12, 3)),
            (["--last", "1w"], date(2026, 11, 26), date(2026, 12, 3)),
            (["--last", "1mo"], date(2026, 11, 3), date(2026, 12, 3)),
        ],
    )
    def test_date_defaults(self, runner, control_tokens, flags, expected_start, expected_end):
        with (
            mock.patch("parallel_web_tools.cli.commands.datetime") as clock,
            mock.patch.object(service, "get_usage", return_value=({"usage": []}, UsageResponse())) as get_usage,
        ):
            clock.now.return_value = datetime(2026, 12, 2, 23, 59, tzinfo=timezone.utc)
            result = runner.invoke(main, ["usage", "get", *flags])

        assert result.exit_code == 0, result.output
        get_usage.assert_called_once_with("atk", expected_start, expected_end, "daily")
        if "--end" not in flags:
            clock.now.assert_called_once_with(timezone.utc)

    def test_last_month_clamps_to_end_of_february(self, runner, control_tokens):
        with (
            mock.patch("parallel_web_tools.cli.commands.datetime") as clock,
            mock.patch.object(service, "get_usage", return_value=({"usage": []}, UsageResponse())) as get_usage,
        ):
            clock.now.return_value = datetime(2024, 3, 30, 12, tzinfo=timezone.utc)
            result = runner.invoke(main, ["usage", "get", "--last", "1mo"])

        assert result.exit_code == 0, result.output
        get_usage.assert_called_once_with("atk", date(2024, 2, 29), date(2024, 3, 31), "daily")

    @pytest.mark.parametrize("duration", ["0d", "-1w", "1.5mo", "1m", "7"])
    def test_rejects_invalid_duration(self, runner, duration):
        result = runner.invoke(main, ["usage", "get", "--last", duration])
        assert result.exit_code == EXIT_BAD_INPUT
        assert "expected a positive duration like 1d, 7d, 1w, or 1mo" in result.output

    @pytest.mark.parametrize("flag", ["--start", "--end"])
    def test_rejects_last_with_explicit_dates(self, runner, flag):
        result = runner.invoke(main, ["usage", "get", "--last", "1w", flag, "2026-12-01"])
        assert result.exit_code == EXIT_BAD_INPUT
        assert "--last cannot be used with --start or --end" in result.output

    def test_table_aggregates_app_and_key_and_keeps_fractional_cents(self, runner, control_tokens, usage_response):
        with mock.patch.object(
            service, "get_usage", return_value=(usage_response, UsageResponse.model_validate(usage_response))
        ):
            result = runner.invoke(main, ["usage", "get"], env={"COLUMNS": "100"})

        assert result.exit_code == 0, result.output
        rows = [line for line in result.output.splitlines() if "Search" in line and "subtotal" not in line]
        assert len(rows) == 2
        assert re.search(r"2026-12-01.*Search.*fast.*\b5\b.*\$0\.0125", rows[0])
        assert re.search(r"other.*\b4\b.*\$2\.00", rows[1])
        assert re.search(r"Total.*\$2\.0125", result.output)

    def test_table_groups_products_before_subtotals_and_grand_total(self, runner, control_tokens, usage_response):
        first_span = usage_response["usage"][0]
        first_span["line_items"].append({"product": "Task", "quantity": 1, "total_cost_cents": 99, "currency": "USD"})
        usage_response["usage"].append(
            {
                "start_time": "2026-12-02T00:00:00Z",
                "end_time": "2026-12-03T00:00:00Z",
                "line_items": [{"product": "Search", "quantity": 1, "total_cost_cents": 2, "currency": "USD"}],
            }
        )
        with mock.patch.object(
            service, "get_usage", return_value=(usage_response, UsageResponse.model_validate(usage_response))
        ):
            result = runner.invoke(main, ["usage", "get"], env={"COLUMNS": "100"})

        assert result.exit_code == 0, result.output
        rows = [line for line in result.output.splitlines() if line.startswith("│")]
        assert re.search(r"2026-12-02.*Search.*\$0\.02", rows[-5])
        assert re.search(r"Search subtotal.*\$2\.0325", rows[-4])
        assert re.search(r"Task.*\$0\.99", rows[-3])
        assert re.search(r"Task subtotal.*\$0\.99", rows[-2])
        assert re.search(r"Total.*\$3\.0225", rows[-1])

    def test_json_preserves_raw_response(self, runner, control_tokens, usage_response):
        usage_response["future_field"] = "unchanged"
        with mock.patch.object(
            service, "get_usage", return_value=(usage_response, UsageResponse.model_validate(usage_response))
        ) as get_usage:
            result = runner.invoke(
                main, ["usage", "get", "--start", "2026-12-01", "--end", "2026-12-02", "--interval", "weekly", "--json"]
            )

        assert result.exit_code == 0, result.output
        assert json.loads(result.output) == usage_response
        get_usage.assert_called_once_with("atk", date(2026, 12, 1), date(2026, 12, 2), "weekly")

    def test_missing_scope_requires_login(self, runner, control_tokens):
        control_tokens.orgs["org"].control_api.access_token_scopes = ["balance:read"]
        credentials.save(control_tokens)
        with mock.patch.object(service, "get_usage") as get_usage:
            result = runner.invoke(main, ["usage", "get", "--json"])

        assert result.exit_code == EXIT_AUTH_ERROR, result.output
        assert (
            json.loads(result.output)["error"]["message"]
            == "Missing 'usage:read' permission; re-run 'parallel-cli login'"
        )
        get_usage.assert_not_called()

    def test_forbidden_requires_org_admin(self, runner, control_tokens):
        with mock.patch.object(service, "get_usage", side_effect=service.ServiceApiError("forbidden", status_code=403)):
            result = runner.invoke(main, ["usage", "get"])

        assert result.exit_code == EXIT_AUTH_ERROR, result.output
        assert "Only organization admins can view billed usage." in result.output

    def test_rejects_non_iso_date(self, runner):
        result = runner.invoke(main, ["usage", "get", "--start", "2026-12-1"])
        assert result.exit_code == EXIT_BAD_INPUT
        assert "YYYY-MM-DD" in result.output


class TestBalanceAddCommand:
    def test_json_output_derives_idempotency_key(self, runner):
        balance = _balance_model(credit_balance_cents=1600)
        captured_key: dict = {}

        def fake_add(token, amount_cents, idempotency_key):
            captured_key["key"] = idempotency_key
            return balance

        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.add_balance", side_effect=fake_add),
            mock.patch("parallel_web_tools.core.auth.ensure_client_id", return_value="cid_xyz"),
            mock.patch("parallel_web_tools.cli.commands.time.time", return_value=1_700_000_123.0),
        ):
            result = runner.invoke(main, ["balance", "--json", "add", "100"])

        assert result.exit_code == 0
        # five_min_bucket = floor(1_700_000_123 / 300) * 300 = 1_700_000_100
        assert captured_key["key"] == "cid_xyz-100-1700000100"
        output = json.loads(result.output)
        assert output["credit_balance_cents"] == 1600

    def test_console_output_shows_charge_and_new_balance(self, runner):
        balance = _balance_model(credit_balance_cents=1600)
        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.add_balance", return_value=balance),
            mock.patch("parallel_web_tools.core.auth.ensure_client_id", return_value="cid_xyz"),
        ):
            result = runner.invoke(main, ["balance", "add", "100"])

        assert result.exit_code == 0
        assert "$1.00" in result.output  # charge amount
        assert "$16.00" in result.output  # new balance

    def test_explicit_idempotency_key_overrides_derivation(self, runner):
        balance = _balance_model()
        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.add_balance", return_value=balance) as mock_add,
            mock.patch("parallel_web_tools.core.auth.ensure_client_id") as mock_ensure,
        ):
            result = runner.invoke(main, ["balance", "add", "100", "--idempotency-key", "fixed-key"])

        assert result.exit_code == 0
        # ensure_client_id must NOT be called when an explicit key was provided.
        mock_ensure.assert_not_called()
        assert mock_add.call_args.args[2] == "fixed-key"

    def test_same_bucket_produces_same_key(self, runner):
        """Two invocations inside the same 5-min bucket must derive the same key."""
        keys: list[str] = []

        def capture_key(token, amount_cents, idempotency_key):
            keys.append(idempotency_key)
            return _balance_model()

        # 1_700_000_100 is 300-aligned (5_666_667 * 300). Both timestamps fall
        # inside the [1_700_000_100, 1_700_000_400) bucket.
        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.add_balance", side_effect=capture_key),
            mock.patch("parallel_web_tools.core.auth.ensure_client_id", return_value="cid_xyz"),
            mock.patch("parallel_web_tools.cli.commands.time.time", side_effect=[1_700_000_100, 1_700_000_399]),
        ):
            assert runner.invoke(main, ["balance", "add", "100"]).exit_code == 0
            assert runner.invoke(main, ["balance", "add", "100"]).exit_code == 0

        assert keys[0] == keys[1] == "cid_xyz-100-1700000100"

    def test_next_bucket_produces_different_key(self, runner):
        keys: list[str] = []

        def capture_key(token, amount_cents, idempotency_key):
            keys.append(idempotency_key)
            return _balance_model()

        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.add_balance", side_effect=capture_key),
            mock.patch("parallel_web_tools.core.auth.ensure_client_id", return_value="cid_xyz"),
            mock.patch("parallel_web_tools.cli.commands.time.time", side_effect=[1_700_000_100, 1_700_000_400]),
        ):
            runner.invoke(main, ["balance", "add", "100"])
            runner.invoke(main, ["balance", "add", "100"])

        assert keys[0] == "cid_xyz-100-1700000100"
        assert keys[1] == "cid_xyz-100-1700000400"

    def test_zero_amount_passes_through_to_service(self, runner):
        balance = _balance_model()
        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.add_balance", return_value=balance) as mock_add,
            mock.patch("parallel_web_tools.core.auth.ensure_client_id", return_value="cid_xyz"),
        ):
            result = runner.invoke(main, ["balance", "add", "0"])

        assert result.exit_code == 0
        assert mock_add.call_args.args[1] == 0

    def test_large_amount_passes_through_to_service(self, runner):
        balance = _balance_model()
        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.add_balance", return_value=balance) as mock_add,
            mock.patch("parallel_web_tools.core.auth.ensure_client_id", return_value="cid_xyz"),
        ):
            result = runner.invoke(main, ["balance", "add", "1001"])

        assert result.exit_code == 0
        assert mock_add.call_args.args[1] == 1001

    def test_reauth_required_exits_auth_error(self, runner):
        from parallel_web_tools.core.auth import ReauthenticationRequired

        with (
            mock.patch(
                "parallel_web_tools.cli.commands.get_control_api_access_token",
                side_effect=ReauthenticationRequired("not logged in"),
            ),
            mock.patch("parallel_web_tools.core.auth.ensure_client_id", return_value="cid_xyz"),
        ):
            result = runner.invoke(main, ["balance", "add", "100"])

        assert result.exit_code == EXIT_AUTH_ERROR
        assert "Authentication required" in result.output

    def test_service_api_error_exits_api_error(self, runner):
        from parallel_web_tools.core.service import ServiceApiError

        with (
            mock.patch("parallel_web_tools.cli.commands.get_control_api_access_token", return_value="atk"),
            mock.patch("parallel_web_tools.core.service.add_balance", side_effect=ServiceApiError("card declined")),
            mock.patch("parallel_web_tools.core.auth.ensure_client_id", return_value="cid_xyz"),
        ):
            result = runner.invoke(main, ["balance", "add", "100"])

        assert result.exit_code == EXIT_API_ERROR
        assert "Balance API error" in result.output
