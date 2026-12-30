"""Tests for the DuckDB integration module."""

import json
from unittest import mock

import duckdb
import pytest

from parallel_web_tools.integrations.duckdb import (
    EnrichmentResult,
    enrich_table,
    findall_table,
    register_parallel_functions,
    unregister_parallel_functions,
)


@pytest.fixture
def conn():
    """Create a fresh DuckDB connection for each test."""
    connection = duckdb.connect()
    yield connection
    connection.close()


class TestEnrichmentResult:
    """Tests for EnrichmentResult dataclass."""

    def test_default_values(self, conn):
        """Should have correct default values."""
        rel = conn.sql("SELECT 1 as col")
        result = EnrichmentResult(
            result=rel,
            success_count=1,
            error_count=0,
        )

        assert result.errors == []
        assert result.elapsed_time == 0.0

    def test_all_fields(self, conn):
        """Should store all fields correctly."""
        rel = conn.sql("SELECT 1 as col, 2 as col2")
        errors = [{"row": 0, "error": "test error"}]

        result = EnrichmentResult(
            result=rel,
            success_count=1,
            error_count=1,
            errors=errors,
            elapsed_time=1.5,
        )

        assert result.success_count == 1
        assert result.error_count == 1
        assert result.errors == errors
        assert result.elapsed_time == 1.5


class TestEnrichTable:
    """Tests for enrich_table function."""

    @pytest.mark.parametrize("named", [False, True])
    def test_native_values_survive_enrichment(self, conn, named):
        conn.execute("""
            CREATE TABLE ledger AS
            SELECT n::DECIMAL(12,2) amount, true AS active,
                   TIMESTAMP_NS '2025-01-01 00:00:00.000000123' AS ts,
                   [n, NULL] AS items, {'value': n} AS details
            FROM (VALUES (2), (10)) t(n)
        """)
        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as batch:
            batch.return_value = [{"label": "a"}, {"label": "b"}]
            out = enrich_table(
                conn,
                "SELECT * FROM ledger ORDER BY amount;",
                {"price": "amount"},
                ["Label"],
                result_table="saved" if named else None,
            )
        assert batch.call_args.kwargs["inputs"] == [{"price": "2.00"}, {"price": "10.00"}]
        assert out.result.types[:-1] == conn.table("ledger").types
        assert str(out.result.types[-1]) == "VARCHAR"
        assert out.result.aggregate("max(amount), sum(amount), min(epoch_ns(ts))").fetchone() == (
            10,
            12,
            conn.sql("SELECT min(epoch_ns(ts)) FROM ledger").fetchone()[0],
        )
        assert out.result.project("items, details, label").fetchall() == [
            ([2, None], {"value": 2}, "a"),
            ([10, None], {"value": 10}, "b"),
        ]
        if named:
            assert conn.table("saved").fetchall() == out.result.fetchall()
            assert conn.sql("SELECT count(*) FROM duckdb_tables() WHERE temporary").fetchone() == (0,)

    def test_basis_shapes_are_independent(self, conn):
        bases = [[{"field": "a", "url": "x"}], [{"field": "b", "title": "y"}]]
        expected = [conn.execute("SELECT ?::VARCHAR", [basis]).fetchone()[0] for basis in bases]
        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as batch:
            batch.return_value = [{"basis": basis} for basis in bases]
            out = enrich_table(conn, "SELECT i FROM range(2) t(i)", {"i": "i"}, ["Label"], include_basis=True)
        assert out.result.project("_basis").fetchall() == [(value,) for value in expected]

    def test_snapshot_alignment(self, conn):
        conn.execute("CREATE SEQUENCE calls")
        conn.execute("CREATE TABLE src AS SELECT i AS id, i%2 AS bucket FROM range(5000) t(i)")

        def respond(inputs, **kwargs):
            conn.execute("DELETE FROM src")
            assert len(inputs) == 5000
            return [{"error": "missing"} if i == 2048 else {"label": str(i)} for i in range(len(inputs))]

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch", side_effect=respond):
            out = enrich_table(
                conn,
                "SELECT id, bucket, nextval('calls') AS tick FROM src ORDER BY id DESC",
                {"key": "bucket"},
                ["Label"],
            )
        assert out.errors == [{"row": 2048, "error": "missing"}]
        assert conn.sql("SELECT currval('calls')").fetchone() == (5000,)
        assert out.result.project("id, label").fetchall() == [
            (4999 - i, None if i == 2048 else str(i)) for i in range(5000)
        ]

    @pytest.mark.parametrize("failure", ["api", "callback", "count", "target"])
    def test_cleanup_on_failure(self, conn, failure):
        conn.execute("CREATE TABLE src AS SELECT 1 AS id")
        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as batch:
            if failure == "api":
                batch.side_effect = RuntimeError("api")
            batch.return_value = [] if failure == "count" else [{"label": "ok"}]
            callback = mock.Mock(side_effect=RuntimeError("callback")) if failure == "callback" else None
            expected = {"count": ValueError, "target": duckdb.CatalogException}.get(failure, RuntimeError)
            with pytest.raises(expected):
                enrich_table(conn, "src", {"id": "id"}, ["Label"], result_table="src", progress_callback=callback)
        assert conn.sql("SELECT count(*) FROM duckdb_tables() WHERE temporary").fetchone() == (0,)
        assert conn.table("src").fetchall() == [(1,)]

    def test_empty_named_result_preserves_schema(self, conn):
        conn.execute('CREATE TABLE src ("price.usd" DECIMAL(18,4))')
        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as batch:
            out = enrich_table(conn, "src", {"price": "price.usd"}, ["Label"], result_table="saved", include_basis=True)
        batch.assert_not_called()
        assert out.result.fetchall() == []
        assert [str(t) for t in conn.table("saved").types] == ["DECIMAL(18,4)", "VARCHAR", "VARCHAR"]

    def test_empty_table(self, conn):
        """Should handle empty table."""
        conn.execute("CREATE TABLE empty_companies (name VARCHAR)")

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = []

            result = enrich_table(
                conn,
                source_table="empty_companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
            )

        assert result.success_count == 0
        assert result.error_count == 0

    def test_successful_enrichment(self, conn):
        """Should enrich table successfully."""
        conn.execute("""
            CREATE TABLE companies AS SELECT * FROM (VALUES
                ('Google', 'google.com'),
                ('Microsoft', 'microsoft.com')
            ) AS t(name, website)
        """)

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [
                {"ceo_name": "Sundar Pichai", "founding_year": "1998"},
                {"ceo_name": "Satya Nadella", "founding_year": "1975"},
            ]

            result = enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name", "website": "website"},
                output_columns=["CEO name", "Founding year"],
                api_key="test-key",
            )

        assert result.success_count == 2
        assert result.error_count == 0

        df = result.result.fetchdf()
        assert "ceo_name" in df.columns
        assert "founding_year" in df.columns
        assert df["ceo_name"].tolist() == ["Sundar Pichai", "Satya Nadella"]

    def test_preserves_original_columns(self, conn):
        """Should preserve original table columns."""
        conn.execute("""
            CREATE TABLE companies AS SELECT 'Google' as name, 'Tech' as industry
        """)

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [{"ceo_name": "Sundar Pichai"}]

            result = enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
            )

        df = result.result.fetchdf()
        assert "name" in df.columns
        assert df["name"].iloc[0] == "Google"

    def test_error_handling(self, conn):
        """Should handle errors in individual rows."""
        conn.execute("""
            CREATE TABLE companies AS SELECT * FROM (VALUES
                ('Google'),
                ('InvalidCompany')
            ) AS t(name)
        """)

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [
                {"ceo_name": "Sundar Pichai"},
                {"error": "Company not found"},
            ]

            result = enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
            )

        assert result.success_count == 1
        assert result.error_count == 1
        assert len(result.errors) == 1
        assert result.errors[0]["row"] == 1

        df = result.result.fetchdf()
        assert df["ceo_name"].iloc[0] == "Sundar Pichai"
        assert df["ceo_name"].iloc[1] is None

    def test_include_basis(self, conn):
        """Should include basis when include_basis=True."""
        conn.execute("CREATE TABLE companies AS SELECT 'Google' as name")

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [
                {
                    "ceo_name": "Sundar Pichai",
                    "basis": [{"field": "ceo_name", "reasoning": "test"}],
                }
            ]

            result = enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
                include_basis=True,
            )

        df = result.result.fetchdf()
        assert "_basis" in df.columns

    def test_no_basis_when_disabled(self, conn):
        """Should not include basis when include_basis=False."""
        conn.execute("CREATE TABLE companies AS SELECT 'Google' as name")

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [{"ceo_name": "Sundar Pichai"}]

            result = enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
                include_basis=False,
            )

        df = result.result.fetchdf()
        assert "_basis" not in df.columns

    def test_passes_api_key(self, conn):
        """Should pass api_key to enrich_batch."""
        conn.execute("CREATE TABLE companies AS SELECT 'Google' as name")

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [{"ceo_name": "Test"}]

            enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
                api_key="my-secret-key",
            )

        assert mock_batch.call_args.kwargs["api_key"] == "my-secret-key"

    def test_passes_processor(self, conn):
        """Should pass processor to enrich_batch."""
        conn.execute("CREATE TABLE companies AS SELECT 'Google' as name")

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [{"ceo_name": "Test"}]

            enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
                processor="pro-fast",
            )

        assert mock_batch.call_args.kwargs["processor"] == "pro-fast"

    def test_passes_timeout(self, conn):
        """Should pass timeout to enrich_batch."""
        conn.execute("CREATE TABLE companies AS SELECT 'Google' as name")

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [{"ceo_name": "Test"}]

            enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
                timeout=1200,
            )

        assert mock_batch.call_args.kwargs["timeout"] == 1200

    def test_default_parameters(self, conn):
        """Should use default parameters when not specified."""
        conn.execute("CREATE TABLE companies AS SELECT 'Google' as name")

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [{"ceo_name": "Test"}]

            enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
            )

        call_kwargs = mock_batch.call_args.kwargs
        assert call_kwargs["processor"] == "lite-fast"
        assert call_kwargs["timeout"] == 600
        assert call_kwargs["include_basis"] is False

    def test_sql_query_as_source(self, conn):
        """Should handle SQL query as source_table."""
        conn.execute("""
            CREATE TABLE companies AS SELECT * FROM (VALUES
                ('Google', true),
                ('Inactive', false)
            ) AS t(name, active)
        """)

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [{"ceo_name": "Sundar Pichai"}]

            result = enrich_table(
                conn,
                source_table="SELECT name FROM companies WHERE active = true",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
            )

        # Should only process one row (Google)
        assert result.success_count == 1

    def test_handles_null_values(self, conn):
        """Should handle NULL values in input columns."""
        conn.execute("""
            CREATE TABLE companies AS SELECT * FROM (VALUES
                ('Google'),
                (NULL)
            ) AS t(name)
        """)

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [
                {"ceo_name": "Sundar Pichai"},
                {"ceo_name": "Unknown"},
            ]

            enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
            )

        # Check that NULL values were filtered from inputs
        inputs = mock_batch.call_args.kwargs["inputs"]
        assert inputs[0] == {"company_name": "Google"}
        assert inputs[1] == {}  # NULL value should result in empty dict

    def test_progress_callback(self, conn):
        """Should call progress callback."""
        conn.execute("""
            CREATE TABLE companies AS SELECT * FROM (VALUES
                ('Google'),
                ('Microsoft')
            ) AS t(name)
        """)

        progress_calls = []

        def on_progress(completed, total):
            progress_calls.append((completed, total))

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [
                {"ceo_name": "Sundar Pichai"},
                {"ceo_name": "Satya Nadella"},
            ]

            enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
                progress_callback=on_progress,
            )

        assert len(progress_calls) == 2
        assert progress_calls[0] == (1, 2)
        assert progress_calls[1] == (2, 2)

    def test_creates_result_table(self, conn):
        """Should create permanent result table when specified."""
        conn.execute("CREATE TABLE companies AS SELECT 'Google' as name")

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [{"ceo_name": "Sundar Pichai"}]

            enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
                result_table="enriched_companies",
            )

        # Should be able to query the result table
        df = conn.execute("SELECT * FROM enriched_companies").fetchdf()
        assert df["ceo_name"].iloc[0] == "Sundar Pichai"


class TestEnrichAllAsync:
    """Tests for the _enrich_all_async function."""

    def test_concurrent_processing(self):
        """Should process all items concurrently using asyncio.gather."""
        import asyncio
        from types import SimpleNamespace

        from parallel_web_tools.integrations.duckdb.udf import _enrich_all_async

        async def mock_create(input, task_spec, processor):
            return SimpleNamespace(run_id=f"run_{input['company']}")

        async def mock_result(run_id, api_timeout):
            company = run_id.replace("run_", "")
            return SimpleNamespace(output=SimpleNamespace(content={"ceo_name": f"CEO of {company}"}))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            items = [
                {"company": "Google"},
                {"company": "Microsoft"},
                {"company": "Apple"},
            ]

            results = asyncio.run(
                _enrich_all_async(
                    items=items,
                    output_columns=["CEO name"],
                    api_key="test-key",
                    processor="lite-fast",
                    timeout=300,
                )
            )

        assert len(results) == 3
        assert json.loads(results[0])["ceo_name"] == "CEO of Google"
        assert json.loads(results[1])["ceo_name"] == "CEO of Microsoft"
        assert json.loads(results[2])["ceo_name"] == "CEO of Apple"

    def test_error_handling_per_item(self):
        """Should handle errors for individual items without failing others."""
        import asyncio
        from types import SimpleNamespace

        from parallel_web_tools.integrations.duckdb.udf import _enrich_all_async

        async def mock_create(input, task_spec, processor):
            if input.get("company") == "BadCompany":
                raise ValueError("Invalid company")
            return SimpleNamespace(run_id=f"run_{input['company']}")

        async def mock_result(run_id, api_timeout):
            company = run_id.replace("run_", "")
            return SimpleNamespace(output=SimpleNamespace(content={"ceo_name": f"CEO of {company}"}))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            items = [
                {"company": "Google"},
                {"company": "BadCompany"},
                {"company": "Apple"},
            ]

            results = asyncio.run(
                _enrich_all_async(
                    items=items,
                    output_columns=["CEO name"],
                    api_key="test-key",
                    processor="lite-fast",
                    timeout=300,
                )
            )

        assert len(results) == 3
        assert json.loads(results[0])["ceo_name"] == "CEO of Google"
        assert "error" in json.loads(results[1])
        assert "Invalid company" in json.loads(results[1])["error"]
        assert json.loads(results[2])["ceo_name"] == "CEO of Apple"

    def test_handles_non_dict_content(self):
        """Should wrap non-dict content in a result key."""
        import asyncio
        from types import SimpleNamespace

        from parallel_web_tools.integrations.duckdb.udf import _enrich_all_async

        async def mock_create(input, task_spec, processor):
            return SimpleNamespace(run_id="run_1")

        async def mock_result(run_id, api_timeout):
            return SimpleNamespace(output=SimpleNamespace(content="plain text response"))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            results = asyncio.run(
                _enrich_all_async(
                    items=[{"company": "Google"}],
                    output_columns=["CEO name"],
                    api_key="test-key",
                    processor="lite-fast",
                    timeout=300,
                )
            )

        result = json.loads(results[0])
        assert result["result"] == "plain text response"


class TestEnrichBatchSync:
    """Tests for the _enrich_batch_sync function."""

    def test_parses_json_inputs(self):
        """Should parse JSON input strings correctly."""
        from types import SimpleNamespace

        from parallel_web_tools.integrations.duckdb.udf import _enrich_batch_sync

        captured_items = []

        async def mock_create(input, task_spec, processor):
            captured_items.append(input)
            return SimpleNamespace(run_id="run_1")

        async def mock_result(run_id, api_timeout):
            return SimpleNamespace(output=SimpleNamespace(content={"ceo_name": "Test"}))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            _enrich_batch_sync(
                input_jsons=['{"company": "Google"}', '{"company": "Apple"}'],
                output_columns_json='["CEO name"]',
                api_key="test-key",
            )

        assert len(captured_items) == 2
        assert captured_items[0] == {"company": "Google"}
        assert captured_items[1] == {"company": "Apple"}

    def test_handles_invalid_input_json(self):
        """Should return error for invalid input JSON."""
        from parallel_web_tools.integrations.duckdb.udf import _enrich_batch_sync

        results = _enrich_batch_sync(
            input_jsons=["invalid json", '{"company": "Google"}'],
            output_columns_json='["CEO name"]',
            api_key="test-key",
        )

        assert len(results) == 2
        error_result = json.loads(results[0])
        assert "error" in error_result
        assert "JSON" in error_result["error"]

    def test_handles_invalid_output_columns_json(self):
        """Should return error for invalid output columns JSON."""
        from parallel_web_tools.integrations.duckdb.udf import _enrich_batch_sync

        results = _enrich_batch_sync(
            input_jsons=['{"company": "Google"}'],
            output_columns_json="invalid json",
            api_key="test-key",
        )

        assert len(results) == 1
        error_result = json.loads(results[0])
        assert "error" in error_result
        assert "JSON" in error_result["error"]

    def test_handles_non_array_output_columns(self):
        """Should return error when output_columns is not an array."""
        from parallel_web_tools.integrations.duckdb.udf import _enrich_batch_sync

        results = _enrich_batch_sync(
            input_jsons=['{"company": "Google"}'],
            output_columns_json='{"not": "an array"}',
            api_key="test-key",
        )

        assert len(results) == 1
        error_result = json.loads(results[0])
        assert "error" in error_result
        assert "array" in error_result["error"]


class TestRegisterParallelFunctions:
    """Tests for register_parallel_functions function."""

    def test_registers_function(self, conn):
        """Should register parallel_enrich function."""
        from types import SimpleNamespace

        async def mock_create(input, task_spec, processor):
            return SimpleNamespace(run_id="run_1")

        async def mock_result(run_id, api_timeout):
            return SimpleNamespace(output=SimpleNamespace(content={"ceo_name": "Test"}))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            register_parallel_functions(conn, api_key="test-key")

            # Function should be callable
            result = conn.execute("""
                SELECT parallel_enrich(
                    '{"company_name": "Google"}',
                    '["CEO name"]'
                )
            """).fetchone()[0]

            data = json.loads(result)
            assert data["ceo_name"] == "Test"

    def test_passes_parameters(self, conn):
        """Should pass parameters to async client."""
        from types import SimpleNamespace

        captured_processor = None
        captured_timeout = None

        async def mock_create(input, task_spec, processor):
            nonlocal captured_processor
            captured_processor = processor
            return SimpleNamespace(run_id="run_1")

        async def mock_result(run_id, api_timeout):
            nonlocal captured_timeout
            captured_timeout = api_timeout
            return SimpleNamespace(output=SimpleNamespace(content={"ceo_name": "Test"}))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            register_parallel_functions(
                conn,
                api_key="my-key",
                processor="pro-fast",
                timeout=500,
            )

            conn.execute("""
                SELECT parallel_enrich('{"company": "Google"}', '["CEO name"]')
            """).fetchone()

        assert captured_processor == "pro-fast"
        assert captured_timeout == 500

    def test_handles_json_error(self, conn):
        """Should return error for invalid JSON input."""
        register_parallel_functions(conn, api_key="test-key")

        result = conn.execute("""
            SELECT parallel_enrich('invalid json', '["CEO name"]')
        """).fetchone()[0]

        data = json.loads(result)
        assert "error" in data
        assert "JSON" in data["error"]

    def test_handles_enrichment_error(self, conn):
        """Should return error when enrichment fails."""

        async def mock_create(input, task_spec, processor):
            raise Exception("API error")

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            register_parallel_functions(conn, api_key="test-key")

            result = conn.execute("""
                SELECT parallel_enrich('{"company": "Google"}', '["CEO name"]')
            """).fetchone()[0]

            data = json.loads(result)
            assert "error" in data
            assert "API error" in data["error"]

    def test_vectorized_processing(self, conn):
        """Should process multiple rows concurrently with vectorized UDF."""
        from types import SimpleNamespace

        call_count = 0

        async def mock_create(input, task_spec, processor):
            nonlocal call_count
            call_count += 1
            return SimpleNamespace(run_id=f"run_{input.get('company', call_count)}")

        async def mock_result(run_id, api_timeout):
            company = run_id.replace("run_", "")
            return SimpleNamespace(output=SimpleNamespace(content={"ceo_name": f"CEO of {company}"}))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            register_parallel_functions(conn, api_key="test-key")

            # Create a table with multiple rows
            conn.execute("""
                CREATE TABLE companies AS SELECT * FROM (VALUES
                    ('Google'),
                    ('Microsoft'),
                    ('Apple')
                ) AS t(company)
            """)

            results = conn.execute("""
                SELECT parallel_enrich(
                    json_object('company', company),
                    '["CEO name"]'
                ) as enriched
                FROM companies
            """).fetchall()

        assert len(results) == 3
        # All 3 rows should have been processed
        assert call_count == 3

    def test_works_in_nested_event_loop(self, conn):
        """Should work when called from within an existing event loop (e.g., Jupyter)."""
        import asyncio
        from types import SimpleNamespace

        async def mock_create(input, task_spec, processor):
            return SimpleNamespace(run_id="run_1")

        async def mock_result(run_id, api_timeout):
            return SimpleNamespace(output=SimpleNamespace(content={"ceo_name": "Test CEO"}))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        async def run_in_event_loop():
            """Simulate being inside an event loop like Jupyter."""
            with mock.patch("parallel.AsyncParallel", return_value=mock_client):
                register_parallel_functions(conn, api_key="test-key")

                result = conn.execute("""
                    SELECT parallel_enrich(
                        '{"company_name": "Google"}',
                        '["CEO name"]'
                    )
                """).fetchone()[0]

                return json.loads(result)

        # Run inside an event loop to simulate Jupyter environment
        result = asyncio.run(run_in_event_loop())
        assert result["ceo_name"] == "Test CEO"


class TestUnregisterParallelFunctions:
    """Tests for unregister_parallel_functions function."""

    def test_unregisters_function(self, conn):
        """Should unregister the function."""
        from types import SimpleNamespace

        async def mock_create(input, task_spec, processor):
            return SimpleNamespace(run_id="run_1")

        async def mock_result(run_id, api_timeout):
            return SimpleNamespace(output=SimpleNamespace(content={"result": "test"}))

        mock_client = mock.AsyncMock()
        mock_client.task_run.create = mock_create
        mock_client.task_run.result = mock_result

        with mock.patch("parallel.AsyncParallel", return_value=mock_client):
            register_parallel_functions(conn, api_key="test-key")
            unregister_parallel_functions(conn)

        # Function should no longer exist
        with pytest.raises(duckdb.CatalogException):
            conn.execute("SELECT parallel_enrich('{}', '[]')").fetchone()

    def test_handles_nonexistent_function(self, conn):
        """Should not raise when function doesn't exist."""
        # Should not raise
        unregister_parallel_functions(conn)


class TestIntegration:
    """Integration tests for the DuckDB module."""

    def test_full_workflow(self, conn):
        """Test a complete enrichment workflow."""
        conn.execute("""
            CREATE TABLE companies AS SELECT * FROM (VALUES
                ('Tesla', 'Automotive'),
                ('SpaceX', 'Aerospace')
            ) AS t(name, industry)
        """)

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [
                {"ceo_name": "Elon Musk", "founding_year": "2003"},
                {"ceo_name": "Elon Musk", "founding_year": "2002"},
            ]

            result = enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name", "sector": "industry"},
                output_columns=["CEO name", "Founding year"],
            )

        assert result.success_count == 2
        assert result.error_count == 0

        df = result.result.fetchdf()

        # Check original columns preserved
        assert df["name"].tolist() == ["Tesla", "SpaceX"]
        assert df["industry"].tolist() == ["Automotive", "Aerospace"]

        # Check new columns added
        assert df["ceo_name"].tolist() == ["Elon Musk", "Elon Musk"]
        assert df["founding_year"].tolist() == ["2003", "2002"]

    def test_mixed_success_and_errors(self, conn):
        """Test handling mix of successful and failed enrichments."""
        conn.execute("""
            CREATE TABLE companies AS SELECT * FROM (VALUES
                ('Google'),
                ('FakeCompany123'),
                ('Microsoft')
            ) AS t(name)
        """)

        with mock.patch("parallel_web_tools.integrations.duckdb.batch.enrich_batch") as mock_batch:
            mock_batch.return_value = [
                {"ceo_name": "Sundar Pichai"},
                {"error": "Company not found"},
                {"ceo_name": "Satya Nadella"},
            ]

            result = enrich_table(
                conn,
                source_table="companies",
                input_columns={"company_name": "name"},
                output_columns=["CEO name"],
            )

        assert result.success_count == 2
        assert result.error_count == 1
        assert len(result.errors) == 1
        assert result.errors[0]["row"] == 1

        df = result.result.fetchdf()
        ceo_names = df["ceo_name"].tolist()
        assert ceo_names[0] == "Sundar Pichai"
        assert ceo_names[1] is None
        assert ceo_names[2] == "Satya Nadella"


class TestFindallTable:
    """Tests for findall_table function."""

    def test_basic_findall(self, conn):
        """Should run FindAll and return matched results as a DuckDB relation."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [
                {"name": "Apple Inc", "url": "https://apple.com", "match_status": "matched"},
                {"name": "Google LLC", "url": "https://google.com", "match_status": "matched"},
                {"name": "Random Co", "url": "https://random.com", "match_status": "generated"},
                {"name": "Microsoft Corp", "url": "https://microsoft.com", "match_status": "matched"},
            ],
        }

        with mock.patch("parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result):
            result = findall_table(conn, "find all tech companies")

        # Only matched candidates should be returned
        assert result.success_count == 3
        assert result.error_count == 0

        df = result.result.fetchdf()
        assert len(df) == 3
        assert "name" in df.columns
        assert "url" in df.columns
        assert df["name"].tolist() == ["Apple Inc", "Google LLC", "Microsoft Corp"]

    def test_filters_out_non_matched(self, conn):
        """Should only include candidates with match_status='matched'."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [
                {"name": "Matched", "match_status": "matched"},
                {"name": "Generated", "match_status": "generated"},
                {"name": "Unmatched", "match_status": "unmatched"},
            ],
        }

        with mock.patch("parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result):
            result = findall_table(conn, "test")

        df = result.result.fetchdf()
        assert len(df) == 1
        assert df["name"].iloc[0] == "Matched"

    def test_unpacks_output_enrichments(self, conn):
        """Should unpack output field into separate columns."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [
                {
                    "name": "France",
                    "url": "https://en.wikipedia.org/wiki/France",
                    "match_status": "matched",
                    "output": {
                        "world_cup_check": {
                            "type": "match_condition",
                            "value": "Won in 2018",
                            "is_matched": True,
                        },
                        "capital_city": {
                            "type": "enrichment",
                            "value": "Paris",
                        },
                        "world_cup_wins": {
                            "type": "enrichment",
                            "value": 2,
                        },
                    },
                },
            ],
        }

        with mock.patch("parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result):
            result = findall_table(conn, "test")

        df = result.result.fetchdf()
        assert "capital_city" in df.columns
        assert "world_cup_wins" in df.columns
        assert "world_cup_check" in df.columns
        assert df["capital_city"].iloc[0] == "Paris"
        assert df["world_cup_wins"].iloc[0] == "2"  # Converted to string
        assert "output" not in df.columns  # Raw output should be removed

    def test_strips_internal_fields(self, conn):
        """Should not include candidate_id, match_status, or basis columns."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [
                {
                    "candidate_id": "cand_123",
                    "name": "Test",
                    "match_status": "matched",
                    "basis": [{"field": "check", "reasoning": "..."}],
                },
            ],
        }

        with mock.patch("parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result):
            result = findall_table(conn, "test")

        df = result.result.fetchdf()
        assert "candidate_id" not in df.columns
        assert "match_status" not in df.columns
        assert "basis" not in df.columns
        assert "name" in df.columns

    def test_empty_candidates(self, conn):
        """Should handle empty results."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [],
        }

        with mock.patch("parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result):
            result = findall_table(conn, "find nonexistent things")

        assert result.success_count == 0

    def test_creates_result_table(self, conn):
        """Should persist results when result_table is specified."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [
                {"name": "Tesla", "url": "https://tesla.com", "match_status": "matched"},
            ],
        }

        with mock.patch("parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result):
            findall_table(conn, "find EV companies", result_table="ev_companies")

        df = conn.execute("SELECT * FROM ev_companies").fetchdf()
        assert df["name"].iloc[0] == "Tesla"

    def test_passes_parameters(self, conn):
        """Should forward parameters to run_findall."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [{"name": "Test", "match_status": "matched"}],
        }

        with mock.patch(
            "parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result
        ) as mock_run:
            findall_table(
                conn,
                "test objective",
                generator="core",
                match_limit=50,
                enrich=False,
                api_key="my-key",
                timeout=1200,
                poll_interval=30,
            )

        call_kwargs = mock_run.call_args.kwargs
        assert call_kwargs["generator"] == "core"
        assert call_kwargs["match_limit"] == 50
        assert call_kwargs["enrich"] is False
        assert call_kwargs["api_key"] == "my-key"
        assert call_kwargs["timeout"] == 1200
        assert call_kwargs["poll_interval"] == 30
        assert call_kwargs["source"] == "duckdb"

    def test_nested_values_serialized(self, conn):
        """Should serialize nested dicts/lists to JSON strings."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [
                {
                    "name": "Acme",
                    "match_status": "matched",
                    "tags": ["tech", "ai"],
                    "details": {"founded": 2020},
                },
            ],
        }

        with mock.patch("parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result):
            result = findall_table(conn, "test")

        df = result.result.fetchdf()
        assert df["tags"].iloc[0] == '["tech", "ai"]'
        assert df["details"].iloc[0] == '{"founded": 2020}'

    def test_heterogeneous_candidates(self, conn):
        """Should handle matched candidates with different keys."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [
                {"name": "Alpha", "url": "https://alpha.com", "match_status": "matched"},
                {"name": "Beta", "industry": "Tech", "match_status": "matched"},
            ],
        }

        with mock.patch("parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result):
            result = findall_table(conn, "test")

        df = result.result.fetchdf()
        assert len(df) == 2
        # Alpha has url but no industry
        assert df["url"].iloc[0] == "https://alpha.com"
        assert df["industry"].iloc[0] is None
        # Beta has industry but no url
        assert df["url"].iloc[1] is None
        assert df["industry"].iloc[1] == "Tech"

    def test_default_generator_is_core(self, conn):
        """Should default to core generator for enrichment support."""
        mock_result = {
            "findall_id": "findall_123",
            "status": "completed",
            "candidates": [{"name": "Test", "match_status": "matched"}],
        }

        with mock.patch(
            "parallel_web_tools.integrations.duckdb.findall.run_findall", return_value=mock_result
        ) as mock_run:
            findall_table(conn, "test")

        assert mock_run.call_args.kwargs["generator"] == "core"
