"""
DuckDB Batch Processing

Provides efficient batch enrichment for DuckDB tables using the Parallel Task Group API.

Example:
    import duckdb
    from parallel_web_tools.integrations.duckdb import enrich_table

    conn = duckdb.connect()
    conn.execute("CREATE TABLE companies (name VARCHAR, website VARCHAR)")
    conn.execute("INSERT INTO companies VALUES ('Google', 'google.com')")

    result = enrich_table(
        conn,
        source_table="companies",
        input_columns={"company_name": "name", "website": "website"},
        output_columns=["CEO name", "Founding year"],
    )

    result.result.fetchdf()
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import uuid4

import duckdb

from parallel_web_tools.core import EnrichmentResult, build_output_schema, enrich_batch
from parallel_web_tools.core.sql_utils import quote_identifier

if TYPE_CHECKING:
    DuckDBEnrichmentResult = EnrichmentResult[duckdb.DuckDBPyRelation]


def enrich_table(
    conn: duckdb.DuckDBPyConnection,
    source_table: str,
    input_columns: dict[str, str],
    output_columns: list[str],
    result_table: str | None = None,
    api_key: str | None = None,
    processor: str = "lite-fast",
    timeout: int = 600,
    include_basis: bool = False,
    progress_callback: Callable[[int, int], None] | None = None,
) -> EnrichmentResult:
    """
    Enrich a DuckDB table using the Parallel API.

    This function reads data from a source table, enriches it using the
    Parallel API, and returns a DuckDB relation with the results.
    Source columns retain their DuckDB types. Generated columns are VARCHAR.

    Args:
        conn: DuckDB connection.
        source_table: Name of the source table or SQL query to read from.
        input_columns: Mapping from Parallel input descriptions to table column names.
            Example: {"company_name": "name", "website": "url"}
            - Keys are the descriptions/names passed to Parallel API
            - Values are the column names in the source table
        output_columns: List of descriptions for columns to generate.
            Example: ["CEO name", "Founding year", "Headquarters"]
        result_table: Optional name for a result table to create.
            If provided, creates a permanent table; otherwise returns a relation.
        api_key: Parallel API key. Uses PARALLEL_API_KEY env var if not provided.
        processor: Parallel processor to use. Default is "lite-fast".
            Options: lite, lite-fast, base, base-fast, core, core-fast, pro, pro-fast
        timeout: Timeout in seconds for the enrichment. Default is 600 (10 min).
        include_basis: Whether to include basis/citations in results. Default is False.
        progress_callback: Optional callback function(completed, total) for progress updates.

    Returns:
        EnrichmentResult containing:
        - result: DuckDB relation with enriched data
        - success_count: Number of successful enrichments
        - error_count: Number of failed enrichments
        - errors: List of error details
        - elapsed_time: Processing time in seconds

    Example:
        >>> import duckdb
        >>> from parallel_web_tools.integrations.duckdb import enrich_table
        >>>
        >>> conn = duckdb.connect()
        >>> conn.execute("CREATE TABLE companies AS SELECT 'Google' as name")
        >>>
        >>> result = enrich_table(
        ...     conn,
        ...     source_table="companies",
        ...     input_columns={"company_name": "name"},
        ...     output_columns=["CEO name", "Founding year"],
        ... )
        >>>
        >>> print(result.result.fetchdf())
    """
    start_time = time.time()

    if source_table.strip().upper().startswith("SELECT"):
        query = source_table.rstrip().removesuffix(";")
    else:
        select_cols = ", ".join(_column(col) for col in input_columns.values())
        query = f"SELECT {select_cols} FROM {quote_identifier(source_table)}"

    # Evaluate volatile queries only once. Store an explicit position so results
    # stay aligned even when inputs repeat or the source changes during the call.
    token = uuid4().hex
    snapshot = f"_parallel_source_{token}"
    position = f"_parallel_position_{token}"
    conn.execute(f"CREATE TEMP TABLE {snapshot} AS SELECT row_number() OVER () AS {position}, * FROM (\n{query}\n)")
    try:
        # Fetch only task inputs, even when a SELECT includes extra columns.
        projection = ", ".join(_column(col) for col in input_columns.values()) or position
        rows = conn.execute(f"SELECT {projection} FROM {snapshot} ORDER BY {position}").fetchall()
        inputs = [
            {key: str(value) for key, value in zip(input_columns, row, strict=False) if value is not None}
            for row in rows
        ]
        del rows
        results = (
            enrich_batch(
                inputs=inputs,
                output_columns=output_columns,
                api_key=api_key,
                processor=processor,
                timeout=timeout,
                include_basis=include_basis,
                source="duckdb",
            )
            if inputs
            else []
        )

        names = list(build_output_schema(output_columns)["properties"])
        if include_basis:
            names.append("_basis")
        values: list[list[object]] = [[] for _ in names]
        errors = []
        for i, (_, result) in enumerate(zip(inputs, results, strict=True)):
            if "error" in result:
                errors.append({"row": i, "error": result["error"]})
                result = {}
            for name, column in zip(names, values, strict=True):
                column.append(result.get("basis" if include_basis and name == "_basis" else name))
            if progress_callback:
                progress_callback(i + 1, len(inputs))

        if include_basis:
            # A single list of differently shaped citation structs would cause
            # DuckDB to union their fields. Cast each row before combining them.
            basis = values[-1]
            for start in range(0, len(basis), 512):
                chunk = basis[start : start + 512]
                casts = ", ".join(["?::VARCHAR"] * len(chunk))
                basis[start : start + len(chunk)] = conn.execute(f"SELECT {casts}", chunk).fetchall()[0]

        # Bind one vector per generated column. Source values never round-trip
        # through Python (which truncates sub-microsecond timestamps).
        projections = [f"* EXCLUDE ({position})"]
        projections.extend(f"(?::VARCHAR[])[{position}] AS {_column(name)}" for name in names)
        target = quote_identifier(result_table) if result_table else f"_parallel_enriched_{token}"
        kind = "TABLE" if result_table else "TEMP TABLE"
        conn.execute(
            f"CREATE {kind} {target} AS SELECT {', '.join(projections)} FROM {snapshot} ORDER BY {position}",
            values,
        )
    finally:
        conn.execute(f"DROP TABLE {snapshot}")

    return EnrichmentResult(
        result=conn.sql(f"SELECT * FROM {target}"),
        success_count=len(inputs) - len(errors),
        error_count=len(errors),
        errors=errors,
        elapsed_time=time.time() - start_time,
    )


def _column(name: str) -> str:
    """Quote a single column name, including literal dots."""
    return '"' + name.replace('"', '""') + '"'
