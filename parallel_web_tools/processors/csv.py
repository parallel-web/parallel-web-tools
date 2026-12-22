"""CSV processor for data enrichment."""

import csv
import logging
from typing import Any

from parallel_web_tools.core import InputSchema, parse_input_and_output_models, run_tasks
from parallel_web_tools.core.batch import create_task_group

logger = logging.getLogger(__name__)


def process_csv(
    schema: InputSchema, no_wait: bool = False, previous_interaction_id: str | None = None
) -> dict[str, Any] | None:
    """Process CSV file and enrich data."""
    logger.info("Processing CSV file: %s", schema.source)

    InputModel, OutputModel = parse_input_and_output_models(schema)

    # Read all rows from CSV
    data = []
    with open(schema.source) as f:
        csv_reader = csv.DictReader(f)
        for row in csv_reader:
            data.append(dict(row))

    if no_wait:
        return create_task_group(
            data, InputModel, OutputModel, schema.processor, previous_interaction_id=previous_interaction_id
        )

    # Process all rows in batch
    output_rows = run_tasks(
        data, InputModel, OutputModel, schema.processor, previous_interaction_id=previous_interaction_id
    )

    # Write results to target CSV
    with open(schema.target, "w", newline="") as f:
        if output_rows:
            fieldnames = list(output_rows[0].keys())
        else:
            # No run returned a row (every run failed): write the header only
            fieldnames = [*InputModel.model_fields, *OutputModel.model_fields, "batch_id", "insertion_timestamp"]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(output_rows)

    return None
