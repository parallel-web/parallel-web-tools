"""Opt-in recovery of completed enrichment results. Checkpoints contain raw data."""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from parallel import Parallel


def resume_results(client: Parallel, group_id: str, checkpoint: Path, *, expected: int, output: Path) -> None:
    """Read a finished group in stream order. Never submit or retry task runs.

    The caller supplies the original input count and a private checkpoint path.
    Both inputs and outputs are stored unencrypted until the caller removes it.
    """
    from parallel.types.task_run_event import TaskRunEvent

    if expected <= 0:
        raise ValueError("Expected a positive input count")

    def verify_group():
        group = client.task_group.retrieve(group_id)
        status = group.status
        if (
            group.task_group_id != group_id
            or status.is_active is not False
            or status.num_task_runs != expected
            or (status.task_run_status_counts or {}).get("completed") != expected
        ):
            raise ValueError("Expected a complete group with one successful run per input")
        return status.modified_at

    if output.resolve() in {Path(str(checkpoint.resolve()) + suffix) for suffix in ("", "-journal", "-wal", "-shm")}:
        raise ValueError("Use separate checkpoint and output files")
    if os.path.lexists(output):
        raise FileExistsError(f"Choose an unused output path: {output}")
    revision = verify_group()
    try:
        os.close(os.open(checkpoint, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
        new = True
    except FileExistsError:
        new = False
        if checkpoint.is_symlink() or not checkpoint.is_file() or checkpoint.stat().st_nlink != 1:
            raise ValueError("Expected a private checkpoint file") from None
        if os.name == "posix" and checkpoint.stat().st_mode & 0o077:
            raise ValueError("Checkpoint must be accessible only by its owner") from None

    with closing(sqlite3.connect(checkpoint)) as db:
        identity = (group_id, expected, revision)
        if new:
            with db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("CREATE TABLE resume_v1 (group_id TEXT, expected INTEGER, revision TEXT)")
                db.execute(
                    "CREATE TABLE results (position INTEGER PRIMARY KEY, run_id TEXT UNIQUE, cursor TEXT UNIQUE, data TEXT NOT NULL)"
                )
                db.execute("INSERT INTO resume_v1 VALUES (?, ?, ?)", identity)
        elif db.execute("SELECT * FROM resume_v1").fetchall() != [identity]:
            raise ValueError("Checkpoint belongs to a different group or revision")

        count, last, highest = db.execute(
            "SELECT count(*), (SELECT cursor FROM results ORDER BY position DESC LIMIT 1), coalesce(max(position),0) FROM results"
        ).fetchone()
        if highest != count:
            raise ValueError("Incomplete checkpoint sequence")
        if count < expected:
            with client.task_group.get_runs(
                group_id, include_input=True, include_output=True, last_event_id=last
            ) as events:
                for event in events:
                    if not isinstance(event, TaskRunEvent) or event.type != "task_run.state":
                        raise ValueError("Unexpected stream error")
                    run = event.run
                    if (
                        not isinstance(event.event_id, str)
                        or not event.event_id.strip()
                        or not isinstance(run.run_id, str)
                        or not run.run_id.strip()
                        or run.status != "completed"
                        or run.error
                        or run.task_group_id not in (None, group_id)
                        or event.input is None
                        or event.input.input is None
                        or event.output is None
                        or event.output.content is None
                        or count >= expected
                    ):
                        raise ValueError("Invalid or unexpected task result")
                    data = json.dumps(
                        {"run_id": run.run_id, "input": event.input.input, "output": event.output.content},
                        allow_nan=False,
                    )
                    # A committed cursor must never point past an uncommitted result.
                    try:
                        db.execute(
                            "INSERT INTO results VALUES (?, ?, ?, ?)", (count + 1, run.run_id, event.event_id, data)
                        )
                    except sqlite3.IntegrityError as exc:
                        raise ValueError("Duplicate run ID or event cursor") from exc
                    count += 1
                    # Hold the final row until EOF so an excess event cannot be
                    # mistaken for a complete download on the next invocation.
                    if count < expected:
                        db.commit()
        if count != expected:
            raise ValueError(f"Received {count} of {expected} results. Resume with the same checkpoint.")
        if verify_group() != revision:
            raise ValueError("Group changed during collection")
        db.commit()
        _export(db, output)


def _export(db: sqlite3.Connection, output: Path) -> None:
    """Publish a complete array without replacing a file created during the download."""
    temp = NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent, delete=False)
    try:
        with temp as stream:
            stream.write("[")
            for i, (data,) in enumerate(db.execute("SELECT data FROM results ORDER BY position")):
                if i:
                    stream.write(",")
                stream.write(data)
            stream.write("]\n")
        os.link(temp.name, output)
    finally:
        Path(temp.name).unlink(missing_ok=True)
