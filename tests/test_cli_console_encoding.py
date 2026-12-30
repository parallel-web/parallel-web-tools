"""Regression tests for issue #154: the CLI crashed on consoles that aren't UTF-8.

A default Windows console uses a legacy code page such as cp1252, which cannot
encode the block-character logo or characters like "→" in the help text.
"""

import io
import sys

import pytest
from rich.console import Console

from parallel_web_tools.cli import commands


def _cp1252_console() -> tuple[Console, io.BytesIO]:
    raw = io.BytesIO()
    stream = io.TextIOWrapper(raw, encoding="cp1252", errors="strict", write_through=True)
    return Console(file=stream, force_terminal=True, color_system=None, width=120), raw


def test_banner_skips_the_logo_on_a_cp1252_console(monkeypatch: pytest.MonkeyPatch) -> None:
    console, raw = _cp1252_console()
    monkeypatch.setattr(commands, "console", console)

    commands._print_banner()  # must not raise UnicodeEncodeError

    text = raw.getvalue().decode("cp1252")
    assert "█" not in text
    assert "parallel-cli" in text  # the plain-text title still prints


def test_banner_keeps_the_logo_on_a_utf8_console(monkeypatch: pytest.MonkeyPatch) -> None:
    raw = io.BytesIO()
    stream = io.TextIOWrapper(raw, encoding="utf-8", write_through=True)
    monkeypatch.setattr(commands, "console", Console(file=stream, force_terminal=True, color_system=None, width=120))

    commands._print_banner()

    assert "█" in raw.getvalue().decode("utf-8")


@pytest.mark.parametrize(
    "args",
    [["--help"], ["search", "--help"], ["extract", "--help"], ["research", "--help"], ["enrich", "--help"]],
)
def test_help_does_not_crash_on_a_cp1252_stream(monkeypatch: pytest.MonkeyPatch, args: list[str]) -> None:
    """Run the real entry point with a strict cp1252 stdout, as on a legacy Windows console."""
    raw = io.BytesIO()
    stream = io.TextIOWrapper(raw, encoding="cp1252", errors="strict", write_through=True)
    monkeypatch.setattr(sys, "stdout", stream)
    monkeypatch.setattr(sys, "stderr", stream)

    with pytest.raises(SystemExit) as exit_info:
        commands.main.main(args=args, prog_name="parallel-cli")

    assert exit_info.value.code == 0
    assert b"Usage:" in raw.getvalue()


def test_utf8_streams_are_left_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = io.TextIOWrapper(io.BytesIO(), encoding="utf-8", errors="strict")
    monkeypatch.setattr(sys, "stdout", stream)
    monkeypatch.setattr(sys, "stderr", stream)

    commands._make_output_streams_safe()

    assert stream.errors == "strict"


def test_non_utf8_streams_replace_instead_of_raising(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = io.TextIOWrapper(io.BytesIO(), encoding="cp1252", errors="strict")
    monkeypatch.setattr(sys, "stdout", stream)
    monkeypatch.setattr(sys, "stderr", stream)

    commands._make_output_streams_safe()

    assert stream.errors == "replace"
    stream.write("Search → results — ⚠\n")  # would raise UnicodeEncodeError before the fix
    stream.flush()
