"""Traces of an eval run: what `--verbose` prints to stderr, with the same events as `cognite agents eval`."""

import json
import time
from typing import Any, Protocol

from rich.console import Console

JSON_MAX_CHARS = 6000


class EvalLogger(Protocol):
    def log(self, message: str) -> None: ...

    def log_json(self, label: str, value: Any) -> None: ...


class ConsoleEvalLogger:
    """Prints the traces (`--verbose`)."""

    def __init__(self, console: Console) -> None:
        self._console = console

    def log(self, message: str) -> None:
        self._console.print(message, markup=False, highlight=False, soft_wrap=True)

    def log_json(self, label: str, value: Any) -> None:
        self.log(f"{label}:\n{format_json(value)}")


class NoOpEvalLogger:
    def log(self, message: str) -> None:
        pass

    def log_json(self, label: str, value: Any) -> None:
        pass


def create_logger(console: Console | None) -> EvalLogger:
    """The logger for the run: to the console with `--verbose`, or else nowhere."""
    return ConsoleEvalLogger(console) if console is not None else NoOpEvalLogger()


def format_json(value: Any, max_chars: int = JSON_MAX_CHARS) -> str:
    try:
        text = json.dumps(value, indent=2, ensure_ascii=False)
    except (TypeError, ValueError):
        text = str(value)
    if len(text) <= max_chars:
        return text
    return f"{text[:max_chars]}\n… ({len(text) - max_chars} more chars)"


def now_ms() -> float:
    return time.perf_counter() * 1000


def elapsed_ms(start: float) -> int:
    return max(0, round(now_ms() - start))


def format_duration_ms(milliseconds: float) -> str:
    if milliseconds < 1000:
        return f"{round(milliseconds)}ms"
    return f"{milliseconds / 1000:.1f}s"


def format_duration_log(label: str, milliseconds: float) -> str:
    return f"{label} finished in {format_duration_ms(milliseconds)}"
