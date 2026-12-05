"""Traces of an eval run: what `--verbose` prints to stderr and what `--report-dir` keeps for report.json.

Both get the same events, as in `cognite agents eval`. The console truncates long JSON and the capture keeps it whole.
"""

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


class TraceCapture:
    """Keeps the traces in memory for the eval report (`--report-dir`)."""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def log(self, message: str) -> None:
        self.events.append({"type": "log", "message": message})

    def log_json(self, label: str, value: Any) -> None:
        self.events.append({"type": "json", "label": label, "value": _to_json_value(value)})


class TeeEvalLogger:
    def __init__(self, *loggers: EvalLogger) -> None:
        self._loggers = loggers

    def log(self, message: str) -> None:
        for logger in self._loggers:
            logger.log(message)

    def log_json(self, label: str, value: Any) -> None:
        for logger in self._loggers:
            logger.log_json(label, value)


class NoOpEvalLogger:
    def log(self, message: str) -> None:
        pass

    def log_json(self, label: str, value: Any) -> None:
        pass


def create_logger(verbose: Console | None, capture: TraceCapture | None) -> EvalLogger:
    """The logger for the run: to the console if `verbose` is given, to the capture if given, both, or neither."""
    loggers: list[EvalLogger] = [*([ConsoleEvalLogger(verbose)] if verbose else []), *([capture] if capture else [])]
    if len(loggers) > 1:
        return TeeEvalLogger(*loggers)
    return loggers[0] if loggers else NoOpEvalLogger()


def format_json(value: Any, max_chars: int = JSON_MAX_CHARS) -> str:
    try:
        text = json.dumps(value, indent=2, ensure_ascii=False)
    except (TypeError, ValueError):
        text = str(value)
    if len(text) <= max_chars:
        return text
    return f"{text[:max_chars]}\n… ({len(text) - max_chars} more chars)"


def _to_json_value(value: Any) -> Any:
    try:
        return json.loads(json.dumps(value, ensure_ascii=False))
    except (TypeError, ValueError):
        return str(value)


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
