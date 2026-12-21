import json
import sys
from collections.abc import Generator
from contextlib import contextmanager, redirect_stdout
from enum import StrEnum
from typing import Any

from rich.console import Console
from rich.json import JSON


class OutputFormat(StrEnum):
    """The format a command writes its result in.

    'human' is the Rich terminal output. The JSON formats write a single JSON document to stdout, and
    all other output, such as progress bars and warnings, to stderr. This keeps stdout machine-parseable.
    """

    human = "human"
    json = "json"
    json_compact = "json-compact"
    json_pretty = "json-pretty"

    @property
    def is_json(self) -> bool:
        return self is not OutputFormat.human

    def dumps(self, data: Any) -> str:
        if self is OutputFormat.json_compact:
            return json.dumps(data, separators=(",", ":"))
        return json.dumps(data, indent=2)

    def write(self, data: Any) -> None:
        """Writes the data as JSON to stdout. Plain stdout is used for 'json' and 'json-compact' to avoid Rich
        markup processing and line wrapping. 'json-pretty' uses Rich syntax highlighting, with soft wrap such that
        the output stays valid JSON."""
        if self is OutputFormat.json_pretty:
            Console().print(JSON(self.dumps(data)), soft_wrap=True)
        else:
            sys.stdout.write(f"{self.dumps(data)}\n")

    def create_console(self) -> Console:
        return Console(markup=True, stderr=self.is_json)

    @contextmanager
    def human_output_to_stderr(self) -> Generator[None]:
        """In the JSON formats, redirects everything written to stdout to stderr, such that stdout
        only contains the JSON document."""
        if self.is_json:
            with redirect_stdout(sys.stderr):
                yield
        else:
            yield
