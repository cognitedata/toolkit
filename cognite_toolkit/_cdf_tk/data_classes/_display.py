from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass

from rich.console import Console
from rich.progress import Progress

from ._output_format import OutputFormat


@dataclass(frozen=True)
class CommandDisplay:
    """Class for controlling command display options"""

    header: bool = True
    progress: Progress | None = None
    results: bool = True
    output_format: OutputFormat = OutputFormat.human

    @contextmanager
    def progress_bar(self, console: Console) -> Generator[Progress]:
        """Yields the shared progress if one was given, otherwise a local one that is started and stopped here.

        With JSON output, the progress bar is transient, i.e., it is removed when it stops.
        """
        if self.progress is not None:
            yield self.progress
        else:
            with Progress(console=console, transient=self.output_format.is_json) as progress:
                yield progress
