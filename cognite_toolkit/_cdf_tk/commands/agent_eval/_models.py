"""Data shared by the suite loader, the scorers and the runner: tools, recorded turns and score results."""

import json
from dataclasses import dataclass, field
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, JsonValue
from pydantic.alias_generators import to_camel


class EvalModel(BaseModel):
    """Base class for the models of the eval suite files."""

    # Unknown keys are dropped, as valibot's `object` does in the CLI.
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="ignore")


class EvalTool(EvalModel):
    """A tool the judge expects the agent to call (runtime name), used by the tool scorers."""

    name: str = Field(min_length=1)
    description: str = Field(min_length=1)


ToolList = Annotated[list[EvalTool], Field(min_length=1)]


# Tool inputs and results are cut at this length in the command output and the Markdown report.
TOOL_TEXT_LIMIT = 500


def _compact_json(value: JsonValue) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def truncate(text: str, max_chars: float) -> str:
    """Cut the text at `max_chars`, and say how many characters were left out."""
    if len(text) <= max_chars:
        return text
    cut = int(max_chars)
    return f"{text[:cut]}… ({len(text) - cut} more chars)"


@dataclass
class ToolCall:
    """A tool call the agent made while answering a turn."""

    name: str
    input: dict[str, JsonValue] = field(default_factory=dict)
    result: dict[str, JsonValue] = field(default_factory=dict)
    # Recorded from a tool confirmation the agent asked for, because the call was not in the reasoning data.
    synthesized: bool = False

    def format_invocation(self, max_chars: float = float("inf")) -> str:
        """The call as `name(key=<compact JSON>, ...)`, with the arguments cut at `max_chars`."""
        arguments = ", ".join(f"{key}={_compact_json(value)}" for key, value in self.input.items())
        return f"{self.name}({truncate(arguments, max_chars)})"

    def format_result(self, max_chars: float = TOOL_TEXT_LIMIT) -> str | None:
        """The result on one line, cut at `max_chars`. None for a call recorded from a confirmation, which has none."""
        if self.synthesized:
            return None
        return truncate(" ".join(_compact_json(self.result).split()), max_chars)

    def dump(self) -> dict[str, JsonValue]:
        """The call as it is in report.json. A call recorded from a confirmation has no result."""
        output: dict[str, JsonValue] = {"name": self.name, "input": self.input}
        if not self.synthesized:
            output["result"] = self.result
        return output


@dataclass
class TurnRun:
    """One turn as it was run: the user's input and the agent's answer."""

    input: str
    output: str
    tool_calls: list[ToolCall] = field(default_factory=list)
    # The chat requests the turn took: the user message plus the answers to the agent's actions.
    api_round_trips: int = 1


@dataclass
class CaseRun:
    case_id: str
    turns: list[TurnRun]


@dataclass(frozen=True)
class Classification:
    """The judge's verdict: one of the template's labels, its score, and why."""

    label: str
    score: int | float
    explanation: str


@dataclass
class ScoreResult:
    case_id: str
    turn_index: int
    scorer_type: str
    score: int | float
    passed: bool
    label: str | None = None
    explanation: str | None = None
