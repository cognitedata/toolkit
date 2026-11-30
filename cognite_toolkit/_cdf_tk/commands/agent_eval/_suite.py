"""Eval suite files (`eval/eval.yaml`) and how they are loaded into eval cases.

The schema matches `cognite agents eval` in @cognite/cli, so that the same suite can be run with either
tool. Supported so far: one suite file with single-turn cases and correctness scorers.
"""

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pydantic.alias_generators import to_camel
from yaml import YAMLError

from cognite_toolkit._cdf_tk.utils.file import read_yaml_content

from ._errors import AgentEvalError

EVAL_DIR = "eval"
EVAL_CASES_FILE = "eval.yaml"
# Suite keys that @cognite/cli supports and this command does not yet. They are rejected instead of
# ignored, so that a suite is never run without the session context or cases it declares.
_NOT_YET_SUPPORTED_KEYS = (
    "include",
    "tags",
    "expectPass",
    "tools",
    "dataModels",
    "instanceSpaces",
    "appContext",
    "additionalInstructions",
    "additionalSkills",
    "additionalSubagents",
    "includeExtension",
)


class _EvalModel(BaseModel):
    # Unknown keys are dropped, as valibot's `object` does in the CLI.
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="ignore")


class CorrectnessScorer(_EvalModel):
    type: Literal["correctness"]
    criteria: str = Field(min_length=1)


Scorer = CorrectnessScorer


class EvalTurn(_EvalModel):
    input: str = Field(min_length=1)
    scorers: list[Scorer] = Field(min_length=1)


class EvalCaseYAML(_EvalModel):
    id: str = Field(min_length=1)
    turns: list[EvalTurn] = Field(min_length=1, max_length=1)


class EvalSuiteYAML(_EvalModel):
    """The root eval suite file, `eval/eval.yaml`."""

    cases: list[EvalCaseYAML] | None = None


@dataclass
class EvalCase:
    id: str
    turns: list[EvalTurn]
    source: str


def format_validation_error(error: ValidationError) -> str:
    issues: list[str] = []
    for issue in error.errors():
        location = ".".join(str(part) for part in issue["loc"])
        issues.append(f"{location}: {issue['msg']}" if location else str(issue["msg"]))
    return "; ".join(issues)


def load_eval_cases(directory: Path) -> list[EvalCase]:
    """Load the eval cases in `eval/eval.yaml` of a directory."""
    path = directory / EVAL_DIR / EVAL_CASES_FILE
    if not path.is_file():
        raise AgentEvalError(f"No eval suite found at {path}", hint=f"Add {EVAL_DIR}/{EVAL_CASES_FILE}.")
    try:
        data = read_yaml_content(path.read_text(encoding="utf-8-sig"))
    except YAMLError as error:
        raise AgentEvalError(f"Failed to parse {path}: {error}", hint="Check the YAML syntax of the file.") from None
    _assert_supported_keys(data, path)
    try:
        suite = EvalSuiteYAML.model_validate(data)
    except ValidationError as error:
        raise AgentEvalError(f"Invalid {path}: {format_validation_error(error)}") from None
    source = Path(os.path.relpath(path, directory)).as_posix()
    cases = [EvalCase(id=case.id, turns=case.turns, source=source) for case in suite.cases or []]
    if not cases:
        raise AgentEvalError("No eval cases found.", hint=f"Add a cases list to {source}.")
    return cases


def _assert_supported_keys(data: Any, path: Path) -> None:
    if not isinstance(data, dict):
        return
    levels = [("root", data)]
    cases = data.get("cases")
    if isinstance(cases, list):
        levels.extend((f"cases.{no}", case) for no, case in enumerate(cases) if isinstance(case, dict))
    for location, level in levels:
        unsupported = [key for key in _NOT_YET_SUPPORTED_KEYS if key in level]
        if unsupported:
            raise AgentEvalError(
                f"Invalid {path}: {location}: {', '.join(unsupported)} is not supported yet by cdf agents eval.",
                hint="Use `cognite agents eval` from @cognite/cli for this suite.",
            )
