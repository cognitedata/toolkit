"""Eval suite files (`eval/eval.yaml`) and how they are loaded into eval cases.

The schema matches `cognite agents eval` in @cognite/cli, so that the same suite can be run with either
tool. Supported so far: one suite file with multi-turn cases, the four scorers, and `tools` on the root,
a case, or a scorer.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pydantic.alias_generators import to_camel
from yaml import YAMLError

from cognite_toolkit._cdf_tk.utils.file import read_yaml_content
from cognite_toolkit._cdf_tk.validation import humanize_validation_error

from ._errors import AgentEvalError

EVAL_DIR = "eval"
EVAL_CASES_FILE = "eval.yaml"


class _EvalModel(BaseModel):
    # Unknown keys are dropped, as valibot's `object` does in the CLI.
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="ignore")


class EvalTool(_EvalModel):
    """A tool the judge expects the agent to call (runtime name), used by the tool scorers."""

    name: str = Field(min_length=1)
    description: str = Field(min_length=1)


ToolList = Annotated[list[EvalTool], Field(min_length=1)]


class CorrectnessScorer(_EvalModel):
    type: Literal["correctness"]
    criteria: str = Field(min_length=1)


class FaithfulnessScorer(_EvalModel):
    type: Literal["faithfulness"]
    ground_truth: str = Field(min_length=1)


class ToolSelectionScorer(_EvalModel):
    type: Literal["toolSelection"]
    tools: ToolList | None = None


class ToolInvocationScorer(_EvalModel):
    type: Literal["toolInvocation"]
    tools: ToolList | None = None


Scorer = Annotated[
    CorrectnessScorer | FaithfulnessScorer | ToolSelectionScorer | ToolInvocationScorer,
    Field(discriminator="type"),
]


class EvalTurn(_EvalModel):
    input: str = Field(min_length=1)
    # A turn without scorers only moves the conversation forward.
    scorers: Annotated[list[Scorer], Field(min_length=1)] | None = None


class EvalCaseYAML(_EvalModel):
    id: str = Field(min_length=1)
    tools: ToolList | None = None
    turns: list[EvalTurn] = Field(min_length=1)


class EvalSuiteYAML(_EvalModel):
    """The root eval suite file, `eval/eval.yaml`."""

    tools: ToolList | None = None
    cases: list[EvalCaseYAML] | None = None


@dataclass
class EvalCase:
    id: str
    turns: list[EvalTurn]
    source: str
    tools: list[EvalTool] | None = None


def _has_tools(case: EvalCase, scorer: Scorer) -> bool:
    """Whether the scorer can run: non-tool scorers always can, tool scorers need tools."""
    if isinstance(scorer, ToolSelectionScorer | ToolInvocationScorer):
        return bool(scorer.tools if scorer.tools is not None else case.tools)
    return True


def load_eval_cases(directory: Path) -> list[EvalCase]:
    """Load the eval cases in `eval/eval.yaml` of a directory."""
    path = directory / EVAL_DIR / EVAL_CASES_FILE
    if not path.is_file():
        raise AgentEvalError(f"No eval suite found at {path}", hint=f"Add {EVAL_DIR}/{EVAL_CASES_FILE}.")
    try:
        data = read_yaml_content(path.read_text(encoding="utf-8-sig"))
    except YAMLError as error:
        raise AgentEvalError(f"Failed to parse {path}: {error}", hint="Check the YAML syntax of the file.") from None
    try:
        suite = EvalSuiteYAML.model_validate(data)
    except ValidationError as error:
        issues = "\n".join(f"  - {issue}" for issue in humanize_validation_error(error, EvalSuiteYAML))
        raise AgentEvalError(f"Invalid {path}:\n{issues}") from None
    source = path.relative_to(directory).as_posix()
    cases = [
        EvalCase(
            id=case.id,
            turns=case.turns,
            source=source,
            tools=case.tools if case.tools is not None else suite.tools,
        )
        for case in suite.cases or []
    ]
    if not cases:
        raise AgentEvalError("No eval cases found.", hint=f"Add a cases list to {source}.")
    for case in cases:
        scorers = [scorer for turn in case.turns for scorer in turn.scorers or []]
        if not scorers:
            raise AgentEvalError(
                f'Case "{case.id}" ({case.source}) has no scored turns',
                hint="Add scorers to at least one turn in each case.",
            )
        if not any(_has_tools(case, scorer) for scorer in scorers):
            raise AgentEvalError(
                f'Case "{case.id}" ({case.source}) has only tool scorers and no tools',
                hint="Add a tools field to the scorer, case, or eval.yaml root, or add another scorer.",
            )
    return cases
