"""Eval suite files (`eval/eval.yaml`) and how they are loaded into eval cases.

The schema matches `cognite agents eval` in @cognite/cli, so that the same suite can be run with either
tool. Supported so far: one suite file with multi-turn cases, the four scorers, case tags, and `tools` on the
root, a case, or a scorer.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated

from pydantic import Field, ValidationError
from yaml import YAMLError

from cognite_toolkit._cdf_tk.utils.file import read_yaml_content
from cognite_toolkit._cdf_tk.validation import humanize_validation_error

from ._errors import AgentEvalError
from ._models import EvalModel, EvalTool, ToolList
from ._scorers import Scorer, ToolScorer

EVAL_DIR = "eval"
EVAL_CASES_FILE = "eval.yaml"


class EvalTurn(EvalModel):
    input: str = Field(min_length=1)
    # A turn without scorers only moves the conversation forward.
    scorers: Annotated[list[Scorer], Field(min_length=1)] | None = None


class EvalCaseYAML(EvalModel):
    id: str = Field(min_length=1)
    tags: list[Annotated[str, Field(min_length=1)]] | None = None
    tools: ToolList | None = None
    turns: list[EvalTurn] = Field(min_length=1)


class EvalSuiteYAML(EvalModel):
    """The root eval suite file, `eval/eval.yaml`."""

    tools: ToolList | None = None
    cases: list[EvalCaseYAML] | None = None


@dataclass
class EvalCase:
    id: str
    turns: list[EvalTurn]
    source: str
    tags: list[str] | None = None
    tools: list[EvalTool] | None = None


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
            tags=case.tags,
            tools=case.tools if case.tools is not None else suite.tools,
        )
        for case in suite.cases or []
    ]
    if not cases:
        raise AgentEvalError("No eval cases found.", hint=f"Add a cases list to {source}.")
    for case in cases:
        if not any(turn.scorers for turn in case.turns):
            raise AgentEvalError(
                f'Case "{case.id}" ({case.source}) has no scored turns',
                hint="Add scorers to at least one turn in each case.",
            )
    return cases


def filter_eval_cases(
    cases: Sequence[EvalCase], case_ids: Sequence[str] | None = None, tags: Sequence[str] | None = None
) -> list[EvalCase]:
    """The cases with one of the ids, and with at least one of the tags. An empty filter matches every case."""
    known_ids = {case.id for case in cases}
    unknown_ids = [case_id for case_id in dict.fromkeys(case_ids or []) if case_id not in known_ids]
    if unknown_ids:
        raise AgentEvalError(
            f"Unknown case id(s): {', '.join(unknown_ids)}",
            hint="Check the --case flag values against the case ids in the loaded eval suite.",
        )
    selected = (case for case in cases if not case_ids or case.id in case_ids)
    if tags:
        selected = (case for case in selected if set(case.tags or []) & set(tags))
    selected_list = list(selected)
    if not selected_list:
        raise AgentEvalError(
            "No eval cases matched the filter.",
            hint="Check the --case and --tag flag values against the loaded eval suite.",
        )
    return selected_list


def check_tool_scorers_have_tools(cases: Sequence[EvalCase], agent_tools: Sequence[EvalTool]) -> None:
    """Reject cases that only have tool scorers when no tools are declared anywhere, as none of them could run."""
    if agent_tools:
        return
    for case in cases:
        scorers = [scorer for turn in case.turns for scorer in turn.scorers or []]
        if not case.tools and all(isinstance(scorer, ToolScorer) and not scorer.tools for scorer in scorers):
            raise AgentEvalError(
                f'Case "{case.id}" ({case.source}) has only tool scorers and no tools',
                hint="Add a tools field to the scorer, case, or eval.yaml root, add tools to the agent, "
                "or add another scorer.",
            )
