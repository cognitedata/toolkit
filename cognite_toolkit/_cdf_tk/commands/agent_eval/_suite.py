"""Eval suite files (`eval.yaml` and the files it includes) and how they are loaded into eval cases.

The schema and the loading rules match `cognite agents eval` in @cognite/cli, so that the same suite can be run
with either tool. The root file, an included file and a case can set `tools` and the session context (see
`_context.py`), and the most specific level wins.
"""

import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, TypeVar

from pydantic import BaseModel, Field, StrictBool, ValidationError
from yaml import YAMLError

from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import AgentChatContextInformation
from cognite_toolkit._cdf_tk.utils.file import read_yaml_content
from cognite_toolkit._cdf_tk.validation import humanize_validation_error

from ._context import ExtensionReader, LevelContext, SessionContextFields, cascade, to_context_information
from ._errors import AgentEvalError
from ._models import EvalModel, EvalTool, ToolList
from ._scorers import Scorer, ToolScorer

EVAL_DIR = "eval"
EVAL_CASES_FILE = "eval.yaml"
_EVAL_SUITE_PATH = f"{EVAL_DIR}/{EVAL_CASES_FILE}"
# Not searched for a nested eval.yaml, besides the hidden directories.
_SKIPPED_DIRS = frozenset({"node_modules"})

Tags = list[Annotated[str, Field(min_length=1)]]


class EvalTurn(EvalModel):
    input: str = Field(min_length=1)
    # A turn without scorers only moves the conversation forward.
    scorers: Annotated[list[Scorer], Field(min_length=1)] | None = None


class EvalCaseYAML(SessionContextFields):
    id: str = Field(min_length=1)
    tags: Tags | None = None
    # False for a negative test: the case meets expectations when its scorers fail.
    expect_pass: StrictBool = True
    tools: ToolList | None = None
    turns: list[EvalTurn] = Field(min_length=1)


class EvalSuiteYAML(SessionContextFields):
    """The root eval suite file, `eval.yaml`."""

    include: list[Annotated[str, Field(min_length=1)]] | None = None
    tools: ToolList | None = None
    cases: list[EvalCaseYAML] | None = None


class EvalSuiteFileYAML(SessionContextFields):
    """A file listed under `include` in the root eval suite file."""

    tags: Tags | None = None
    tools: ToolList | None = None
    cases: list[EvalCaseYAML] = Field(min_length=1)


@dataclass
class EvalCase:
    """An eval case, after the includes and the cascade from the root and the included file are resolved."""

    id: str
    turns: list[EvalTurn]
    # The file the case is defined in, relative to the directory the suite was loaded from.
    source: str
    expect_pass: bool = True
    tags: list[str] | None = None
    tools: list[EvalTool] | None = None
    # Sent with each chat request of the case.
    context_information: AgentChatContextInformation | None = None
    # The case's subagents, if they came from a published system agent extension.
    published_subagents: list[str] | None = None


def display_source(directory: Path, path: Path) -> str:
    """The path relative to the directory, or the full path for an include outside the directory."""
    # Resolved first, so that an include such as ../shared.yaml is shown as shared.yaml, not eval/../shared.yaml.
    resolved = path.resolve()
    try:
        return resolved.relative_to(directory.resolve()).as_posix()
    except ValueError:
        return resolved.as_posix()


def resolve_eval_suite(directory: Path) -> tuple[Path, Path]:
    """Find the root eval suite file for a directory: `eval.yaml`, `eval/eval.yaml`, or a single nested `eval.yaml`.

    Returns:
        The eval directory, which include paths are relative to, and the root eval suite file.
    """
    direct = directory / EVAL_CASES_FILE
    nested = directory / EVAL_DIR / EVAL_CASES_FILE
    has_direct, has_nested = direct.is_file(), nested.is_file()
    if has_direct and has_nested:
        raise AgentEvalError(
            f"Found both eval suite layouts in:\n  {directory}\n  - {direct}\n  - {nested}",
            hint=f"Keep one eval suite config: either {EVAL_CASES_FILE} in the directory you pass, "
            f"or {_EVAL_SUITE_PATH} for an agent project. Remove the other.",
        )
    if has_direct:
        return directory, direct
    if has_nested:
        return directory / EVAL_DIR, nested

    found = _find_eval_files_under(directory)
    if len(found) == 1:
        return found[0].parent, found[0]
    if len(found) > 1:
        listed = "\n".join(f"  - {source}" for source in sorted(display_source(directory, path) for path in found))
        raise AgentEvalError(
            f"Found multiple {EVAL_CASES_FILE} files in:\n  {directory}\n{listed}",
            hint="Point [DIRECTORY] at the directory that contains the eval suite you want to run.",
        )
    raise AgentEvalError(
        f"No eval suite config found in:\n  {directory}\n  Attempted:\n  - {direct}\n  - {nested}\n"
        f"  Recursive search found no {EVAL_CASES_FILE} under this directory.",
        hint=f"Add {EVAL_CASES_FILE} to the directory you pass, {_EVAL_SUITE_PATH} for an agent project, "
        f"or nest a single {EVAL_CASES_FILE} deeper (for example eval/origem/{EVAL_CASES_FILE}).",
    )


def _find_eval_files_under(directory: Path) -> list[Path]:
    """The eval.yaml files under the directory. Hidden directories, such as .venv and .git, and node_modules are
    not searched."""
    found: list[Path] = []
    for root, dirnames, filenames in os.walk(directory):
        # Pruned in place, so that os.walk does not descend into them.
        dirnames[:] = [name for name in dirnames if not name.startswith(".") and name not in _SKIPPED_DIRS]
        if EVAL_CASES_FILE in filenames:
            found.append(Path(root) / EVAL_CASES_FILE)
    return found


def load_eval_cases(directory: Path) -> list[EvalCase]:
    """Load the eval cases of the suite in a directory, including the cases of the files it includes."""
    eval_dir, root_path = resolve_eval_suite(directory)
    root_source = display_source(directory, root_path)
    extensions = ExtensionReader(eval_dir)
    root = _validate(EvalSuiteYAML, root_path)
    root_context = extensions.resolve(root)
    cases = [_build_case(case, root_source, extensions, root, root_context) for case in root.cases or []]
    for include in root.include or []:
        path = eval_dir / include
        file = _validate(EvalSuiteFileYAML, path)
        source = display_source(directory, path)
        file_context = extensions.resolve(file)
        cases.extend(
            _build_case(case, source, extensions, root, root_context, file, file_context) for case in file.cases
        )

    if not cases:
        raise AgentEvalError("No eval cases found.", hint=f"Add a cases list or an include field to {root_source}.")
    _check_unique_case_ids(cases)
    for case in cases:
        if not any(turn.scorers for turn in case.turns):
            raise AgentEvalError(
                f'Case "{case.id}" ({case.source}) has no scored turns',
                hint="Add scorers to at least one turn in each case.",
            )
    return cases


TModel = TypeVar("TModel", bound=BaseModel)


def _validate(model: type[TModel], path: Path) -> TModel:
    # A path that is a directory is reported as not found, as in the CLI.
    if not path.is_file():
        raise AgentEvalError(
            f"Eval file not found:\n  {path}", hint="Check the include paths, which are relative to the eval.yaml."
        )
    try:
        content = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError) as error:
        raise AgentEvalError(
            f"Could not read {path}: {error}", hint="Check that the file is readable and UTF-8 encoded."
        ) from None
    try:
        data: Any = read_yaml_content(content)
    except YAMLError as error:
        raise AgentEvalError(f"Failed to parse {path}: {error}", hint="Check the YAML syntax of the file.") from None
    try:
        return model.model_validate(data)
    except ValidationError as error:
        issues = "\n".join(f"  - {issue}" for issue in humanize_validation_error(error, model))
        raise AgentEvalError(f"Invalid {path}:\n{issues}") from None


def _build_case(
    case: EvalCaseYAML,
    source: str,
    extensions: ExtensionReader,
    root: EvalSuiteYAML,
    root_context: LevelContext,
    file: EvalSuiteFileYAML | None = None,
    file_context: LevelContext | None = None,
) -> EvalCase:
    # The cases of an included file get the file's tags, before their own.
    file_tags = file.tags if file else None
    tags = list(dict.fromkeys([*file_tags, *(case.tags or [])])) if file_tags else case.tags
    file_tools = file.tools if file else None
    tools = next((tools for tools in (case.tools, file_tools, root.tools) if tools is not None), None)
    context = cascade(root_context, file_context, extensions.resolve(case))
    return EvalCase(
        id=case.id,
        turns=case.turns,
        source=source,
        expect_pass=case.expect_pass,
        tags=tags,
        tools=tools,
        context_information=to_context_information(context, case.id),
        published_subagents=context.published_subagents or None,
    )


def _check_unique_case_ids(cases: Sequence[EvalCase]) -> None:
    sources_by_id: dict[str, list[str]] = {}
    for case in cases:
        sources_by_id.setdefault(case.id, []).append(case.source)
    for case_id, sources in sources_by_id.items():
        if len(sources) > 1:
            listed = "\n".join(f"    - {source}" for source in dict.fromkeys(sources))
            raise AgentEvalError(
                f'Duplicate case id "{case_id}"\n  Defined in:\n{listed}', hint="Each case must have a unique id."
            )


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
