"""The local agent definition (`<name>.agent.yaml`) that an eval runs against."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.client.resource_classes.agent import AgentRequest
from cognite_toolkit._cdf_tk.resource_ios import AgentIO
from cognite_toolkit._cdf_tk.resource_ios._base_ios import FailedReadExtra, SuccessExtra
from cognite_toolkit._cdf_tk.utils import sanitize_filename
from cognite_toolkit._cdf_tk.utils.file import read_yaml_content
from cognite_toolkit._cdf_tk.validation import humanize_validation_error

from ._errors import AgentEvalError
from ._models import EvalTool

AGENT_FILE_GLOB = "*.agent.yaml"
# Matched case-insensitively, so Toolkit's `*.Agent.yaml` files are found too.
_AGENT_FILE_SUFFIXES = (".agent.yaml", ".agent.yml")


@dataclass
class LocalAgent:
    path: Path
    request: AgentRequest

    @property
    def external_id(self) -> str:
        return self.request.external_id

    def eval_tools(self) -> list[EvalTool]:
        """The agent's tools, used by the tool scorers when the eval suite declares none."""
        return [EvalTool(name=tool.name, description=tool.description) for tool in self.request.tools or []]


def find_agent_files(directory: Path) -> list[Path]:
    if not directory.is_dir():
        return []
    return sorted(
        (path for path in directory.iterdir() if path.is_file() and path.name.lower().endswith(_AGENT_FILE_SUFFIXES)),
        key=lambda path: path.name,
    )


def _agent_file_name(directory: Path) -> str:
    return f"{sanitize_filename(directory.resolve().name)}.agent.yaml"


def resolve_agent_file(directory: Path) -> Path | None:
    """The agent definition in a directory: the only one, or the one named after the directory. None if there is none."""
    candidates = find_agent_files(directory)
    if len(candidates) <= 1:
        return candidates[0] if candidates else None
    expected = _agent_file_name(directory).lower()
    match = next((path for path in candidates if path.name.lower() == expected), None)
    if match is not None:
        return match
    listed = "\n".join(f"  - {path.name}" for path in candidates)
    raise AgentEvalError(
        f"Found multiple {AGENT_FILE_GLOB} files in:\n  {directory}\n{listed}",
        hint="Each agent needs its own directory. Move the extra definitions elsewhere, or name the one you want "
        f"after its folder ({_agent_file_name(directory)}).",
    )


def read_local_agent(path: Path) -> LocalAgent:
    """Read an agent definition.

    Toolkit agent files can reference an instructions file (`instructionsFile`), tool files (`toolFiles`) and
    Python code files (`pythonCodeFile`). These are inlined the same way as `cdf build` does. Toolkit variables
    are not resolved, so files that use them are rejected.
    """
    raw = path.read_text(encoding="utf-8-sig")
    if "{{" in raw:
        raise AgentEvalError(
            f"{path.name} contains Toolkit variables ({{{{ variable }}}}), which agent-eval does not resolve.",
            hint="Pass --external-id to evaluate the deployed agent instead.",
        )
    data = read_yaml_content(raw)
    if not isinstance(data, dict):
        raise AgentEvalError(f"Invalid {path}: expected a mapping with the agent definition.")
    data = _inline_extra_files(path, data)
    try:
        request = AgentRequest.model_validate(data)
    except ValidationError as error:
        issues = "\n".join(f"  - {issue}" for issue in humanize_validation_error(error, AgentRequest))
        raise AgentEvalError(f"Invalid {path}:\n{issues}") from None
    return LocalAgent(path=path, request=request)


def _inline_extra_files(path: Path, data: dict[str, Any]) -> dict[str, Any]:
    external_id = data.get("externalId")
    identifier = ExternalId(external_id=external_id if isinstance(external_id, str) and external_id else "unknown")
    extra_by_field: dict[str, list[SuccessExtra]] = {}
    # Reading the Python code files inlines them into `data` (as `cdf build` does), so they need no handling here.
    for extra in AgentIO.get_extra_files(path, identifier, data):
        if isinstance(extra, FailedReadExtra):
            raise AgentEvalError(f"Invalid {path}: {extra.error}")
        if isinstance(extra, SuccessExtra) and extra.resource_field is not None:
            extra_by_field.setdefault(extra.resource_field, []).append(extra)
    output = dict(data)
    for field_name, extras in extra_by_field.items():
        if extras[0].is_list:
            output[field_name] = [
                extra.content_parsed or extra.content for extra in extras if extra.content_parsed or extra.content
            ]
        else:
            output[field_name] = extras[0].content_parsed or extras[0].content
        for remove_field in extras[0].remove_fields:
            output.pop(remove_field, None)
    return output
