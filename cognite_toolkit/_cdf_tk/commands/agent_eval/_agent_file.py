"""The local agent definition (`<name>.agent.yaml`) that an eval runs against."""

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import ValidationError
from yaml import YAMLError

from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.client.resource_classes.agent import AgentRequest
from cognite_toolkit._cdf_tk.resource_ios import AgentIO
from cognite_toolkit._cdf_tk.resource_ios._base_ios import FailedReadExtra, SuccessExtra
from cognite_toolkit._cdf_tk.utils.file import read_yaml_content
from cognite_toolkit._cdf_tk.validation import humanize_validation_error

from ._errors import AgentEvalError
from ._models import EvalTool

AGENT_FILE_GLOB = "*.agent.yaml"
_AGENT_FILE_SUFFIX = ".agent.yaml"
# The characters @cognite/cli replaces when it names the agent file after its folder.
_UNSAFE_FILE_NAME_CHARACTERS = re.compile(r"[^A-Za-z0-9._-]")


@dataclass
class LocalAgent:
    request: AgentRequest
    # The agent's tools, used by the tool scorers when the eval suite declares none.
    tools: list[EvalTool]

    @property
    def external_id(self) -> str:
        return self.request.external_id


def resolve_agent_file(directory: Path) -> Path | None:
    """The agent definition in a directory, as @cognite/cli finds it.

    That is the only `*.agent.yaml` file, or the one named after the directory if there are several. The suffix is
    matched case-insensitively, so Toolkit's `*.Agent.yaml` files are found too. None if there is no agent file.
    """
    candidates = sorted(
        (path for path in directory.iterdir() if path.is_file() and path.name.lower().endswith(_AGENT_FILE_SUFFIX)),
        key=lambda path: path.name,
    )
    if not candidates:
        return None
    if len(candidates) == 1:
        return candidates[0]
    expected = _UNSAFE_FILE_NAME_CHARACTERS.sub("_", directory.resolve().name) + _AGENT_FILE_SUFFIX
    for path in candidates:
        if path.name.lower() == expected.lower():
            return path
    listed = "\n".join(f"  - {path.name}" for path in candidates)
    raise AgentEvalError(
        f"Found multiple {AGENT_FILE_GLOB} files in:\n  {directory}\n{listed}",
        hint="Each agent needs its own directory. Move the extra definitions elsewhere, or name the one you want "
        f"after its folder ({expected}).",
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
            f"Invalid {path}: it contains Toolkit variables ({{{{ variable }}}}), which agent-eval does not resolve.",
            hint="Pass --external-id to evaluate the deployed agent instead.",
        )
    try:
        data = read_yaml_content(raw)
    except YAMLError as error:
        raise AgentEvalError(f"Failed to parse {path}: {error}", hint="Check the YAML syntax of the file.") from None
    if not isinstance(data, dict):
        raise AgentEvalError(f"Invalid {path}: expected a mapping with the agent definition.")
    external_id = data.get("externalId")
    if not isinstance(external_id, str) or not external_id.strip():
        raise AgentEvalError(
            f"Invalid {path}: externalId is missing or empty.",
            hint="Set externalId in the agent definition, or pass --external-id.",
        )
    data = _inline_extra_files(path, ExternalId(external_id=external_id), data)
    try:
        request = AgentRequest.model_validate(data)
    except ValidationError as error:
        issues = "\n".join(f"  - {issue}" for issue in humanize_validation_error(error, AgentRequest))
        raise AgentEvalError(f"Invalid {path}:\n{issues}") from None
    try:
        tools = [EvalTool(name=tool.name, description=tool.description) for tool in request.tools or []]
    except ValidationError:
        raise AgentEvalError(
            f"Invalid {path}: every tool needs a name and a description.",
            hint="The tool scorers show the judge each tool's name and description.",
        ) from None
    return LocalAgent(request=request, tools=tools)


def _inline_extra_files(path: Path, identifier: ExternalId, data: dict[str, Any]) -> dict[str, Any]:
    """Inline the files the agent definition references, as `cdf build` does."""
    extras_by_field: dict[str, list[SuccessExtra]] = {}
    # Python code files are inlined into `data` while they are read, and have no resource field.
    for extra in AgentIO.get_extra_files(path, identifier, data):
        if isinstance(extra, FailedReadExtra):
            raise AgentEvalError(f"Invalid {path}: {extra.error}")
        if isinstance(extra, SuccessExtra) and extra.resource_field is not None:
            extras_by_field.setdefault(extra.resource_field, []).append(extra)
    output = dict(data)
    for field_name, extras in extras_by_field.items():
        contents = [extra.content_parsed or extra.content for extra in extras]
        output[field_name] = [content for content in contents if content] if extras[0].is_list else contents[0]
        for remove_field in extras[0].remove_fields:
            output.pop(remove_field, None)
    return output
