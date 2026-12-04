"""Session context in eval suites: what an agent may query and the extra instructions, skills and subagents it gets.

The context can be set on the root suite file, an included file and a case, and the most specific level wins
for each field. `includeExtension` takes the extra instructions, skills and subagents from the draft or published
system agent extension in a project-config file, the same file as `cognite agents project-config` uses. The
rules match `cognite agents eval` in @cognite/cli. The published JSON schema of eval suites does not list
`additionalInstructions`, `additionalSkills`, `additionalSubagents` and `includeExtension`.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any, Literal, TypeVar

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, ValidationError, model_validator
from yaml import YAMLError

from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import AgentChatContextInformation, AgentChatDataModel
from cognite_toolkit._cdf_tk.utils.file import read_yaml_content
from cognite_toolkit._cdf_tk.validation import humanize_validation_error

from ._errors import AgentEvalError
from ._models import EvalModel

# The limits of system agent extensions in Atlas AI.
MAX_ADDITIONAL_SUBAGENTS = 20
MAX_ADDITIONAL_INSTRUCTIONS = 8000

T = TypeVar("T")


def _unique(kind: str) -> AfterValidator:
    def check(value: list[T]) -> list[T]:
        if len(set(value)) != len(value):
            raise ValueError(f"{kind} IDs must be unique")
        return value

    return AfterValidator(check)


NonEmptyStr = Annotated[str, Field(min_length=1)]
AdditionalInstructions = Annotated[str, Field(max_length=MAX_ADDITIONAL_INSTRUCTIONS)]
AdditionalSkills = Annotated[list[NonEmptyStr], _unique("skill")]
AdditionalSubagents = Annotated[list[NonEmptyStr], Field(max_length=MAX_ADDITIONAL_SUBAGENTS), _unique("subagent")]


class EvalDataModel(EvalModel):
    space: NonEmptyStr
    external_id: NonEmptyStr
    version: NonEmptyStr


class IncludeExtension(BaseModel):
    """Points at a project-config file, whose draft or published system agent extension is used."""

    model_config = ConfigDict(extra="forbid")

    # Relative to the directory of the root eval.yaml.
    path: NonEmptyStr
    type: Literal["draft", "published"]


class SessionContextFields(EvalModel):
    """The session context fields of the root suite file, an included file, and a case."""

    data_models: Annotated[list[EvalDataModel], Field(min_length=1)] | None = None
    instance_spaces: Annotated[list[NonEmptyStr], Field(min_length=1)] | None = None
    app_context: NonEmptyStr | None = None
    # An empty value clears what a less specific level set.
    additional_instructions: AdditionalInstructions | None = None
    additional_skills: AdditionalSkills | None = None
    additional_subagents: AdditionalSubagents | None = None
    include_extension: IncludeExtension | None = None

    @model_validator(mode="after")
    def _include_extension_is_exclusive(self) -> "SessionContextFields":
        if self.include_extension is not None and (
            self.additional_instructions is not None
            or self.additional_skills is not None
            or self.additional_subagents is not None
        ):
            raise ValueError(
                "includeExtension cannot be combined with additionalInstructions, additionalSkills, "
                "or additionalSubagents at the same level"
            )
        return self


class SystemAgentExtension(EvalModel):
    type: Literal["draft", "published"]
    additional_instructions: str = ""
    additional_skills: list[str] = Field(default_factory=list)
    additional_subagents: list[str] = Field(default_factory=list)


class _SystemAgentExtensionLimits(EvalModel):
    """The same limits as for these fields in an eval suite file."""

    additional_instructions: AdditionalInstructions
    additional_skills: AdditionalSkills
    additional_subagents: AdditionalSubagents


class ProjectConfigFile(EvalModel):
    """A project-config file, with the same shape as `GET /ai/project-config`."""

    default_agent: str | None = None
    system_agent_extensions: list[SystemAgentExtension]


@dataclass
class LevelContext:
    """The session context set on one level, with `includeExtension` resolved. None means not set."""

    data_models: list[EvalDataModel] | None = None
    instance_spaces: list[str] | None = None
    app_context: str | None = None
    additional_instructions: str | None = None
    additional_skills: list[str] | None = None
    additional_subagents: list[str] | None = None
    # The subagents, if they came from a published extension. Those that are not published are dropped before the run.
    published_subagents: list[str] | None = None


@dataclass
class ExtensionReader:
    """Resolves `includeExtension`, and reads each project-config file once."""

    eval_dir: Path
    _files: dict[Path, ProjectConfigFile] = field(default_factory=dict)

    def resolve(self, level: SessionContextFields) -> LevelContext:
        context = LevelContext(
            data_models=level.data_models, instance_spaces=level.instance_spaces, app_context=level.app_context
        )
        if level.include_extension is None:
            context.additional_instructions = level.additional_instructions
            context.additional_skills = level.additional_skills
            context.additional_subagents = level.additional_subagents
            return context
        extension = self._read_extension(level.include_extension)
        context.additional_instructions = extension.additional_instructions
        context.additional_skills = list(extension.additional_skills)
        context.additional_subagents = list(extension.additional_subagents)
        if level.include_extension.type == "published":
            context.published_subagents = list(extension.additional_subagents)
        return context

    def _read_extension(self, include: IncludeExtension) -> SystemAgentExtension:
        path = self.eval_dir / include.path
        if path not in self._files:
            self._files[path] = self._read_file(path)
        extension = next(
            (item for item in self._files[path].system_agent_extensions if item.type == include.type), None
        )
        if extension is None:
            raise AgentEvalError(
                f"Extension file {path} has no {include.type} entry in systemAgentExtensions.",
                hint=f"Add a systemAgentExtensions entry with type: {include.type}.",
            )
        try:
            _SystemAgentExtensionLimits.model_validate(extension.model_dump())
        except ValidationError as error:
            issues = "; ".join(humanize_validation_error(error, _SystemAgentExtensionLimits))
            raise AgentEvalError(
                f"Extension {path} ({include.type}): {issues}",
                hint=f"Edit systemAgentExtensions.{include.type} in that extension file.",
            ) from None
        return extension

    def _read_file(self, path: Path) -> ProjectConfigFile:
        hint = (
            "Check includeExtension.path in your eval YAML (paths are relative to the directory that "
            f"contains the root eval.yaml: {self.eval_dir})."
        )
        if not path.exists():
            raise AgentEvalError(f"Extension file not found:\n  {path}", hint=hint)
        try:
            content = path.read_text(encoding="utf-8-sig")
        except OSError as error:
            raise AgentEvalError(f"Cannot read extension file:\n  {path}\n  {error}", hint=hint) from None
        try:
            data: Any = read_yaml_content(content)
        except YAMLError:
            raise AgentEvalError(f"Invalid YAML in {path}.", hint="Fix the YAML syntax and try again.") from None
        try:
            document = ProjectConfigFile.model_validate(data)
        except ValidationError:
            raise AgentEvalError(
                f"{path} must be API-shaped project-config (defaultAgent + systemAgentExtensions).",
                hint="Mirror GET …/ai/project-config items[0] (defaultAgent, systemAgentExtensions with type, "
                "additionalInstructions, additionalSkills, additionalSubagents).",
            ) from None
        extensions = document.system_agent_extensions
        if len(extensions) > 2:
            raise AgentEvalError(
                f"{path}: systemAgentExtensions has {len(extensions)} entries; "
                "at most one draft and one published are allowed.",
                hint="Keep at most two entries with distinct type values.",
            )
        if len({item.type for item in extensions}) != len(extensions):
            raise AgentEvalError(
                f"{path}: systemAgentExtensions must not contain duplicate type values.",
                hint="Include at most one entry with type: draft and one with type: published.",
            )
        return document


def cascade(root: LevelContext, file: LevelContext | None, case: LevelContext) -> LevelContext:
    """The context of a case: each field from the case, else the included file, else the root."""
    levels = [level for level in (case, file, root) if level is not None]

    def pick(name: str) -> Any:
        return next((value for level in levels if (value := getattr(level, name)) is not None), None)

    # The published subagents belong to the level that sets the subagents.
    subagent_level = next((level for level in levels if level.additional_subagents is not None), None)
    return LevelContext(
        data_models=pick("data_models"),
        instance_spaces=pick("instance_spaces"),
        app_context=pick("app_context"),
        additional_instructions=pick("additional_instructions"),
        additional_skills=pick("additional_skills"),
        additional_subagents=subagent_level.additional_subagents if subagent_level else None,
        published_subagents=subagent_level.published_subagents if subagent_level else None,
    )


def to_context_information(context: LevelContext, case_id: str) -> AgentChatContextInformation | None:
    """The context information sent with each chat request of the case. None if the case has no context.

    The additional instructions are sent after the app context, as part of it.
    """
    if bool(context.data_models) != bool(context.instance_spaces):
        present, missing = ("dataModels", "instanceSpaces") if context.data_models else ("instanceSpaces", "dataModels")
        raise AgentEvalError(
            f'Case "{case_id}" declares {present} without {missing}',
            hint=f"Add {missing} alongside {present} in your session context.",
        )
    values: dict[str, Any] = {}
    if context.data_models:
        values["data_models"] = [
            AgentChatDataModel(space=model.space, external_id=model.external_id, version=model.version)
            for model in context.data_models
        ]
    if context.instance_spaces:
        values["instance_spaces"] = list(context.instance_spaces)
    if app_context := "\n\n".join(part for part in (context.app_context, context.additional_instructions) if part):
        values["app_context"] = app_context
    if context.additional_skills:
        values["skills"] = list(context.additional_skills)
    if context.additional_subagents:
        values["subagents"] = list(context.additional_subagents)
    # Only the fields that are set, so that the others are left out of the request.
    return AgentChatContextInformation(**values) if values else None
