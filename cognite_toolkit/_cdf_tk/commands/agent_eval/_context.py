"""Session context in eval suites: what an agent may query and the extra instructions, skills and subagents it gets.

The context can be set on the root suite file, an included file and a case, and the most specific level wins
for each field. The rules match `cognite agents eval` in @cognite/cli. The published JSON schema of eval suites
does not list `additionalInstructions`, `additionalSkills` and `additionalSubagents`.
"""

from dataclasses import dataclass
from typing import Annotated, Any, TypeVar

from pydantic import AfterValidator, Field

from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import AgentChatContextInformation, AgentChatDataModel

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


class SessionContextFields(EvalModel):
    """The session context fields of the root suite file, an included file, and a case."""

    data_models: Annotated[list[EvalDataModel], Field(min_length=1)] | None = None
    instance_spaces: Annotated[list[NonEmptyStr], Field(min_length=1)] | None = None
    app_context: NonEmptyStr | None = None
    # An empty value clears what a less specific level set.
    additional_instructions: AdditionalInstructions | None = None
    additional_skills: AdditionalSkills | None = None
    additional_subagents: AdditionalSubagents | None = None


@dataclass
class LevelContext:
    """The session context set on one level. None means not set."""

    data_models: list[EvalDataModel] | None = None
    instance_spaces: list[str] | None = None
    app_context: str | None = None
    additional_instructions: str | None = None
    additional_skills: list[str] | None = None
    additional_subagents: list[str] | None = None


def level_context(level: SessionContextFields) -> LevelContext:
    return LevelContext(
        data_models=level.data_models,
        instance_spaces=level.instance_spaces,
        app_context=level.app_context,
        additional_instructions=level.additional_instructions,
        additional_skills=level.additional_skills,
        additional_subagents=level.additional_subagents,
    )


def cascade(root: LevelContext, file: LevelContext | None, case: LevelContext) -> LevelContext:
    """The context of a case: each field from the case, else the included file, else the root."""
    levels = [level for level in (case, file, root) if level is not None]

    def pick(name: str) -> Any:
        return next((value for level in levels if (value := getattr(level, name)) is not None), None)

    return LevelContext(
        data_models=pick("data_models"),
        instance_spaces=pick("instance_spaces"),
        app_context=pick("app_context"),
        additional_instructions=pick("additional_instructions"),
        additional_skills=pick("additional_skills"),
        additional_subagents=pick("additional_subagents"),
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
