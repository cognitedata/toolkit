from typing import Literal, Self

from pydantic import Field, model_validator

from cognite_toolkit._cdf_tk.client.identifiers import AgentProjectConfigId
from cognite_toolkit._cdf_tk.client.resource_classes.agent_project_config import ADDITIONAL_INSTRUCTIONS_MAX_LENGTH

from .base import BaseModelResource, ToolkitResource


class SystemAgentExtensionYAML(BaseModelResource):
    """A single system agent extension slot (draft or published)."""

    type: Literal["draft", "published"] = Field(
        description="Lifecycle type of this system agent extension entry ('draft' or 'published').",
    )
    additional_instructions: str = Field(
        default="",
        description="Additional instructions overlaid onto the default Atlas AI agent.",
        max_length=ADDITIONAL_INSTRUCTIONS_MAX_LENGTH,
    )
    additional_skills: list[str] = Field(
        default_factory=list,
        description="External IDs of project skills to attach to the default Atlas AI agent.",
    )
    additional_subagents: list[str] = Field(
        default_factory=list,
        description="External IDs of specialist agents to expose as subagents on the default Atlas AI agent.",
    )


class AgentProjectConfigYAML(ToolkitResource):
    """Atlas AI Project Configuration (default agent and system agent extensions)."""

    default_agent: str | None = Field(
        default=None,
        description="External ID of the project's default orchestrator agent, or null to use the Cognite system agent.",
        min_length=1,
        max_length=128,
    )
    system_agent_extensions: list[SystemAgentExtensionYAML] | None = Field(
        default=None,
        description="System agent extension overlay entries (at most one 'draft' and one 'published').",
        max_length=2,
    )

    @model_validator(mode="after")
    def validate_unique_extension_types(self) -> Self:
        if not self.system_agent_extensions:
            return self
        types = [entry.type for entry in self.system_agent_extensions]
        if len(types) != len(set(types)):
            raise ValueError("systemAgentExtensions must not contain duplicate type values.")
        return self

    def as_id(self) -> AgentProjectConfigId:
        return AgentProjectConfigId()
