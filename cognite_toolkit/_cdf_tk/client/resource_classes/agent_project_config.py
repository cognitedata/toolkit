"""Resource classes for the Atlas AI project configuration API (`/ai/project-config`).

Internal/beta API specification (Atlas AI Project Configuration):
- GET  /api/v1/projects/{project}/ai/project-config
- POST /api/v1/projects/{project}/ai/project-config
"""

from typing import Literal, Self

from pydantic import Field, model_validator

from cognite_toolkit._cdf_tk.client._resource_base import BaseModelObject, RequestResource, ResponseResource
from cognite_toolkit._cdf_tk.client.identifiers import AgentProjectConfigId

ADDITIONAL_INSTRUCTIONS_MAX_LENGTH = 8_000

SystemAgentExtensionType = Literal["draft", "published"]


class SystemAgentExtensionContent(BaseModelObject):
    """Shared fields for a single system agent extension slot (draft or published)."""

    type: SystemAgentExtensionType | str


class SystemAgentExtensionContentRequest(SystemAgentExtensionContent):
    """Write model for a single system agent extension entry."""

    additional_instructions: str | None = Field(default=None, max_length=ADDITIONAL_INSTRUCTIONS_MAX_LENGTH)
    additional_skills: list[str] | None = None
    additional_subagents: list[str] | None = None


class SystemAgentExtensionContentResponse(SystemAgentExtensionContent):
    """Read model for a single system agent extension entry."""

    additional_instructions: str
    additional_skills: list[str]
    additional_subagents: list[str]
    last_updated_owner: str | None = None
    last_updated_time: int | None = None

    def as_request(self) -> SystemAgentExtensionContentRequest:
        """Convert to a write entry, stripping response-only audit fields."""
        return SystemAgentExtensionContentRequest(
            type=self.type,
            additional_instructions=self.additional_instructions,
            additional_skills=list(self.additional_skills),
            additional_subagents=list(self.additional_subagents),
        )


class AgentProjectConfigRequest(RequestResource):
    """Upsert payload for the singleton Atlas AI project configuration."""

    default_agent: str | None = None
    system_agent_extensions: list[SystemAgentExtensionContentRequest] | None = Field(default=None, max_length=2)

    @model_validator(mode="after")
    def _validate_unique_extension_types(self) -> Self:
        if not self.system_agent_extensions:
            return self
        types = [entry.type for entry in self.system_agent_extensions]
        if len(types) != len(set(types)):
            raise ValueError("systemAgentExtensions must not contain duplicate type values")
        return self

    def as_id(self) -> AgentProjectConfigId:
        return AgentProjectConfigId()


class AgentProjectConfigResponse(ResponseResource[AgentProjectConfigRequest]):
    """Response item for the singleton Atlas AI project configuration."""

    external_id: str
    default_agent: str | None = None
    system_agent_extensions: list[SystemAgentExtensionContentResponse] | None = None
    last_updated_time: int | None = None

    def as_id(self) -> AgentProjectConfigId:
        return AgentProjectConfigId()

    @classmethod
    def request_cls(cls) -> type[AgentProjectConfigRequest]:
        return AgentProjectConfigRequest

    def as_request_resource(self) -> AgentProjectConfigRequest:
        """Convert to a request resource, stripping server-managed and audit fields."""
        extensions = (
            [entry.as_request() for entry in self.system_agent_extensions]
            if self.system_agent_extensions is not None
            else None
        )
        return AgentProjectConfigRequest(
            default_agent=self.default_agent,
            system_agent_extensions=extensions,
        )
