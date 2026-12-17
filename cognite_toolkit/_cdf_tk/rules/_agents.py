from collections.abc import Iterable
from pathlib import Path
from typing import NamedTuple

from cognite_toolkit._cdf_tk.client.resource_classes.agent import AgentRequest, ServicesAvailability
from cognite_toolkit._cdf_tk.data_classes._insights import Insight, InternalValidatorException
from cognite_toolkit._cdf_tk.resource_ios import AgentIO
from cognite_toolkit._cdf_tk.rule_registry import ErrorRule
from cognite_toolkit._cdf_tk.rules._base import (
    ResourceRef,
    RuleSetStatus,
    ToolkitRuleSet,
    ValidationInput,
    quote_identifier,
    with_position,
)
from cognite_toolkit._cdf_tk.utils import humanize_collection


class RuntimeCapabilityRequirement(NamedTuple):
    """An agent field that is gated behind a runtime version capability."""

    field_name: str
    capability: str

    def is_used(self, agent_def: AgentRequest) -> bool:
        return bool(getattr(agent_def, self.field_name))


# Fields whose usage requires the runtime version to advertise the matching capability. Add
# to this list as the API exposes more per-field capabilities under agentRuntimeVersions[].capabilities.
RUNTIME_CAPABILITY_REQUIREMENTS: tuple[RuntimeCapabilityRequirement, ...] = (
    RuntimeCapabilityRequirement(field_name="subagents", capability="SUBAGENTS"),
    RuntimeCapabilityRequirement(field_name="skills", capability="SKILLS"),
)

_UNAVAILABLE_VALUE = ErrorRule(
    code="INVALID-VALUE",
    resource_types=("Agent",),
    context="Build with CDF",
    reported_when="The model or runtime version isn't available in the project.",
)
_UNSUPPORTED_FIELD = ErrorRule(
    code="INVALID-FIELD",
    resource_types=("Agent",),
    context="Build with CDF",
    reported_when="The agent runtime version doesn't support a field the agent uses.",
)
_TOO_MANY_TOOLS = ErrorRule(
    code="EXCEEDED-LIMIT",
    resource_types=("Agent",),
    context="Build with CDF",
    reported_when="The agent has more tools than the project allows per agent.",
)


class AgentRuleSet(ToolkitRuleSet):
    RESOURCE_TYPES = frozenset({AgentIO.as_resource_type()})
    CONTEXT = frozenset({"local"})
    DISPLAY_NAME = "Agents"

    def get_status(self, data: ValidationInput) -> RuleSetStatus:
        if not self.client:
            return RuleSetStatus(
                code="reduced",
                message=(
                    "Agent model and runtime version validation requires a client. "
                    "Provide client credentials to validate these against the CDF project's AI service availability."
                ),
            )
        return RuleSetStatus(
            code="ready",
            message="Will validate Atlas AI agent configuration.",
        )

    def validate(self, data: ValidationInput) -> Iterable[Insight | InternalValidatorException]:
        # We do not do further validation if there are syntax errors.
        agents = [
            resource
            for resource in data.resources
            if resource.has_valid_syntax and resource.type == AgentIO.as_resource_type()
        ]
        if not agents:
            return
        try:
            availability = self._retrieve_service_availability()
        except Exception as e:
            yield InternalValidatorException(
                message=f"Failed to retrieve the AI service availability: {e}", source=self.DISPLAY_NAME
            )
            return
        for resource in agents:
            try:
                yield from self._validate_agent(resource, availability)
            except Exception as e:
                yield InternalValidatorException(
                    message=f"Agent validation failed for agent definition {quote_identifier(resource.identifier)}: {e}",
                    source=str(resource.identifier),
                )

    def _validate_agent(self, resource: ResourceRef, availability: ServicesAvailability | None) -> Iterable[Insight]:
        """Validate an agent definition against the CDF project's AI service availability.

        Args:
            resource: The agent resource to validate.
            availability: The AI service availability of the CDF project. Nothing is validated without it.

        Yields:
            Errors for any violations found.
        """
        if availability is None or not isinstance(resource.source, Path):
            return
        source_file = resource.source
        agent_def = resource.as_request(AgentIO(self._load_client()), is_dry_run=True).request

        supported_models = availability.supported_agent_models
        if agent_def.model is not None and supported_models is not None and agent_def.model not in supported_models:
            quoted_models = humanize_collection([f"{model!r}" for model in supported_models])
            yield with_position(
                _UNAVAILABLE_VALUE.create(
                    message=(
                        f"Agent '{agent_def.external_id}' model {agent_def.model!r} is not available in this "
                        f"CDF project. Available models: {quoted_models}."
                    ),
                    fix="Use one of the available models for this CDF project.",
                    source_file=source_file,
                ),
                keys=["model"],
            )

        if agent_def.runtime_version:
            supported_runtime_versions = availability.supported_agent_runtime_versions
            if supported_runtime_versions is not None and agent_def.runtime_version not in supported_runtime_versions:
                quoted_runtime_versions = humanize_collection(
                    [f"{runtime_version!r}" for runtime_version in supported_runtime_versions]
                )
                yield with_position(
                    _UNAVAILABLE_VALUE.create(
                        message=(
                            f"Agent '{agent_def.external_id}' runtime version {agent_def.runtime_version!r} is not "
                            f"available in this CDF project. "
                            f"Available runtime versions: {quoted_runtime_versions}."
                        ),
                        fix="Use one of the available runtime versions for this CDF project.",
                        source_file=source_file,
                    ),
                    keys=["runtimeVersion"],
                )

        # If no runtime version is set, the agent runs on the project's default, so capabilities
        # must be checked against that rather than skipped.
        effective_runtime_version = agent_def.runtime_version or availability.default_agent_runtime_version
        if effective_runtime_version:
            for requirement in RUNTIME_CAPABILITY_REQUIREMENTS:
                if not requirement.is_used(agent_def):
                    continue
                has_capability = availability.runtime_version_has_capability(
                    effective_runtime_version, requirement.capability
                )
                if has_capability is False:
                    yield with_position(
                        _UNSUPPORTED_FIELD.create(
                            message=(
                                f"Agent '{agent_def.external_id}' runtime version {effective_runtime_version!r} "
                                f"does not support the '{requirement.field_name}' field."
                            ),
                            fix=(
                                f"Use a runtime version that supports '{requirement.field_name}', "
                                f"or remove the '{requirement.field_name}' field."
                            ),
                            source_file=source_file,
                        ),
                        keys=[requirement.field_name],
                    )

        max_tools = availability.max_tools_per_agent
        if agent_def.tools is not None and max_tools is not None and len(agent_def.tools) > max_tools:
            yield with_position(
                _TOO_MANY_TOOLS.create(
                    message=(
                        f"Agent '{agent_def.external_id}' has {len(agent_def.tools)} tools, "
                        f"which exceeds the maximum of {max_tools} tools per agent for this CDF project."
                    ),
                    fix=f"Reduce the number of tools to at most {max_tools}.",
                    source_file=source_file,
                ),
                keys=["tools"],
            )

    def _retrieve_service_availability(self) -> ServicesAvailability | None:
        if not self.client:
            return None
        return self.client.agents.service_availability()
