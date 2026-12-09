from collections.abc import Hashable, Iterable, Sequence
from typing import Any, Literal, final

from cognite_toolkit._cdf_tk.client._resource_base import Identifier
from cognite_toolkit._cdf_tk.client.identifiers import AgentProjectConfigId, ExternalId
from cognite_toolkit._cdf_tk.client.resource_classes.agent_project_config import (
    AgentProjectConfigRequest,
    AgentProjectConfigResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.group import (
    AclType,
    AgentsAcl,
    AgentsProjectConfigAcl,
    AllScope,
    ScopeDefinition,
)
from cognite_toolkit._cdf_tk.resource_ios._agent import AgentIO
from cognite_toolkit._cdf_tk.resource_ios._base_ios import ResourceIO
from cognite_toolkit._cdf_tk.resource_ios._skill import SkillIO
from cognite_toolkit._cdf_tk.utils.diff_list import diff_list_hashable, diff_list_identifiable
from cognite_toolkit._cdf_tk.yaml_classes import AgentProjectConfigYAML

_BUILTIN_AGENT_PREFIX = "cdf_"


def _is_unconfigured(config: AgentProjectConfigResponse) -> bool:
    return config.default_agent is None and config.system_agent_extensions is None and config.last_updated_time is None


@final
class AgentProjectConfigIO(
    ResourceIO[AgentProjectConfigId, AgentProjectConfigRequest, AgentProjectConfigResponse, AgentProjectConfigYAML]
):
    support_drop = False
    folder_name = "agents"
    resource_cls = AgentProjectConfigResponse
    resource_write_cls = AgentProjectConfigRequest
    kind = "AgentProjectConfig"
    yaml_cls = AgentProjectConfigYAML
    dependencies = frozenset({AgentIO, SkillIO})
    _doc_base_url = ""
    _doc_url = "https://docs.cognite.com/cdf/atlas_ai/guides/extend_default_atlas_agent"

    @property
    def display_name(self) -> str:
        return "agent project config"

    @classmethod
    def get_id(
        cls, item: AgentProjectConfigRequest | AgentProjectConfigResponse | AgentProjectConfigId | dict[str, Any]
    ) -> AgentProjectConfigId:
        return AgentProjectConfigId()

    @classmethod
    def dump_id(cls, id: AgentProjectConfigId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def as_filename(cls, id: AgentProjectConfigId) -> str:
        return id.as_filename()

    @classmethod
    def get_minimum_scope(cls, items: Sequence[AgentProjectConfigRequest]) -> ScopeDefinition:
        return AllScope()

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope):
            if "READ" in actions:
                yield AgentsAcl(actions=["RUN"], scope=scope)
            if "WRITE" in actions:
                yield AgentsProjectConfigAcl(actions=["WRITE"], scope=scope)

    @classmethod
    def get_dependencies(cls, resource: AgentProjectConfigYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        if resource.default_agent and not resource.default_agent.startswith(_BUILTIN_AGENT_PREFIX):
            yield AgentIO, ExternalId(external_id=resource.default_agent)
        for ext in resource.system_agent_extensions or []:
            for skill_id in ext.additional_skills:
                yield SkillIO, ExternalId(external_id=skill_id)
            for subagent_id in ext.additional_subagents:
                if not subagent_id.startswith(_BUILTIN_AGENT_PREFIX):
                    yield AgentIO, ExternalId(external_id=subagent_id)

    def create(self, items: Sequence[AgentProjectConfigRequest]) -> list[AgentProjectConfigResponse]:
        return [self.client.agent_project_config.upsert(item) for item in items]

    def retrieve(self, ids: Sequence[AgentProjectConfigId]) -> list[AgentProjectConfigResponse]:
        if not ids:
            return []
        config = self.client.agent_project_config.retrieve()
        if _is_unconfigured(config):
            return []
        return [config]

    def update(self, items: Sequence[AgentProjectConfigRequest]) -> list[AgentProjectConfigResponse]:
        return [self.client.agent_project_config.upsert(item) for item in items]

    def delete(self, ids: Sequence[AgentProjectConfigId]) -> list[AgentProjectConfigId]:
        raise NotImplementedError("Delete operation is not supported for agent project config")

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[AgentProjectConfigResponse]:
        if data_set_external_id or space or parent_ids:
            return iter([])
        config = self.client.agent_project_config.retrieve()
        if _is_unconfigured(config):
            return iter([])
        return iter([config])

    def dump_resource(
        self, resource: AgentProjectConfigResponse, local: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        dumped = resource.as_request_resource().dump()
        if local is None:
            return dumped
        if dumped.get("defaultAgent") is None and "defaultAgent" not in local:
            dumped.pop("defaultAgent", None)
        if not dumped.get("systemAgentExtensions") and "systemAgentExtensions" not in local:
            dumped.pop("systemAgentExtensions", None)
        elif isinstance(dumped.get("systemAgentExtensions"), list) and isinstance(
            local.get("systemAgentExtensions"), list
        ):
            local_by_type = {
                entry["type"]: entry
                for entry in local["systemAgentExtensions"]
                if isinstance(entry, dict) and "type" in entry
            }
            for entry in dumped["systemAgentExtensions"]:
                if not isinstance(entry, dict):
                    continue
                local_entry = local_by_type.get(entry.get("type"))
                if not isinstance(local_entry, dict):
                    continue
                if entry.get("additionalInstructions") == "" and "additionalInstructions" not in local_entry:
                    entry.pop("additionalInstructions", None)
                for list_key in ("additionalSkills", "additionalSubagents"):
                    if not entry.get(list_key) and list_key not in local_entry:
                        entry.pop(list_key, None)
        return dumped

    def diff_list(
        self, local: list[Any], cdf: list[Any], json_path: tuple[str | int, ...]
    ) -> tuple[dict[int, int], list[int]]:
        if json_path == ("systemAgentExtensions",):
            return diff_list_identifiable(
                local, cdf, get_identifier=lambda entry: entry.get("type", "") if isinstance(entry, dict) else ""
            )
        if (
            len(json_path) == 3
            and json_path[0] == "systemAgentExtensions"
            and json_path[2] in ("additionalSkills", "additionalSubagents")
        ):
            return diff_list_hashable(local, cdf)
        return super().diff_list(local, cdf, json_path)
