import pytest
from pydantic import ValidationError

from cognite_toolkit._cdf_tk.client.identifiers import AgentProjectConfigId, ExternalId
from cognite_toolkit._cdf_tk.client.resource_classes.agent_project_config import (
    AgentProjectConfigResponse,
    SystemAgentExtensionContentResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.group import (
    AgentsAcl,
    AgentsProjectConfigAcl,
    AllScope,
)
from cognite_toolkit._cdf_tk.client.testing import monkeypatch_toolkit_client
from cognite_toolkit._cdf_tk.resource_ios._agent import AgentIO
from cognite_toolkit._cdf_tk.resource_ios._agent_project_config import AgentProjectConfigIO
from cognite_toolkit._cdf_tk.resource_ios._skill import SkillIO
from cognite_toolkit._cdf_tk.yaml_classes import AgentProjectConfigYAML


class TestAgentProjectConfigIO:
    def test_get_dependencies(self) -> None:
        yaml_resource = AgentProjectConfigYAML.model_validate(
            {
                "defaultAgent": "my_default_agent",
                "systemAgentExtensions": [
                    {
                        "type": "draft",
                        "additionalInstructions": "Use local terms.",
                        "additionalSkills": ["skill_a"],
                        "additionalSubagents": ["sub_agent_1", "cdf_atlas_ai"],
                    }
                ],
            }
        )
        deps = list(AgentProjectConfigIO.get_dependencies(yaml_resource))
        assert deps == [
            (AgentIO, ExternalId(external_id="my_default_agent")),
            (SkillIO, ExternalId(external_id="skill_a")),
            (AgentIO, ExternalId(external_id="sub_agent_1")),
        ]

    def test_create_acl(self) -> None:
        acls = list(AgentProjectConfigIO.create_acl({"READ", "WRITE"}, AllScope()))
        assert acls == [
            AgentsAcl(actions=["RUN"], scope=AllScope()),
            AgentsProjectConfigAcl(actions=["WRITE"], scope=AllScope()),
        ]

    def test_retrieve_unconfigured_returns_empty(self) -> None:
        with monkeypatch_toolkit_client() as client:
            client.agent_project_config.retrieve.return_value = AgentProjectConfigResponse(external_id="pytest-project")
            io = AgentProjectConfigIO(client)
            assert io.retrieve([AgentProjectConfigId()]) == []

    def test_dump_resource_normalizes_against_local(self) -> None:
        response = AgentProjectConfigResponse(
            external_id="pytest-project",
            default_agent=None,
            system_agent_extensions=[
                SystemAgentExtensionContentResponse(
                    type="published",
                    additional_instructions="Follow SOPs.",
                    additional_skills=[],
                    additional_subagents=["specialist_agent"],
                    last_updated_owner="user:alice",
                    last_updated_time=1700000000000,
                )
            ],
            last_updated_time=1700000000000,
        )
        local = {
            "systemAgentExtensions": [
                {
                    "type": "published",
                    "additionalInstructions": "Follow SOPs.",
                    "additionalSubagents": ["specialist_agent"],
                }
            ]
        }
        with monkeypatch_toolkit_client() as client:
            io = AgentProjectConfigIO(client)
            assert io.dump_resource(response, local=local) == local

    def test_yaml_rejects_duplicate_extension_types(self) -> None:
        with pytest.raises(ValidationError, match="duplicate type values"):
            AgentProjectConfigYAML.model_validate(
                {
                    "systemAgentExtensions": [
                        {"type": "draft", "additionalInstructions": "one"},
                        {"type": "draft", "additionalInstructions": "two"},
                    ]
                }
            )
