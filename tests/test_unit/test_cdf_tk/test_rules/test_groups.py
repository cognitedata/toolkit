from pathlib import Path
from unittest.mock import MagicMock

import pytest

from cognite_toolkit._cdf_tk.client.identifiers import NameId
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._build import BuiltResource
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._module import ModuleId
from cognite_toolkit._cdf_tk.commands.deploy_v2.command import DeploymentResult
from cognite_toolkit._cdf_tk.data_classes._insights import InsightDefinition
from cognite_toolkit._cdf_tk.feature_flags import FeatureFlag, Flags
from cognite_toolkit._cdf_tk.resource_ios import GroupResourceScopedIO
from cognite_toolkit._cdf_tk.rules._base import ValidationInput
from cognite_toolkit._cdf_tk.rules._groups import GroupRuleSet

ALL_SCOPED_GROUP = """name: all_scoped
sourceId: '123'
capabilities:
  - dataModelsAcl:
      actions: [READ]
      scope:
        all: {}
  - assetsAcl:
      actions: [READ]
      scope:
        all: {}
"""

RESOURCE_SCOPED_GROUP = """name: resource_scoped
sourceId: '456'
capabilities:
  - eventsAcl:
      actions: [READ]
      scope:
        datasetScope:
          ids: [my_dataset]
"""

LEGACY_WRITE_GROUP = """name: legacy_writer
sourceId: '789'
capabilities:
  - assetsAcl:
      actions: [READ, WRITE]
      scope:
        all: {}
  - relationshipsAcl:
      actions: [READ]
      scope:
        all: {}
  - annotationsAcl:
      actions: [READ, SUGGEST, REVIEW]
      scope:
        all: {}
"""


def _group_resource(tmp_path: Path, name: str, content: str) -> BuiltResource:
    path = tmp_path / f"{name}.Group.yaml"
    path.write_text(content)
    return BuiltResource(
        identifier=NameId(name=name),
        source_hash="test-hash",
        type=GroupResourceScopedIO.as_resource_type(),
        source_path=path.resolve(),
        build_path=path.resolve(),
        crud_cls=GroupResourceScopedIO,
        has_syntax_error=False,
        module_id=ModuleId(id=Path("modules/my"), path=tmp_path.resolve()),
    )


def _client(data_modeling_status: str, is_sandbox: bool = False) -> MagicMock:
    client = MagicMock()
    client.config.is_sandbox = is_sandbox
    client.project.status.return_value.this_project.data_modeling_status = data_modeling_status
    client.lookup.data_sets.id.return_value = 789
    return client


@pytest.fixture
def alpha_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(FeatureFlag, "is_enabled", lambda flag: flag is Flags.ALPHA_RULES)


class TestGroupRuleSet:
    def test_skipped_without_alpha_rules(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda flag: False)
        client = _client("DATA_MODELING_ONLY")
        rule = GroupRuleSet(client=client)
        data = ValidationInput(resources=[_group_resource(tmp_path, "all_scoped", ALL_SCOPED_GROUP)])

        assert (rule.get_status(data).code, list(rule.validate(data))) == ("skip", [])

    @pytest.mark.usefixtures("alpha_rules")
    @pytest.mark.parametrize(
        "data_modeling_status, expected_type",
        [
            pytest.param("DATA_MODELING_ONLY", "Warning", id="data-modeling-only"),
            pytest.param("HYBRID", "Recommendation", id="hybrid"),
        ],
    )
    def test_deprecated_acl(self, tmp_path: Path, data_modeling_status: str, expected_type: str) -> None:
        resources = [
            _group_resource(tmp_path, "all_scoped", ALL_SCOPED_GROUP),
            _group_resource(tmp_path, "resource_scoped", RESOURCE_SCOPED_GROUP),
        ]
        rule = GroupRuleSet(client=_client(data_modeling_status))

        results = list(rule.validate(ValidationInput(resources=resources)))
        insights = [item for item in results if isinstance(item, InsightDefinition)]

        assert [(item.insight_type, item.code, item.source_file, item.line, item.alpha) for item in insights] == [
            (expected_type, "DEPRECATED-FEATURE", resources[0].source_path, 8, True),
            (expected_type, "DEPRECATED-FEATURE", resources[1].source_path, 4, True),
        ]

    @pytest.mark.usefixtures("alpha_rules")
    def test_sandbox_skips_project_status(self, tmp_path: Path) -> None:
        client = _client("DATA_MODELING_ONLY", is_sandbox=True)
        rule = GroupRuleSet(client=client)
        data = ValidationInput(resources=[_group_resource(tmp_path, "all_scoped", ALL_SCOPED_GROUP)])

        insights = [item for item in rule.validate(data) if isinstance(item, InsightDefinition)]

        assert ([item.insight_type for item in insights], client.project.status.called) == (["Recommendation"], False)

    @pytest.mark.usefixtures("alpha_rules")
    def test_no_project_status_call_without_deprecated_acls(self, tmp_path: Path) -> None:
        content = ALL_SCOPED_GROUP.split("  - assetsAcl")[0]
        client = _client("DATA_MODELING_ONLY")
        rule = GroupRuleSet(client=client)
        data = ValidationInput(resources=[_group_resource(tmp_path, "all_scoped", content)])

        assert (list(rule.validate(data)), client.project.status.called) == ([], False)

    @pytest.mark.parametrize(
        "is_created, expected",
        [
            pytest.param(
                True,
                [("Error", "UNSUPPORTED-RESOURCE-CREATION", 4), ("Error", "UNSUPPORTED-RESOURCE-CREATION", 12)],
                id="created",
            ),
            pytest.param(False, [], id="existing"),
        ],
    )
    def test_legacy_write_access_only_for_created_groups(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, is_created: bool, expected: list[tuple[str, str, int]]
    ) -> None:
        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda flag: False)
        identifier = NameId(name="legacy_writer")
        result = DeploymentResult(
            resource_name="all-scoped groups",
            is_dry_run=True,
            created_ids=[identifier] if is_created else [],
            updated_ids=[],
            deleted_ids=[],
            unchanged_ids=[] if is_created else [identifier],
            is_missing_write_acl=False,
        )
        rule = GroupRuleSet(client=_client("HYBRID"))
        data = ValidationInput(
            resources=[_group_resource(tmp_path, "legacy_writer", LEGACY_WRITE_GROUP)], results=[result]
        )

        insights = [item for item in rule.validate(data) if isinstance(item, InsightDefinition)]

        assert rule.get_status(data).code == "ready"
        assert [(item.insight_type, item.code, item.line) for item in insights] == expected
