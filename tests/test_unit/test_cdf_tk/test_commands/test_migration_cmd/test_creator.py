from pathlib import Path
from typing import Any

import pytest
import yaml
from pytest_regressions.data_regression import DataRegressionFixture

from cognite_toolkit._cdf_tk.client.resource_classes.apm_config_v1 import (
    APMConfigResponse,
    FeatureConfiguration,
    RootLocationConfiguration,
    RootLocationFeatureToggles,
)
from cognite_toolkit._cdf_tk.client.resource_classes.classic_aggregate import ClassicAggregateUniqueBucket
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    DataModelResponse,
    NodeId,
    NodeRequest,
    SpaceRequest,
    ViewResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.dataset import DataSetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.documents import DocumentUniqueBucket
from cognite_toolkit._cdf_tk.client.resource_classes.infield import InFieldLocationConfigResponse
from cognite_toolkit._cdf_tk.client.resource_classes.migration import CreatedSourceSystem
from cognite_toolkit._cdf_tk.client.testing import monkeypatch_toolkit_client
from cognite_toolkit._cdf_tk.commands._migrate.command import MigrationCommand
from cognite_toolkit._cdf_tk.commands._migrate.creators import (
    InfieldCDMConfigCreator,
    InstanceSpaceCreator,
    SourceSystemCreator,
)
from cognite_toolkit._cdf_tk.commands._migrate.data_model import COGNITE_MIGRATION_MODEL, VIEWS
from cognite_toolkit._cdf_tk.exceptions import ToolkitMigrationError, ToolkitRequiredValueError
from tests.data import MIGRATION_DIR
from tests.test_unit.approval_client import ApprovalToolkitClient


class TestCreator:
    @pytest.mark.parametrize("dry_run", [pytest.param(True, id="dry_run"), pytest.param(False, id="not_dry_run")])
    def test_create_instance_spaces(
        self, dry_run: bool, toolkit_client_approval: ApprovalToolkitClient, tmp_path: Path
    ) -> None:
        toolkit_client_approval.append(DataModelResponse, COGNITE_MIGRATION_MODEL)
        toolkit_client_approval.append(ViewResponse, VIEWS)
        data_sets = [
            DataSetResponse(
                id=i,
                external_id=f"dataset_{letter}",
                name=f"Dataset {letter}",
                description=f"This is dataset {letter}",
                created_time=0,
                last_updated_time=0,
            )
            for i, letter in enumerate("ABC", 1)
        ]
        toolkit_client_approval.append(DataSetResponse, data_sets)

        _ = MigrationCommand(silent=True).create(
            client=toolkit_client_approval.client,
            creator=InstanceSpaceCreator(
                toolkit_client_approval.client, data_set_external_ids=[f"dataset_{letter}" for letter in "ABC"]
            ),
            dry_run=dry_run,
            verbose=False,
            output_dir=tmp_path,
        )
        configurations = list(tmp_path.rglob("*Space.yaml"))
        assert len(configurations) == 3
        created_spaces = toolkit_client_approval.created_resources["SpaceResponse"] if not dry_run else []
        assert all(isinstance(space, SpaceRequest) for space in created_spaces)
        expected_created = {ds.external_id for ds in data_sets} if not dry_run else set()
        assert {space.space for space in created_spaces if isinstance(space, SpaceRequest)} == expected_created

    def test_create_instance_spaces_missing_external_id(
        self, toolkit_client_approval: ApprovalToolkitClient, tmp_path: Path
    ) -> None:
        toolkit_client_approval.append(DataModelResponse, COGNITE_MIGRATION_MODEL)
        toolkit_client_approval.append(ViewResponse, VIEWS)
        data_sets = [
            DataSetResponse(
                id=i,
                name=f"Dataset {i}",
                description=f"This is dataset {i}",
                created_time=0,
                last_updated_time=0,
            )
            for i in range(3)
        ]

        with pytest.raises(
            ToolkitRequiredValueError,
            match="Cannot create instance spaces for datasets with missing external IDs: 0, 1 and 2",
        ):
            MigrationCommand(silent=True).create(
                client=toolkit_client_approval.client,
                creator=InstanceSpaceCreator(toolkit_client_approval.client, datasets=data_sets),
                dry_run=False,
                verbose=False,
                output_dir=tmp_path,
            )

    @pytest.mark.parametrize(
        "auto_fix", [pytest.param(True, id="auto_fix_enabled"), pytest.param(False, id="auto_fix_disabled")]
    )
    def test_create_instance_space_auto_fix(
        self, auto_fix: bool, toolkit_client_approval: ApprovalToolkitClient, tmp_path: Path
    ) -> None:
        toolkit_client_approval.append(DataModelResponse, COGNITE_MIGRATION_MODEL)
        toolkit_client_approval.append(ViewResponse, VIEWS)

        invalid_dataset = DataSetResponse(
            id=1,
            external_id="invalid dataset name with spaces",
            name="Invalid Dataset",
            description="This dataset has an invalid external ID for a space.",
            created_time=0,
            last_updated_time=0,
        )

        creator = InstanceSpaceCreator(toolkit_client_approval.client, [invalid_dataset], auto_fix=auto_fix)
        created = list(creator.create_resources())
        assert len(created) == 1
        if auto_fix:
            created_space = created[0].resources[0].resource
            assert isinstance(created_space, SpaceRequest)
            assert created_space.space == "invaliddatasetnamewithspaces"
        else:
            assert created[0].resources == []

    def test_create_instance_spaces_duplicate_space_ids(
        self, toolkit_client_approval: ApprovalToolkitClient, tmp_path: Path
    ) -> None:
        toolkit_client_approval.append(DataModelResponse, COGNITE_MIGRATION_MODEL)
        toolkit_client_approval.append(ViewResponse, VIEWS)

        datasets = [
            DataSetResponse(
                id=1,
                external_id="my.dataset",
                name="Dataset dot",
                description="Has a dot",
                created_time=0,
                last_updated_time=0,
            ),
            DataSetResponse(
                id=2,
                external_id="my dataset",
                name="Dataset space",
                description="Has a space",
                created_time=0,
                last_updated_time=0,
            ),
        ]

        creator = InstanceSpaceCreator(toolkit_client_approval.client, datasets, auto_fix=True)
        with pytest.raises(ToolkitMigrationError, match="Multiple dataset external IDs resolve to the same space ID"):
            list(creator.create_resources())

    @pytest.mark.parametrize(
        "arguments",
        [
            pytest.param({"data_set_external_id": "my_data_set"}, id="with_data_set"),
            pytest.param({"hierarchy": "my_root_asset"}, id="with_hierarchy"),
        ],
    )
    def test_create_source_systems(
        self, arguments: dict[str, Any], toolkit_client_approval: ApprovalToolkitClient, tmp_path: Path
    ) -> None:
        toolkit_client_approval.append(DataModelResponse, COGNITE_MIGRATION_MODEL)
        toolkit_client_approval.append(ViewResponse, VIEWS)
        asset_sources = [
            ClassicAggregateUniqueBucket(count=100, values=["aveva"]),
            ClassicAggregateUniqueBucket(count=50, values=["custom"]),
        ]
        event_sources = [
            ClassicAggregateUniqueBucket(count=400, values=["sap"]),
            ClassicAggregateUniqueBucket(count=200, values=["internal"]),
        ]
        file_sources = [DocumentUniqueBucket(count=1000, values=["sharepoint"])]
        client = toolkit_client_approval.mock_client
        client.lookup.data_sets.id.return_value = 1
        client.assets.unique.return_value = asset_sources
        client.events.unique.return_value = event_sources
        client.documents.unique.return_value = file_sources
        client.migration.created_source_system.list.return_value = [
            CreatedSourceSystem(
                space="my_other_space",
                external_id="sap",
                version=1,
                last_updated_time=1,
                created_time=1,
                source="sap",
            )
        ]

        _ = MigrationCommand(silent=True).create(
            client=toolkit_client_approval.client,
            creator=SourceSystemCreator(toolkit_client_approval.client, "my_source_space", **arguments),
            dry_run=False,
            verbose=False,
            output_dir=tmp_path,
        )

        configurations = list(tmp_path.rglob("*Node.yaml"))
        assert len(configurations) == 4
        expected_external_ids = {"aveva", "custom", "internal", "sharepoint"}
        created_nodes = toolkit_client_approval.created_resources["InstanceDefinition"]
        assert all(isinstance(node, NodeRequest) for node in created_nodes)
        assert {node.external_id for node in created_nodes if isinstance(node, NodeRequest)} == expected_external_ids

    def test_create_infield_config(self, data_regression: DataRegressionFixture, tmp_path: Path) -> None:
        apm_config_path = MIGRATION_DIR / "infield_config" / "default_infield_config_minimal.yaml"
        apm_config = APMConfigResponse.model_validate(yaml.safe_load(apm_config_path.read_text()))

        output: dict[str, Any] = {}
        with monkeypatch_toolkit_client() as client:
            _, asset_external_id = next(APMConfigResponse.iterate_root_locations([apm_config]))
            client.migration.lookup.assets.return_value = NodeId(space="migrated", external_id=asset_external_id)
            creator = InfieldCDMConfigCreator(client, apm_configs=[apm_config])
            for to_create in creator.create_resources():
                for resource in to_create.resources:
                    output.setdefault(to_create.display_name, []).append(resource.config_data)

                    # Ensure that the config is valid according to the YAML schema
                    assert resource.config_data is not None
                    to_create.crud_cls.validate_object(resource.config_data)

        data_regression.check(output)

    def test_create_infield_config_skips_invalid_root_location(self) -> None:
        apm_config_path = MIGRATION_DIR / "infield_config" / "default_infield_config_minimal.yaml"
        apm_config = APMConfigResponse.model_validate(yaml.safe_load(apm_config_path.read_text()))
        _, valid_asset_external_id = next(APMConfigResponse.iterate_root_locations([apm_config]))
        assert apm_config.feature_configuration and apm_config.feature_configuration.root_location_configurations
        apm_config.feature_configuration.root_location_configurations.append(
            RootLocationConfiguration(
                external_id="missing_required_fields",
                asset_external_id="WMT:OTHER",
                source_data_instance_space="sp_asset_oid_source",
            )
        )

        with monkeypatch_toolkit_client() as client:
            client.migration.lookup.assets.return_value = NodeId(space="migrated", external_id=valid_asset_external_id)
            creator = InfieldCDMConfigCreator(client, apm_configs=[apm_config])
            resources_by_kind = {
                to_create.display_name: to_create.resources for to_create in creator.create_resources()
            }

        assert len(resources_by_kind["InField CDM Location Configs"]) == 1
        assert len(resources_by_kind["Location Filters"]) == 1

    def test_create_infield_config_splits_shared_instance_spaces(self) -> None:
        shared_app = "shared_app_data"
        shared_source = "shared_source_data"
        apm_config = APMConfigResponse(
            space="APM_Config",
            external_id="shared_locations_config",
            version=1,
            created_time=0,
            last_updated_time=0,
            feature_configuration=FeatureConfiguration(
                root_location_configurations=[
                    RootLocationConfiguration(
                        external_id="loc_alpha",
                        asset_external_id="ROOT_ALPHA",
                        display_name="Alpha",
                        app_data_instance_space=shared_app,
                        source_data_instance_space=shared_source,
                    ),
                    RootLocationConfiguration(
                        external_id="loc_beta",
                        asset_external_id="ROOT_BETA",
                        display_name="Beta",
                        app_data_instance_space=shared_app,
                        source_data_instance_space=shared_source,
                    ),
                ]
            ),
        )

        with monkeypatch_toolkit_client() as client:
            client.migration.lookup.assets.side_effect = lambda external_id: NodeId(
                space="migrated", external_id=external_id
            )
            creator = InfieldCDMConfigCreator(client, apm_configs=[apm_config])
            resources_by_kind = {
                to_create.display_name: [resource.resource for resource in to_create.resources]
                for to_create in creator.create_resources()
            }

        location_configs = resources_by_kind["InField CDM Location Configs"]
        assert len(location_configs) == 2
        app_spaces = {config.data_storage.app_instance_space for config in location_configs}
        cfg_spaces = {config.space for config in location_configs}
        source_spaces = {config.data_filters["maintenanceOrders"]["instanceSpaces"][0] for config in location_configs}
        assert app_spaces == {"shared_app_data_ROOT_ALPHA_cdm", "shared_app_data_ROOT_BETA_cdm"}
        assert cfg_spaces == {"shared_app_data_ROOT_ALPHA_cfg", "shared_app_data_ROOT_BETA_cfg"}
        assert source_spaces == {"shared_source_data_ROOT_ALPHA_cdm", "shared_source_data_ROOT_BETA_cdm"}

        created_spaces = {space.space for space in resources_by_kind["Instance Spaces"]}
        assert app_spaces | cfg_spaces | source_spaces <= created_spaces

    def test_create_infield_config_prefers_infield_location_config_toggles(self) -> None:
        apm_config = APMConfigResponse(
            space="APM_Config",
            external_id="my_config",
            version=1,
            created_time=0,
            last_updated_time=0,
            feature_configuration=FeatureConfiguration(
                root_location_configurations=[
                    RootLocationConfiguration(
                        external_id="loc_alpha",
                        asset_external_id="ROOT_ALPHA",
                        app_data_instance_space="app_data",
                        source_data_instance_space="source_data",
                        feature_toggles=RootLocationFeatureToggles(three_d=True, trends=True),
                    ),
                ]
            ),
        )
        legacy = InFieldLocationConfigResponse(
            space="app_data",
            external_id="legacy_alpha",
            version=1,
            created_time=0,
            last_updated_time=0,
            root_location_external_id="loc_alpha",
            feature_toggles={"threeD": False, "observations": {"isEnabled": False}},
        )

        with monkeypatch_toolkit_client() as client:
            client.migration.lookup.assets.return_value = NodeId(space="migrated", external_id="ROOT_ALPHA")
            client.infield.config.list_by_root_location.return_value = [legacy]
            creator = InfieldCDMConfigCreator(client, apm_configs=[apm_config])
            location_configs = next(
                to_create.resources
                for to_create in creator.create_resources()
                if to_create.display_name == "InField CDM Location Configs"
            )

        assert location_configs[0].resource.feature_toggles == {"threeD": False, "trends": True, "observations": False}
