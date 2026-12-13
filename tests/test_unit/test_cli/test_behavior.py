import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock, patch

import pytest
import yaml
from cognite.client.data_classes import (
    DataSet,
)
from pytest import MonkeyPatch
from rich.console import Console

from cognite_toolkit._cdf_tk import cdf_toml
from cognite_toolkit._cdf_tk.client import ToolkitClient, ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.api.groups import GroupsAPI
from cognite_toolkit._cdf_tk.client.api.lookup import LookUpGroup, PrincipalLookUpAPI
from cognite_toolkit._cdf_tk.client.api.project import ProjectAPI
from cognite_toolkit._cdf_tk.client.api.token import ToolkitTokenAPI
from cognite_toolkit._cdf_tk.client.identifiers import WorkflowVersionId
from cognite_toolkit._cdf_tk.client.resource_classes.agent import AgentResponse
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    ContainerId,
    ContainerPropertyDefinition,
    ContainerResponse,
    DataModelId,
    DataModelResponse,
    Float64Property,
    SpaceResponse,
    TextProperty,
    ViewCorePropertyResponse,
    ViewRequest,
    ViewResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling._view_property import ConstraintOrIndexState
from cognite_toolkit._cdf_tk.client.resource_classes.dataset import DataSetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function import FunctionRequest
from cognite_toolkit._cdf_tk.client.resource_classes.group import GroupRequest, GroupResponse
from cognite_toolkit._cdf_tk.client.resource_classes.location_filter import (
    LocationFilterResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.transformation import TransformationResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow import WorkflowResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_trigger import (
    ScheduleTriggerRule,
    WorkflowTriggerResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_version import (
    SubworkflowTaskParameters,
    Task,
    TransformationRef,
    TransformationTaskParameters,
    WorkflowDefinition,
    WorkflowVersionRequest,
    WorkflowVersionResponse,
)
from cognite_toolkit._cdf_tk.commands import (
    BuildV2Command,
    DeployOptions,
    DeployV2Command,
    DumpResourceCommand,
    PullV2Command,
    ValidationCommand,
)
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildParameters
from cognite_toolkit._cdf_tk.commands.dump_resource import DataModelFinder, WorkflowFinder
from cognite_toolkit._cdf_tk.constants import MODULES
from cognite_toolkit._cdf_tk.data_classes import CommandDisplay
from cognite_toolkit._cdf_tk.data_classes._insights import BuildError
from cognite_toolkit._cdf_tk.exceptions import ToolkitValueError
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.resource_ios import AgentIO, FunctionIO, LocationFilterIO, WorkflowVersionIO
from cognite_toolkit._cdf_tk.utils.file import yaml_safe_dump
from tests.constants import CDF_PROJECT, chdir
from tests.data import (
    BUILD_GROUP_WITH_UNKNOWN_ACL,
    COMPLETE_ORG_ONLY_IDENTIFIER,
    NAUGHTY_PROJECT,
    PROJECT_FOR_TEST,
    PROJECT_NO_COGNITE_MODULES,
    PROJECT_WITH_DUPLICATES,
)
from tests.test_unit.approval_client import ApprovalToolkitClient


def test_inject_custom_environmental_variables(
    build_tmp_path: Path,
    monkeypatch: MonkeyPatch,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
    buildable_modules: Path,
) -> None:
    config_yaml = yaml.safe_load((buildable_modules / "config.dev.yaml").read_text())
    config_yaml["variables"]["modules"]["cdf_common"]["dataset"] = "${MY_ENVIRONMENT_VARIABLE}"
    # Selecting the cdf_common module to be built
    config_yaml["environment"]["selected"] = ["cdf_common"]
    config_yaml["environment"]["project"] = CDF_PROJECT
    config_path = build_tmp_path.parent / "config.inject.yaml"
    config_path.write_text(yaml.safe_dump(config_yaml), encoding="utf-8")
    monkeypatch.setenv("MY_ENVIRONMENT_VARIABLE", "my_environment_variable_value")
    BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=buildable_modules,
            build_dir=build_tmp_path,
            config_yamls=[config_path],
            user_selected_modules=["cdf_common"],
        ),
    )
    DeployV2Command(silent=True, skip_tracking=True).deploy(
        user_build_dir=build_tmp_path,
        env_vars=env_vars_with_client,
        options=DeployOptions(
            cdf_project=env_vars_with_client.CDF_PROJECT,
            dry_run=False,
            drop=True,
            drop_data=False,
            include=None,
            force_update=False,
            verbose=False,
            environment_variables=env_vars_with_client.dump(),
        ),
    )

    dataset = toolkit_client_approval.created_resources_of_type(DataSetResponse)[0]
    assert dataset.external_id == "my_environment_variable_value"


def test_duplicated_modules(build_tmp_path: Path) -> None:
    with pytest.raises(ToolkitValueError, match="ambiguous selected"):
        BuildV2Command(silent=True, skip_tracking=True).build(
            parameters=BuildParameters(
                organization_dir=PROJECT_WITH_DUPLICATES,
                build_dir=build_tmp_path,
                user_selected_modules=["module1"],
            ),
        )


def test_pull_dataset(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
    buildable_modules_mutable: Path,
) -> None:
    # Loading a selected dataset to be pulled
    dataset_yaml = buildable_modules_mutable / MODULES / "cdf_common" / "data_sets" / "demo.DataSet.yaml"
    raw = yaml.safe_load(dataset_yaml.read_text().replace("{{ dataset }}", "ingestion"))
    raw.update({"id": 42, "createdTime": 0, "lastUpdatedTime": 0})
    dataset = DataSetResponse._load(raw)
    dataset.description = "New description"
    toolkit_client_approval.append(DataSetResponse, dataset)

    cmd = PullV2Command(silent=True)
    cmd.pull(
        user_selected_modules=["cdf_common"],
        organization_dir=buildable_modules_mutable,
        config_yaml=buildable_modules_mutable / "config.dev.yaml",
        dry_run=False,
        verbose=False,
        env_vars=env_vars_with_client,
    )

    reloaded_raw = yaml.safe_load(dataset_yaml.read_text().replace("{{ dataset }}", "ingestion"))
    reloaded_raw.update({"id": 42, "createdTime": 0, "lastUpdatedTime": 0, "writeProtected": False})
    reloaded = DataSet.load(reloaded_raw)
    assert reloaded.description == "New description"


def test_pull_dataset_relative_path(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
    buildable_modules_mutable: Path,
) -> None:
    # Loading a selected dataset to be pulled
    dataset_yaml = buildable_modules_mutable / MODULES / "cdf_common" / "data_sets" / "demo.DataSet.yaml"
    raw = yaml.safe_load(dataset_yaml.read_text().replace("{{ dataset }}", "ingestion"))
    raw.update({"id": 42, "createdTime": 0, "lastUpdatedTime": 0})
    dataset = DataSetResponse._load(raw)
    dataset.description = "New description"
    toolkit_client_approval.append(DataSetResponse, dataset)

    with chdir(buildable_modules_mutable):
        cmd = PullV2Command(silent=True)
        cmd.pull(
            user_selected_modules=[f"{MODULES}/cdf_common"],
            organization_dir=buildable_modules_mutable,
            config_yaml=buildable_modules_mutable / "config.dev.yaml",
            dry_run=False,
            verbose=False,
            env_vars=env_vars_with_client,
        )

    reloaded_raw = yaml.safe_load(dataset_yaml.read_text().replace("{{ dataset }}", "ingestion"))
    reloaded_raw.update({"id": 42, "createdTime": 0, "lastUpdatedTime": 0, "writeProtected": False})
    reloaded = DataSet.load(reloaded_raw)
    assert reloaded.description == "New description"


def test_pull_transformation_sql(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
    buildable_modules_mutable: Path,
) -> None:
    # Loading a selected transformation to be pulled
    transformation_yaml = (
        buildable_modules_mutable
        / "modules"
        / "cdf_pi"
        / "transformations"
        / "population"
        / "timeseries.Transformation.yaml"
    )
    source_yaml = transformation_yaml.read_text()
    transformation = _load_cdf_pi_transformation(transformation_yaml, env_vars_with_client.get_client())
    new_query = """select
  someValue as externalId,
  name as name,
  'string' as type,

from `ingestion`.`timeseries_metadata`"""
    transformation.query = new_query

    toolkit_client_approval.append(TransformationResponse, transformation)
    cmd = PullV2Command(silent=True)
    cmd.pull(
        user_selected_modules=["cdf_pi"],
        organization_dir=buildable_modules_mutable,
        config_yaml=buildable_modules_mutable / "config.dev.yaml",
        dry_run=False,
        verbose=False,
        env_vars=env_vars_with_client,
    )
    sql_file = transformation_yaml.with_suffix(".sql")
    assert sql_file.exists()
    assert sql_file.read_text() == new_query.replace("ingestion", "{{ rawSourceDatabase }}"), "SQL file was not updated"

    target_yaml = transformation_yaml.read_text()
    # Cleanup file endings.
    while target_yaml.endswith("\n"):
        target_yaml = target_yaml[:-1]
    while source_yaml.endswith("\n"):
        source_yaml = source_yaml[:-1]
    assert target_yaml == source_yaml, "Transformation file should not be updated"


def _load_cdf_pi_transformation(transformation_yaml: Path, client: ToolkitClient) -> TransformationResponse:
    variables = [
        ("dataset", "ingestion"),
        ("schemaSpace", "sp_enterprise_process_industry"),
        ("instanceSpace", "springfield_instances"),
        ("organization", "YourOrg"),
        ("timeseriesTransformationExternalId", "pi_timeseries_springfield_aveva_pi"),
        ("sourceName", "Springfield AVEVA PI"),
    ]
    raw_transformation = transformation_yaml.read_text()
    for key, value in variables:
        raw_transformation = raw_transformation.replace(f"{{{{ {key} }}}}", value)
    data = yaml.safe_load(raw_transformation)
    data["dataSetId"] = client.lookup.data_sets.id(data.pop("dataSetExternalId"))
    # Read query from the associated SQL file if not inline
    if "query" not in data:
        sql_file = transformation_yaml.with_suffix(".sql")
        if sql_file.exists():
            raw_sql = sql_file.read_text()
            for key, value in variables:
                raw_sql = raw_sql.replace(f"{{{{ {key} }}}}", value)
            data["query"] = raw_sql
    # Add required fields for TransformationResponse
    data.setdefault("id", 1)
    data.setdefault("createdTime", 1)
    data.setdefault("lastUpdatedTime", 1)
    data.setdefault("isPublic", True)
    data.setdefault("owner", "test")
    data.setdefault("ownerIsCurrentUser", True)
    data.setdefault("hasSourceOidcCredentials", False)
    data.setdefault("hasDestinationOidcCredentials", False)
    return TransformationResponse.model_validate(data)


def test_pull_workflow_trigger_with_environment_variables(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
    buildable_modules_mutable: Path,
) -> None:
    # Loading a selected workflow trigger to be pulled
    yaml_filepath = (
        buildable_modules_mutable / "modules" / "cdf_ingestion" / "workflows" / "trigger.WorkflowTrigger.yaml"
    )
    source_yaml = yaml_filepath.read_text()
    vars_replaced = source_yaml
    for key, value in [
        ("{{ workflow }}", "ingestion"),
        # These two secrets are replaced by environment variables
        # that are then replaced with the actual values.
        ("{{ ingestionClientId }}", "this-is-the-ingestion-client-id"),
        ("{{ ingestionClientSecret }}", "this-is-the-ingestion-client-secret"),
    ]:
        vars_replaced = vars_replaced.replace(key, value)
    response_dict = yaml.safe_load(vars_replaced)
    response_dict["triggerRule"]["cronExpression"] = "* 4 * * *"
    response_dict.pop("authentication", None)
    response_dict["createdTime"] = 0
    response_dict["lastUpdatedTime"] = 1
    response_dict["isPaused"] = False
    trigger = WorkflowTriggerResponse._load(response_dict)
    toolkit_client_approval.append(WorkflowTriggerResponse, trigger)

    cmd = PullV2Command(silent=True)
    cmd.pull(
        user_selected_modules=["cdf_ingestion"],
        organization_dir=buildable_modules_mutable,
        config_yaml=buildable_modules_mutable / "config.dev.yaml",
        dry_run=False,
        verbose=False,
        env_vars=env_vars_with_client,
    )
    reloaded = yaml_filepath.read_text()
    assert "cronExpression: '* 4 * * *'" in reloaded, "Workflow trigger was not updated"
    assert "clientId: {{ ingestionClientId }}" in reloaded, "Environment variables were not replaced"
    assert "clientSecret: {{ ingestionClientSecret }}" in reloaded, "Environment variables were not replaced"


def test_pull_group(
    default_config_dev_yaml: str,
    env_vars_with_client: EnvironmentVariables,
    toolkit_client_approval: ApprovalToolkitClient,
    tmp_path: Path,
) -> None:
    org_dir = tmp_path / "my-org"

    local_file = """name: my_group"""
    local_path = org_dir / "modules" / "my-module" / "auth" / "my_group.Group.yaml"
    local_path.parent.mkdir(parents=True)
    local_path.write_text(local_file)
    (org_dir / "config.dev.yaml").write_text(default_config_dev_yaml, encoding="utf-8")

    cdf_group = GroupResponse(
        name="my_group",
        source_id="123-456",
        capabilities=[
            {"assetsAcl": {"actions": ["READ"], "scope": {"all": {}}}},
            {"timeSeriesAcl": {"actions": ["READ"], "scope": {"all": {}}}},
            {"eventsAcl": {"actions": ["READ"], "scope": {"all": {}}}},
        ],
        id=123,
        is_deleted=False,
    )
    toolkit_client_approval.append(GroupResponse, cdf_group)

    cmd = PullV2Command(skip_tracking=True, silent=True)
    cmd.pull(
        user_selected_modules=["my-module"],
        organization_dir=org_dir,
        config_yaml=org_dir / "config.dev.yaml",
        dry_run=False,
        verbose=False,
        env_vars=env_vars_with_client,
    )

    reloaded = GroupRequest._load(yaml.safe_load(local_path.read_text()))

    assert reloaded.dump() == cdf_group.as_request_resource().dump()


def test_pull_with_unresolved_variable_raises_before_calling_cdf(
    default_config_dev_yaml: str,
    env_vars_with_client: EnvironmentVariables,
    toolkit_client_approval: ApprovalToolkitClient,
    tmp_path: Path,
) -> None:
    org_dir = tmp_path / "my-org"
    local_path = org_dir / "modules" / "my-module" / "data_modeling" / "my_model.DataModel.yaml"
    local_path.parent.mkdir(parents=True)
    # The variable 'space' is not defined in config.dev.yaml, so it stays unresolved after build.
    local_path.write_text("space: '{{space}}'\nexternalId: MyModel\nversion: v1\n")
    (org_dir / "config.dev.yaml").write_text(default_config_dev_yaml, encoding="utf-8")

    client = env_vars_with_client.get_client()
    with patch.object(client.data_models, "retrieve") as retrieve:
        with pytest.raises(ToolkitValueError, match=r"my_model\.DataModel\.yaml\[\/link\]: \{\{ space \}\}"):
            PullV2Command(skip_tracking=True, silent=True).pull(
                user_selected_modules=["my-module"],
                organization_dir=org_dir,
                config_yaml=org_dir / "config.dev.yaml",
                dry_run=False,
                verbose=False,
                env_vars=env_vars_with_client,
            )

    # CDF rejects identifiers such as '{{space}}' with a 400 (Space must match regex), so pull must not send them.
    retrieve.assert_not_called()


@pytest.mark.skipif(not Flags.CATALOG_DATASET.is_enabled(), reason="CATALOG_DATA not enabled")
def test_pull_catalog_data_set(
    default_config_dev_yaml: str,
    env_vars_with_client: EnvironmentVariables,
    toolkit_client_approval: ApprovalToolkitClient,
    tmp_path: Path,
) -> None:
    org_dir = tmp_path / "my-org"
    local_file = """externalId: my_catalog
name: My catalog
description: Original description
writeProtected: false
rawTables:
- databaseName: src_db
  tableName: src_tbl
archived: false
consoleGoverned: false
consoleOwners:
- name: Alice
  email: alice@example.com
"""
    local_path = org_dir / "modules" / "my-module" / "data_sets" / "my_catalog.CatalogDataSet.yaml"
    local_path.parent.mkdir(parents=True)
    local_path.write_text(local_file)
    (org_dir / "config.dev.yaml").write_text(default_config_dev_yaml, encoding="utf-8")

    toolkit_client_approval.append(
        DataSetResponse,
        DataSetResponse(
            external_id="my_catalog",
            name="My catalog",
            description="Updated description",
            write_protected=False,
            metadata={
                "rawTables": json.dumps([{"databaseName": "src_db", "tableName": "updated_tbl"}]),
                "archived": json.dumps(True),
                "consoleGoverned": json.dumps(True),
                "consoleOwners": json.dumps([{"name": "Bob", "email": "bob@example.com"}]),
            },
            id=42,
            created_time=1,
            last_updated_time=2,
        ),
    )

    PullV2Command(skip_tracking=True, silent=True).pull(
        user_selected_modules=["my-module"],
        organization_dir=org_dir,
        config_yaml=org_dir / "config.dev.yaml",
        dry_run=False,
        verbose=False,
        env_vars=env_vars_with_client,
    )

    assert yaml.safe_load(local_path.read_text()) == {
        "externalId": "my_catalog",
        "name": "My catalog",
        "description": "Updated description",
        "writeProtected": False,
        "rawTables": [{"databaseName": "src_db", "tableName": "updated_tbl"}],
        "archived": True,
        "consoleGoverned": True,
        "consoleOwners": [{"name": "Bob", "email": "bob@example.com"}],
    }


def test_dump_datamodel(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
) -> None:
    # Create a datamodel and append it to the approval client
    container_ref = ContainerId(space="my_space", external_id="my_container")
    space = SpaceResponse(space="my_space", is_global=False, last_updated_time=0, created_time=0)
    container = ContainerResponse(
        space="my_space",
        external_id="my_container",
        properties={
            "prop1": ContainerPropertyDefinition(type=TextProperty()),
            "prop2": ContainerPropertyDefinition(type=Float64Property()),
        },
        is_global=False,
        last_updated_time=0,
        created_time=0,
        used_for="node",
    )
    parent_view = ViewResponse(
        space="my_space",
        external_id="parent_view",
        version="1",
        properties={
            "prop2": ViewCorePropertyResponse(
                container=container_ref,
                container_property_identifier="prop2",
                type=Float64Property(),
                nullable=True,
                auto_increment=False,
                immutable=False,
                constraint_state=ConstraintOrIndexState(),
            )
        },
        last_updated_time=0,
        created_time=0,
        writable=True,
        queryable=True,
        used_for="node",
        is_global=False,
        mapped_containers=[container_ref],
    )

    view = ViewResponse(
        space="my_space",
        external_id="my_view",
        version="1",
        properties={
            "prop1": ViewCorePropertyResponse(
                container=container_ref,
                container_property_identifier="prop1",
                type=TextProperty(),
                nullable=True,
                auto_increment=False,
                immutable=False,
                constraint_state=ConstraintOrIndexState(),
            ),
        },
        last_updated_time=0,
        created_time=0,
        implements=[parent_view.as_id()],
        writable=True,
        queryable=True,
        used_for="node",
        is_global=False,
        mapped_containers=[container_ref],
    )
    data_model = DataModelResponse(
        space="my_space",
        external_id="my_data_model",
        version="1",
        views=[view.as_id(), parent_view.as_id()],
        created_time=0,
        last_updated_time=0,
        is_global=False,
    )
    toolkit_client_approval.append(SpaceResponse, space)
    toolkit_client_approval.append(ContainerResponse, container)
    toolkit_client_approval.append(DataModelResponse, data_model)
    toolkit_client_approval.append(ViewResponse, [parent_view, view])
    cmd = DumpResourceCommand(silent=True)
    cmd.dump_to_yamls(
        DataModelFinder(
            env_vars_with_client.get_client(),
            DataModelId(space="my_space", external_id="my_data_model", version="1"),
        ),
        clean=True,
        output_dir=build_tmp_path,
        verbose=False,
    )

    assert len(list(build_tmp_path.glob("**/*.DataModel.yaml"))) == 1
    assert len(list(build_tmp_path.glob("**/*.Container.yaml"))) == 1
    assert len(list(build_tmp_path.glob("**/*.Space.yaml"))) == 1
    view_files = list(build_tmp_path.glob("**/*.View.yaml"))
    assert len(view_files) == 2
    loaded_views = [ViewRequest.model_validate(yaml.safe_load(f.read_text())) for f in view_files]
    child_loaded = next(v for v in loaded_views if v.external_id == "my_view")
    implements = child_loaded.implements
    assert implements is not None
    assert implements[0] == parent_view.as_id()
    # The parent property should have been removed from the child view.
    properties = child_loaded.properties
    assert properties is not None
    assert len(properties) == 1


def test_dump_datamodel_skip_global(
    tmp_path: Path, toolkit_client_approval: ApprovalToolkitClient, env_vars_with_client: EnvironmentVariables
) -> None:
    output_dir = tmp_path / "tmp_dump"
    local_space = SpaceResponse(space="my_space", is_global=False, last_updated_time=0, created_time=0)
    global_space = SpaceResponse(space="cdf_cdm", is_global=True, last_updated_time=0, created_time=0)
    toolkit_client_approval.append(SpaceResponse, [local_space, global_space])
    local_container_ref = ContainerId(space=local_space.space, external_id="MyAsset")
    local_container = ContainerResponse(
        space=local_space.space,
        external_id="MyAsset",
        properties={},
        is_global=False,
        last_updated_time=0,
        created_time=0,
        used_for="node",
    )
    global_container_ref = ContainerId(space=global_space.space, external_id="CogniteAsset")
    global_container = ContainerResponse(
        space=global_space.space,
        external_id="CogniteAsset",
        properties={},
        is_global=True,
        last_updated_time=0,
        created_time=0,
        used_for="node",
    )
    toolkit_client_approval.append(ContainerResponse, [local_container, global_container])
    local_view = ViewResponse(
        space=local_space.space,
        external_id="my_view",
        version="1",
        properties={
            "prop1": ViewCorePropertyResponse(
                container=local_container_ref,
                container_property_identifier="prop1",
                type=TextProperty(),
                nullable=True,
                immutable=False,
                auto_increment=False,
                constraint_state=ConstraintOrIndexState(),
            ),
        },
        mapped_containers=[local_container_ref],
        last_updated_time=1,
        created_time=1,
        writable=True,
        queryable=True,
        used_for="node",
        is_global=False,
    )
    global_view = ViewResponse(
        space=global_space.space,
        external_id="global_view",
        version="1",
        properties={
            "prop1": ViewCorePropertyResponse(
                container=global_container_ref,
                container_property_identifier="prop1",
                type=TextProperty(),
                nullable=True,
                immutable=False,
                auto_increment=False,
                constraint_state=ConstraintOrIndexState(),
            ),
        },
        mapped_containers=[global_container_ref],
        last_updated_time=1,
        created_time=1,
        writable=True,
        queryable=True,
        used_for="node",
        is_global=True,
    )
    toolkit_client_approval.append(ViewResponse, [local_view, global_view])
    data_model = DataModelResponse(
        space=local_space.space,
        external_id="my_data_model",
        version="1",
        views=[local_view.as_id(), global_view.as_id()],
        is_global=False,
        last_updated_time=0,
        created_time=0,
    )
    toolkit_client_approval.append(DataModelResponse, data_model)

    cmd = DumpResourceCommand(silent=True, skip_tracking=True)
    cmd.dump_to_yamls(
        finder=DataModelFinder(
            env_vars_with_client.get_client(),
            DataModelId(space="my_space", external_id="my_data_model", version="1"),
            include_global=False,
        ),
        clean=True,
        output_dir=output_dir,
        verbose=False,
    )

    assert len(list(output_dir.glob("**/*.DataModel.yaml"))) == 1
    assert len(list(output_dir.glob("**/*.Container.yaml"))) == 1
    assert len(list(output_dir.glob("**/*.Space.yaml"))) == 1
    assert len(list(output_dir.glob("**/*.View.yaml"))) == 1


def test_build_custom_project(
    build_tmp_path: Path,
) -> None:
    expected_resources = {
        "data_modeling",
        "data_sets",
        "extraction_pipelines",
        "transformations",
    }
    BuildV2Command(silent=True, skip_tracking=True).build(
        parameters=BuildParameters(
            organization_dir=PROJECT_NO_COGNITE_MODULES,
            build_dir=build_tmp_path,
            config_yamls=[PROJECT_NO_COGNITE_MODULES / "config.dev.yaml"],
        ),
    )

    actual_resources = {path.name for path in build_tmp_path.iterdir() if path.is_dir()}

    missing_resources = expected_resources - actual_resources
    assert not missing_resources, f"Missing resources: {missing_resources}"

    extra_resources = actual_resources - expected_resources
    assert not extra_resources, f"Extra resources: {extra_resources}"


def test_build_project_selecting_parent_path(
    build_tmp_path: Path,
) -> None:
    expected_resources = {"auth", "data_modeling", "files", "transformations", "data_sets"}
    BuildV2Command(silent=True, skip_tracking=True).build(
        parameters=BuildParameters(
            organization_dir=PROJECT_FOR_TEST,
            build_dir=build_tmp_path,
            config_yamls=[PROJECT_FOR_TEST / "config.dev.yaml"],
        ),
    )

    actual_resources = {path.name for path in build_tmp_path.iterdir() if path.is_dir()}

    missing_resources = expected_resources - actual_resources
    assert not missing_resources, f"Missing resources: {missing_resources}"

    extra_resources = actual_resources - expected_resources
    assert not extra_resources, f"Extra resources: {extra_resources}"


def test_deploy_group_with_unknown_acl(
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
) -> None:
    DeployV2Command(silent=True, skip_tracking=True).deploy(
        user_build_dir=BUILD_GROUP_WITH_UNKNOWN_ACL,
        env_vars=env_vars_with_client,
        options=DeployOptions(
            cdf_project=env_vars_with_client.CDF_PROJECT,
            dry_run=False,
            drop=False,
            drop_data=False,
            include=None,
            force_update=False,
            verbose=False,
            environment_variables=env_vars_with_client.dump(),
        ),
    )

    groups = toolkit_client_approval.created_resources["GroupResponse"]
    assert len(groups) == 1
    group = cast(GroupRequest, groups[0])
    assert group.name == "my_group_with_unknown_acl"
    capabilities = group.capabilities
    assert capabilities is not None
    assert len(capabilities) == 1
    assert capabilities[0].dump() == {
        "someUnknownAcl": {
            "actions": ["UTTERLY_UNKNOWN"],
            "scope": {"unknownScope": {"with": ["some", {"strange": "structure"}]}},
        }
    }


def test_build_project_with_only_top_level_variables(
    build_tmp_path: Path,
) -> None:
    BuildV2Command(silent=True, skip_tracking=True).build(
        parameters=BuildParameters(
            organization_dir=PROJECT_NO_COGNITE_MODULES,
            build_dir=build_tmp_path,
            config_yamls=[PROJECT_NO_COGNITE_MODULES / "config.top_level_variables.yaml"],
        ),
    )

    assert build_tmp_path.exists()


def test_dump_workflow(
    tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
) -> None:
    # Simulate Workflow, WorkflowVersion, and WorkflowTrigger in CDF.
    toolkit_client_approval.append(
        WorkflowResponse,
        WorkflowResponse(external_id="myWorkflow", created_time=0, last_updated_time=1),
    )
    toolkit_client_approval.append(
        WorkflowVersionResponse,
        WorkflowVersionResponse(
            workflow_external_id="myWorkflow",
            version="v1",
            workflow_definition=WorkflowDefinition(
                # We are testing that the dump fetches the workflow version, not the actual content of the workflow.
                tasks=[],
            ),
            created_time=0,
            last_updated_time=1,
        ),
    )
    toolkit_client_approval.append(
        WorkflowTriggerResponse,
        WorkflowTriggerResponse(
            external_id="myTrigger",
            trigger_rule=ScheduleTriggerRule(cron_expression="* * * * *"),
            workflow_external_id="myWorkflow",
            workflow_version="v1",
            created_time=0,
            last_updated_time=1,
            is_paused=False,
        ),
    )

    output_dir = tmp_path / "tmp_dump"
    cmd = DumpResourceCommand(silent=True)
    cmd.dump_to_yamls(
        WorkflowFinder(
            env_vars_with_client.get_client(),
            (WorkflowVersionId(workflow_external_id="myWorkflow", version="v1"),),
        ),
        output_dir=output_dir,
        clean=True,
        verbose=False,
    )

    assert len(list(output_dir.glob("**/*.Workflow.yaml"))) == 1
    assert len(list(output_dir.glob("**/*.WorkflowTrigger.yaml"))) == 1
    assert len(list(output_dir.glob("**/*.WorkflowVersion.yaml"))) == 1


def test_build_deploy_location_filter_with_same_filename_in_different_modules(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
) -> None:
    BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=NAUGHTY_PROJECT,
            build_dir=build_tmp_path,
            config_yamls=None,
            user_selected_modules=["modules/multi_locations"],
        ),
    )

    DeployV2Command(silent=True, skip_tracking=True).deploy(
        user_build_dir=build_tmp_path,
        env_vars=env_vars_with_client,
        options=DeployOptions(
            cdf_project=env_vars_with_client.CDF_PROJECT,
            dry_run=False,
            drop=False,
            drop_data=False,
            include=None,
            force_update=False,
            verbose=False,
            environment_variables=env_vars_with_client.dump(),
        ),
    )

    locations = toolkit_client_approval.created_resources_of_type(LocationFilterResponse)

    assert len(locations) == 2


@pytest.mark.skipif(sys.platform != "win32", reason="The encoding issue is only present on Windows")
@pytest.mark.parametrize("encoding", ["utf-8", "cp1252"])
def test_build_deploy_keep_special_characters(
    encoding: str,
    tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
    monkeypatch,
) -> None:
    build_dir = tmp_path / "build"
    build_dir.mkdir(parents=True, exist_ok=True)
    expected_query = "SELECT * FROM my_éñcüd€d£d_table WHERE column = 'value'"

    my_cdf_toml = cdf_toml.CDFToml.load_module_context(use_singleton=False)
    my_cdf_toml.cdf.file_encoding = encoding
    monkeypatch.setattr(cdf_toml, "_CDF_TOML", my_cdf_toml)
    BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=NAUGHTY_PROJECT,
            build_dir=build_dir,
            config_yamls=None,
            user_selected_modules=["encoding_issue"],
        ),
    )

    DeployV2Command(silent=True, skip_tracking=True).deploy(
        user_build_dir=build_dir,
        env_vars=env_vars_with_client,
        options=DeployOptions(
            cdf_project=env_vars_with_client.CDF_PROJECT,
            dry_run=False,
            drop=False,
            drop_data=False,
            include=None,
            force_update=False,
            verbose=False,
            environment_variables=env_vars_with_client.dump(),
        ),
    )

    transformations = toolkit_client_approval.created_resources_of_type(TransformationResponse)

    assert len(transformations) == 2
    transformation = next(t for t in transformations if t.external_id.endswith(encoding))
    assert transformation.query == expected_query


def test_location_filter_deployment_order(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
) -> None:
    child = """externalId: child
name: Child Location Filter
parentExternalId: parent
dataModels:
  - externalId: CogniteProcessIndustries
    space: cdf_idm
    version: v1
instanceSpaces:
  - instance-space-secondary
dataModelingType: DATA_MODELING_ONLY
"""
    parent = """externalId: parent
name: Parent Location Filter
dataModels:
  - externalId: CogniteCore
    space: cdf_cdm
    version: v1
instanceSpaces:
  - instance-space-main
dataModelingType: DATA_MODELING_ONLY
"""
    org = build_tmp_path.parent / "org"
    resource_folder_child = org / MODULES / "my_first" / LocationFilterIO.folder_name
    resource_folder_parent = org / MODULES / "my_second" / LocationFilterIO.folder_name
    # Default behavior of Toolkit is to respect the order of the files, however, this tests ensures
    # that Toolkit does a topological sort of the location filter before deploying them.
    child_file = resource_folder_child / f"1.child.{LocationFilterIO.kind}.yaml"
    parent_file = resource_folder_parent / f"2.parent.{LocationFilterIO.kind}.yaml"
    child_file.parent.mkdir(parents=True, exist_ok=True)
    child_file.write_text(child, encoding="utf-8")
    parent_file.parent.mkdir(parents=True, exist_ok=True)
    parent_file.write_text(parent, encoding="utf-8")

    BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=org,
            build_dir=build_tmp_path,
            config_yamls=None,
            user_selected_modules=["my_first", "my_second"],
        ),
    )

    DeployV2Command(silent=True, skip_tracking=True).deploy(
        user_build_dir=build_tmp_path,
        env_vars=env_vars_with_client,
        options=DeployOptions(
            cdf_project=env_vars_with_client.CDF_PROJECT,
            dry_run=False,
            drop=False,
            drop_data=False,
            include=None,
            force_update=False,
            verbose=False,
            environment_variables=env_vars_with_client.dump(),
        ),
    )

    # Verify that the workflow was created in the correct order, parent before child.
    filters = toolkit_client_approval.created_resources_of_type(LocationFilterResponse)
    assert len(filters) == 2
    assert [loc_filter.external_id for loc_filter in filters] == ["parent", "child"]


def test_build_project_with_only_identifiers(
    env_vars_with_client: EnvironmentVariables,
) -> None:
    """In the cdf modules pull command, we have to be able to build a project that only has identifiers
    without raising any errors.
    """
    cmd = PullV2Command(silent=True, skip_tracking=True)
    cmd.pull(
        user_selected_modules=None,
        env_vars=env_vars_with_client,
        organization_dir=COMPLETE_ORG_ONLY_IDENTIFIER,
        config_yaml=COMPLETE_ORG_ONLY_IDENTIFIER / "config.dev.yaml",
        dry_run=True,
        verbose=False,
    )


def test_workflow_deployment_order(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
) -> None:
    subworkflow = WorkflowVersionRequest(
        workflow_external_id="mySubWorkflow",
        version="v1",
        workflow_definition=WorkflowDefinition(
            tasks=[
                Task(
                    external_id="task1",
                    type="transformation",
                    parameters=TransformationTaskParameters(
                        transformation=TransformationRef(external_id="someTransformation"),
                    ),
                )
            ],
        ),
    )
    main_workflow = WorkflowVersionRequest(
        workflow_external_id="myWorkflow",
        version="v1",
        workflow_definition=WorkflowDefinition(
            tasks=[
                Task(
                    external_id="subworkflowTask",
                    type="subworkflow",
                    parameters=SubworkflowTaskParameters(
                        subworkflow=WorkflowVersionId(
                            workflow_external_id=subworkflow.workflow_external_id,
                            version=subworkflow.version,
                        ),
                    ),
                ),
            ],
        ),
    )
    org = build_tmp_path.parent / "org"
    resource_folder = org / MODULES / "my_workflow_module" / WorkflowVersionIO.folder_name
    # Default behavior of Toolkit is to respect the order of the files, however, this tests ensures
    # that Toolkit does a topological sort of the workflows before deploying them.
    main_workflow_file = resource_folder / f"1.{main_workflow.workflow_external_id}.{WorkflowVersionIO.kind}.yaml"
    subworkflow_file = resource_folder / f"2.{subworkflow.workflow_external_id}.{WorkflowVersionIO.kind}.yaml"
    main_workflow_file.parent.mkdir(parents=True, exist_ok=True)
    main_workflow_file.write_text(yaml_safe_dump(main_workflow.dump()), encoding="utf-8")
    subworkflow_file.write_text(yaml_safe_dump(subworkflow.dump()), encoding="utf-8")

    BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=org,
            build_dir=build_tmp_path,
            config_yamls=None,
            user_selected_modules=["my_workflow_module"],
        ),
    )

    DeployV2Command(silent=True, skip_tracking=True).deploy(
        user_build_dir=build_tmp_path,
        env_vars=env_vars_with_client,
        options=DeployOptions(
            cdf_project=env_vars_with_client.CDF_PROJECT,
            dry_run=False,
            drop=False,
            drop_data=False,
            include=None,
            force_update=False,
            verbose=False,
            environment_variables=env_vars_with_client.dump(),
        ),
    )

    # Verify that the workflow was created in the correct order, subworkflow before main.
    # Note: Resources are stored under the response type name but contain request objects
    workflows = toolkit_client_approval.created_resources_of_type(WorkflowVersionResponse)
    assert len(workflows) == 2
    assert [workflow.workflow_external_id for workflow in workflows] == [
        subworkflow.workflow_external_id,
        main_workflow.workflow_external_id,
    ]


def test_agent_deployment_order(
    build_tmp_path: Path,
    toolkit_client_approval: ApprovalToolkitClient,
    env_vars_with_client: EnvironmentVariables,
) -> None:
    # Skip the agent runtime/capability consistency checks, which require a real service availability response.
    toolkit_client_approval.mock_client.agents.service_availability.return_value = None
    supervisor = """externalId: supervisor
name: Supervisor
runtimeVersion: "1.3.0"
subagents:
  - agentExternalId: weather-specialist
"""
    subagent = """externalId: weather-specialist
name: Weather Specialist
runtimeVersion: "1.3.0"
"""
    org = build_tmp_path.parent / "org"
    resource_folder = org / MODULES / "my_agent_module" / AgentIO.folder_name
    # Default behavior of Toolkit is to respect the order of the files, however, this tests ensures
    # that Toolkit does a topological sort of the agents before deploying them.
    supervisor_file = resource_folder / f"1.supervisor.{AgentIO.kind}.yaml"
    subagent_file = resource_folder / f"2.weather-specialist.{AgentIO.kind}.yaml"
    supervisor_file.parent.mkdir(parents=True, exist_ok=True)
    supervisor_file.write_text(supervisor, encoding="utf-8")
    subagent_file.write_text(subagent, encoding="utf-8")

    BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=org,
            build_dir=build_tmp_path,
            config_yamls=None,
            user_selected_modules=["my_agent_module"],
        ),
    )

    DeployV2Command(silent=True, skip_tracking=True).deploy(
        user_build_dir=build_tmp_path,
        env_vars=env_vars_with_client,
        options=DeployOptions(
            cdf_project=env_vars_with_client.CDF_PROJECT,
            dry_run=False,
            drop=False,
            drop_data=False,
            include=None,
            force_update=False,
            verbose=False,
            environment_variables=env_vars_with_client.dump(),
        ),
    )

    # Verify that the agents were created in the correct order, subagent before the supervisor referencing it.
    agents = toolkit_client_approval.created_resources_of_type(AgentResponse)
    assert len(agents) == 2
    assert [agent.external_id for agent in agents] == ["weather-specialist", "supervisor"]


def test_warning_missing_dependency(
    default_config_dev_yaml: str,
    env_vars_with_client: EnvironmentVariables,
    tmp_path: Path,
) -> None:
    group_yaml = """name: scoped_group
sourceId: '1234567890123456789'
metadata:
  origin: cognite-toolkit
capabilities:
- dataModelsAcl:
    actions:
    - READ
    scope:
      spaceIdScope:
        spaceIds:
        - my_non_existent_space
"""

    my_org = tmp_path / "my_org"
    yaml_filepath = my_org / "modules" / "my_module" / "auth" / "scoped_group.Group.yaml"
    yaml_filepath.parent.mkdir(parents=True, exist_ok=True)
    yaml_filepath.write_text(group_yaml, encoding="utf-8")

    (my_org / "config.dev.yaml").write_text(default_config_dev_yaml, encoding="utf-8")

    folder = BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=my_org,
            build_dir=tmp_path / "build",
            config_yamls=[my_org / "config.dev.yaml"],
        ),
    )
    validation_result = ValidationCommand(silent=True, skip_tracking=True).validate(
        [resource for module in folder.built_modules for resource in module.resources],
        [],
        None,
        env_vars_with_client.get_client(),
        display=CommandDisplay(header=False, results=False),
    )

    insights = [insight for insight in validation_result.insights if insight.code == "MISSING-REFERENCED-RESOURCE"]
    assert len(insights) == 1
    insight = insights[0]
    assert isinstance(insight, BuildError)
    assert insight.message.startswith("The space 'my_non_existent_space' does not exist locally or in CDF.")
    assert insight.source_file == yaml_filepath
    assert (insight.line, insight.column) == (12, 11)


def test_build_config_and_env_mismatch(tmp_path: Path) -> None:
    """Test that a mismatch between config and environment variables is detected."""
    config_yaml = """
environment:
  name: dev
  project: projectA
  selected:
  - modules/
"""
    config_path = tmp_path / "config.dev.yaml"
    config_path.write_text(config_yaml, encoding="utf-8")
    workflow_file = tmp_path / MODULES / "my_module" / "workflows" / "my_workflow.Workflow.yaml"
    workflow_file.parent.mkdir(parents=True, exist_ok=True)
    workflow_file.write_text("externalId: myWorkflow\n")

    with patch.dict(os.environ, {"CDF_PROJECT": "projectB"}), pytest.raises(ToolkitValueError) as exc_info:
        BuildV2Command(silent=True, skip_tracking=True).build(
            client=None,
            parameters=BuildParameters(
                organization_dir=tmp_path, build_dir=tmp_path / "build", config_yamls=[config_path]
            ),
        )
    assert str(exc_info.value).startswith("Environment variable CDF_PROJECT is set to 'projectB'")
    assert "projectA" in str(exc_info.value)


def test_unresolved_variable_does_not_cause_unknown_reference(
    default_config_dev_yaml: str,
    env_vars_with_client: EnvironmentVariables,
    tmp_path: Path,
) -> None:
    group_yaml = """name: scoped_group
sourceId: '1234567890123456789'
capabilities:
- dataModelsAcl:
    actions:
    - READ
    scope:
      spaceIdScope:
        spaceIds:
        - '{{ my_unresolved_space }}'
"""

    my_org = tmp_path / "my_org"
    yaml_filepath = my_org / "modules" / "my_module" / "auth" / "scoped_group.Group.yaml"
    yaml_filepath.parent.mkdir(parents=True, exist_ok=True)
    yaml_filepath.write_text(group_yaml, encoding="utf-8")
    (my_org / "config.dev.yaml").write_text(default_config_dev_yaml, encoding="utf-8")

    folder = BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=my_org,
            build_dir=tmp_path / "build",
            config_yamls=[my_org / "config.dev.yaml"],
        ),
    )
    codes = {insight.code for insight in folder.module_insights}
    assert "UNRESOLVED-VARIABLE" in codes
    assert "MISSING-REFERENCED-RESOURCE" not in codes


def test_warning_missing_dependency_with_unknown_capability(
    default_config_dev_yaml: str,
    env_vars_with_client: EnvironmentVariables,
    tmp_path: Path,
) -> None:
    """A group with an unrecognised capability name must still have its space references checked.

    When GroupYAML contains an unknown capability name, ``UnknownCapability`` wraps it so
    that model validation still succeeds (``validated`` is set).  ``get_dependencies`` skips
    ``UnknownCapability`` instances, but the valid siblings (e.g. ``dataModelsAcl`` with a
    ``spaceIdScope``) are still processed — so a missing space is caught and an
    MISSING-REFERENCED-RESOURCE insight is emitted.  An UNRECOGNIZED-VALUE is also produced via
    ``get_build_warnings()`` to tell the user about the unrecognised capability.
    """
    group_yaml = """name: scoped_group_unknown_cap
sourceId: '1234567890123456789'
metadata:
  origin: cognite-toolkit
capabilities:
- dataModelsAcl:
    actions:
    - READ
    scope:
      spaceIdScope:
        spaceIds:
        - my_non_existent_space
- notAValidCapabilityAcl:
    actions:
    - READ
    scope:
      spaceIdScope:
        spaceIds:
        - my_non_existent_space
"""

    my_org = tmp_path / "my_org"
    yaml_filepath = my_org / "modules" / "my_module" / "auth" / "scoped_group_unk.Group.yaml"
    yaml_filepath.parent.mkdir(parents=True, exist_ok=True)
    yaml_filepath.write_text(group_yaml, encoding="utf-8")

    (my_org / "config.dev.yaml").write_text(default_config_dev_yaml, encoding="utf-8")

    folder = BuildV2Command(silent=True, skip_tracking=True).build(
        client=env_vars_with_client.get_client(),
        parameters=BuildParameters(
            organization_dir=my_org,
            build_dir=tmp_path / "build",
            config_yamls=[my_org / "config.dev.yaml"],
        ),
    )

    # The unknown capability should produce an UNRECOGNIZED-VALUE (not an error — the YAML
    # is still valid from the build perspective; CDF may or may not accept it at deploy time).
    syntax_warnings = [i for i in folder.module_insights if i.code == "UNRECOGNIZED-VALUE"]
    assert len(syntax_warnings) >= 1, "Expected an UNRECOGNIZED-VALUE for the unknown capability"

    validation_result = ValidationCommand(silent=True, skip_tracking=True).validate(
        [resource for module in folder.built_modules for resource in module.resources],
        [],
        None,
        env_vars_with_client.get_client(),
        display=CommandDisplay(header=False, results=False),
    )
    # The space reference in the VALID sibling capability must still be checked against CDF.
    unknown_refs = [i for i in validation_result.insights if i.code == "MISSING-REFERENCED-RESOURCE"]
    assert len(unknown_refs) == 1, (
        "Expected MISSING-REFERENCED-RESOURCE for 'my_non_existent_space' even when group has an unknown capability"
    )
    assert "my_non_existent_space" in unknown_refs[0].message


def test_built_function_as_request_injects_environment_variables(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    function_yaml = """name: my_function
externalId: my_function
space: my_space
secrets:
  my-secret: ${MY_SECRET}
"""
    my_org = tmp_path / "my_org"
    function_dir = my_org / MODULES / "my_module" / "functions"
    (function_dir / "my_function").mkdir(parents=True)
    (function_dir / "my_function" / "handler.py").write_text("def handle(client, data):\n    return {}\n")
    (function_dir / "my_function.Function.yaml").write_text(function_yaml, encoding="utf-8")
    monkeypatch.setenv("MY_SECRET", "super-secret")

    folder = BuildV2Command(silent=True, skip_tracking=True).build(
        client=None,
        parameters=BuildParameters(
            organization_dir=my_org, build_dir=tmp_path / "build", user_selected_modules=[f"{MODULES}/"]
        ),
    )
    resources = [resource for module in folder.built_modules for resource in module.resources]
    assert len(resources) == 1
    crud = FunctionIO(cast(ToolkitClient, SimpleNamespace(console=None)))

    request = resources[0].as_request(crud, is_dry_run=True).request

    assert isinstance(request, FunctionRequest)
    assert request.secrets == {"my-secret": "super-secret"}


@pytest.mark.skipif(not Flags.CDF_GROUP_EMAILS.is_enabled(), reason="CDF_GROUP_EMAILS feature flag is not enabled")
def test_build_deploy_cdf_group_with_member_emails(tmp_path: Path) -> None:
    """Test that a group with member emails can be built and deployed successfully."""
    group_yaml = """name: group_with_emails
members:
- 1230398
- type: user
  email: bob@example.com
- type: service-account
  externalId: service-account-1
"""

    my_org = tmp_path / "my_org"
    yaml_filepath = my_org / "modules" / "my_module" / "auth" / "group_with_emails.Group.yaml"
    yaml_filepath.parent.mkdir(parents=True, exist_ok=True)
    yaml_filepath.write_text(group_yaml, encoding="utf-8")

    # Mock client
    def lookup_user(email: str, warn: bool = True) -> str | None:
        return {"bob@example.com": "123"}.get(email)

    def lookup_service_account(external_id: str, warn: bool = True) -> str | None:
        return {"service-account-1": "456"}.get(external_id)

    client = MagicMock(spec=ToolkitClient)
    client.console = Console()
    client.config = MagicMock(spec=ToolkitClientConfig)
    client.config.project = CDF_PROJECT
    client.config.is_sandbox = False
    client.project = MagicMock(spec=ProjectAPI)
    client.lookup = MagicMock(spec=LookUpGroup)
    # Instance attributes set in LookUpGroup.__init__ are not part of the class spec, so set them explicitly.
    for lookup_name in [
        "data_sets",
        "extraction_pipelines",
        "location_filters",
        "security_categories",
        "time_series",
        "assets",
    ]:
        setattr(client.lookup, lookup_name, MagicMock())
    client.lookup.principals = MagicMock(spec=PrincipalLookUpAPI)
    client.lookup.principals.user_id.side_effect = lookup_user
    client.lookup.principals.service_account_id.side_effect = lookup_service_account
    client.groups = MagicMock(spec=GroupsAPI)
    client.groups.list.return_value = []
    client.token = MagicMock(spec=ToolkitTokenAPI)
    client.token.verify_acls.return_value = []
    client.groups.create.return_value = [
        GroupResponse(name="group_with_emails", members=["1230398", "123", "456"], id=1, is_deleted=False)
    ]

    # Build the project
    build_dir = tmp_path / "build"
    BuildV2Command(silent=True, skip_tracking=True).build(
        client=client,
        parameters=BuildParameters(organization_dir=my_org, build_dir=build_dir, user_selected_modules=["modules/"]),
    )

    # Deploy the project
    DeployV2Command(silent=True, skip_tracking=True).deploy(
        user_build_dir=build_dir,
        env_vars=None,
        client=client,
        options=DeployOptions(
            cdf_project=CDF_PROJECT,
            dry_run=False,
            drop=False,
            drop_data=False,
            include=None,
            force_update=False,
            verbose=False,
            environment_variables=None,
        ),
    )

    assert client.groups.create.call_count == 1
    created_groups = client.groups.create.call_args.args[0]
    assert len(created_groups) == 1
    assert created_groups[0].dump() == {"name": "group_with_emails", "members": ["1230398", "123", "456"]}
