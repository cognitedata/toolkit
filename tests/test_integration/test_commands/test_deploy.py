import os
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from cognite.client import data_modeling as dm
from rich import print

from cognite_toolkit._cdf_tk.commands import (
    BuildV2Command,
    DeployOptions,
    DeployV2Command,
)
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildParameters
from cognite_toolkit._cdf_tk.resource_ios import (
    RESOURCE_IO_BY_FOLDER_NAME,
    RESOURCE_IO_LIST,
    ExternalDataSourceIO,
    HostedExtractorDestinationIO,
    HostedExtractorSourceIO,
    SAPEndpointIO,
    SAPInstanceIO,
)
from cognite_toolkit._cdf_tk.resource_ios._agent_project_config import AgentProjectConfigIO
from cognite_toolkit._cdf_tk.resource_ios._data_product import DataProductIO
from cognite_toolkit._cdf_tk.resource_ios._data_product_version import DataProductVersionIO
from cognite_toolkit._cdf_tk.resource_ios._postgres_gateway import PostgresGatewayTableIO, PostgresGatewayUserIO
from cognite_toolkit._cdf_tk.resource_ios._rulesets import RuleSetIO, RuleSetVersionIO
from cognite_toolkit._cdf_tk.resource_ios._signal_sink import SignalSinkIO
from cognite_toolkit._cdf_tk.resource_ios._signal_subscription import SignalSubscriptionIO
from tests import data

SKIPPED_ALPHA_CRUDS = {
    DataProductIO,  # Data Products and Rule Sets APIs are not yet available on the test server.
    DataProductVersionIO,
    RuleSetIO,
    RuleSetVersionIO,
    ExternalDataSourceIO,  # External data sources reject dummy OneLake credentials (400 Invalid body).
    SignalSinkIO,  # Signal sinks of type user require an existing user profile, which does not exist on the test server.
    SignalSubscriptionIO,
    PostgresGatewayUserIO,  # Postgres gateway users must exist before deploy, as CDF generates the username.
    PostgresGatewayTableIO,
    AgentProjectConfigIO,  # Project-wide singleton config; systemAgentExtensions is feature-flagged on the test server.
}


@pytest.mark.skipif(
    sys.version_info < (3, 11), reason="We only run this test on Python 3.11+ to avoid parallelism issues"
)
@pytest.mark.usefixtures("simulator", "simulator_integration", "three_d_file")
def test_deploy_complete_org(env_vars: EnvironmentVariables, build_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    build = BuildV2Command(silent=True, skip_tracking=True)

    with monkeypatch.context() as mp:
        # The complete_org test data is shared with unit tests and specifies a placeholder project, so we
        # skip the config-vs-environment project validation. The deploy below targets env_vars.CDF_PROJECT.
        mp.delenv("CDF_PROJECT", raising=False)
        build.build(
            client=env_vars.get_client(),
            parameters=BuildParameters(
                organization_dir=data.COMPLETE_ORG,
                build_dir=build_dir,
                config_yamls=[data.COMPLETE_ORG / "config.dev.yaml"],
            ),
        )

    deploy_command = DeployV2Command(silent=False, skip_tracking=True)
    client_id = os.environ["IDP_CLIENT_ID"]
    client_secret = os.environ["IDP_CLIENT_SECRET"]
    with patch.dict(
        os.environ,
        {"EVENTHUB_CLIENT_ID": client_id, "EVENTHUB_CLIENT_SECRET": client_secret},
    ):
        deploy_command.deploy(
            user_build_dir=build_dir,
            env_vars=env_vars,
            options=DeployOptions(
                cdf_project=env_vars.CDF_PROJECT,
                dry_run=False,
                drop=False,
                drop_data=False,
                force_update=False,
                include=None,
                verbose=True,
                environment_variables=env_vars.dump(),
            ),
        )

    changed_resources = get_changed_resources(env_vars, build_dir)
    assert not changed_resources, "Redeploying the same resources should not change anything"


@pytest.mark.skipif(
    sys.version_info < (3, 11), reason="We only run this test on Python 3.11+ to avoid parallelism issues"
)
@pytest.mark.usefixtures("simulator", "simulator_integration", "three_d_file")
def test_deploy_complete_org_alpha(
    env_vars: EnvironmentVariables, build_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    build = BuildV2Command(silent=True, skip_tracking=True)

    with monkeypatch.context() as mp:
        # See test_deploy_complete_org for why CDF_PROJECT is unset during the build.
        mp.delenv("CDF_PROJECT", raising=False)
        build.build(
            client=env_vars.get_client(),
            parameters=BuildParameters(
                organization_dir=data.COMPLETE_ORG_ALPHA_FLAGS,
                build_dir=build_dir,
                config_yamls=[data.COMPLETE_ORG_ALPHA_FLAGS / "config.dev.yaml"],
            ),
        )

    deploy_command = DeployV2Command(silent=False, skip_tracking=True)
    client_id = os.environ["IDP_CLIENT_ID"]
    client_secret = os.environ["IDP_CLIENT_SECRET"]
    with (
        patch.dict(
            os.environ,
            {"EVENTHUB_CLIENT_ID": client_id, "EVENTHUB_CLIENT_SECRET": client_secret},
        ),
        patch.dict(
            "cognite_toolkit._cdf_tk.commands.deploy_v2.command.RESOURCE_IO_BY_FOLDER_NAME",
            {f: [c for c in cs if c not in SKIPPED_ALPHA_CRUDS] for f, cs in RESOURCE_IO_BY_FOLDER_NAME.items()},
            clear=True,
        ),
    ):
        # Delete SAP Instance as we do not have a SAP instance to test against. This is a workaround to avoid the test failing.
        next(build_dir.glob(f"{SAPInstanceIO.folder_name}/*{SAPInstanceIO.kind}.yaml")).unlink()
        # We cannot create a SAP endpoint without a SAP instance. This is a workaround to avoid the test failing.
        next(build_dir.glob(f"{SAPEndpointIO.folder_name}/*{SAPEndpointIO.kind}.yaml")).unlink()

        deploy_command.deploy(
            env_vars=env_vars,
            user_build_dir=build_dir,
            options=DeployOptions(
                cdf_project=env_vars.CDF_PROJECT,
                dry_run=False,
                drop=False,
                drop_data=False,
                force_update=False,
                include=None,
                verbose=True,
                environment_variables=env_vars.dump(),
            ),
        )

    changed_resources = get_changed_resources(env_vars, build_dir)
    assert not changed_resources, "Redeploying the same resources should not change anything"


def get_changed_resources(env_vars: EnvironmentVariables, build_dir: Path) -> dict[str, set[Any]]:
    changed_resources: dict[str, set[Any]] = {}
    client = env_vars.get_client()
    print("Looking for changed resources ...")
    options = DeployOptions(environment_variables=env_vars.dump(), verbose=True)
    for loader_cls in RESOURCE_IO_LIST:
        if loader_cls in {HostedExtractorSourceIO, HostedExtractorDestinationIO}:
            # These resources we have no way of knowing if they have changed. So they are always redeployed.
            continue
        if loader_cls in SKIPPED_ALPHA_CRUDS:
            continue
        loader = loader_cls(client)

        files = loader.find_files(build_dir / loader.folder_name)
        if not files:
            continue
        resource_by_id = DeployV2Command._read_resource_files(loader, files, options)
        if not resource_by_id:
            continue
        cdf_by_id = {loader.get_id(resource): resource for resource in loader.retrieve(list(resource_by_id.keys()))}
        resources = DeployV2Command.categorize_resources(
            loader,
            resource_by_id=resource_by_id,
            cdf_by_id=cdf_by_id,
            options=options,
        )
        if changed := (set(loader.get_ids(resources.to_update)) - {dm.NodeId("sp_nodes", "MyExtendedFile")}):
            # We do not have a way to get CogniteFile extensions. This is a workaround to avoid the test failing.
            changed_resources[loader.display_name] = changed
            DeployV2Command.categorize_resources(
                loader,
                resource_by_id=resource_by_id,
                cdf_by_id=cdf_by_id,
                options=options,
            )

    return changed_resources
