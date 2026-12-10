from collections.abc import Sequence
from typing import Any

from rich.progress import Progress

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand
from cognite_toolkit._cdf_tk.commands.deploy_v2.command import (
    DeploymentResult,
    DeploymentStep,
    DeployOptions,
    DeployV2Command,
)
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.resource_ios import (
    ContainerIO,
    DataModelIO,
    ResourceViewMappingIO,
    SpaceIO,
    ViewIO,
)

from .data_model import (
    COGNITE_MIGRATION_MODEL,
    CONTAINERS,
    INSTANCE_SPACE_RELOCATION_SOURCE,
    INSTANCE_SPACE_RELOCATION_SOURCE_VIEW,
    MODEL_ID,
    SPACE,
    VIEWS,
)
from .default_mappings import create_default_mappings


class MigrationPrepareCommand(ToolkitCommand):
    def deploy_cognite_migration(
        self, client: ToolkitClient, dry_run: bool, verbose: bool = False
    ) -> Sequence[DeploymentResult]:
        """Deploys the Cognite Migration Data Model"""

        deploy_cmd = DeployV2Command(self.print_warning, silent=self.silent)
        deploy_cmd.tracker = self.tracker
        verb = "Would deploy" if dry_run else "Deploying"
        self.console(f"{verb} {MODEL_ID!r}")

        containers = list(CONTAINERS)
        views = list(VIEWS)
        if Flags.INFIELD_LOCATION_SPLIT.is_enabled():
            containers.append(INSTANCE_SPACE_RELOCATION_SOURCE)
            views.append(INSTANCE_SPACE_RELOCATION_SOURCE_VIEW)

        default_mappings = create_default_mappings()
        plan: list[DeploymentStep[Any]] = [
            DeploymentStep(SpaceIO, [], resource_requests=[SPACE]),
            DeploymentStep(ContainerIO, [], resource_requests=containers),
            DeploymentStep(ViewIO, [], resource_requests=views),
            DeploymentStep(DataModelIO, [], resource_requests=[COGNITE_MIGRATION_MODEL]),
        ]
        mapping_io = ResourceViewMappingIO(client)
        # In dry-run, the mapping view may not exist yet, so the mappings cannot be retrieved from CDF.
        skip_mappings = dry_run and mapping_io.prerequisite_warning() is not None
        if not skip_mappings:
            plan.append(DeploymentStep(ResourceViewMappingIO, [], resource_requests=default_mappings))

        with Progress(console=client.console) as progress:
            results = list(
                deploy_cmd.apply_plan(
                    client,
                    plan,
                    options=DeployOptions(operation="deploy", dry_run=dry_run, verbose=verbose),
                    progress=progress,
                )
            )
        if skip_mappings:
            is_missing_read, is_missing_write, is_write_acl_unknown = deploy_cmd.validate_access(
                mapping_io, default_mappings, is_dry_run=True
            )
            results.append(
                DeploymentResult(
                    resource_name=mapping_io.display_name,
                    is_dry_run=True,
                    created_ids=[mapping_io.get_id(mapping) for mapping in default_mappings],
                    updated_ids=[],
                    deleted_ids=[],
                    unchanged_ids=[],
                    is_missing_write_acl=is_missing_write,
                    is_missing_read_acl=is_missing_read,
                    is_write_acl_unknown=is_write_acl_unknown,
                )
            )
        deploy_cmd._display_results(results, "deploy", console=client.console, verbose=verbose)
        return results
