import csv
import json
from collections import Counter, defaultdict
from collections.abc import Generator, Iterable, Mapping, Sequence, Set
from contextlib import AbstractContextManager, contextmanager, nullcontext
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from typing import Any, Generic, Literal, TypeAlias, cast

import questionary
from pydantic import ValidationError
from rich.console import Console, Group, RenderableType
from rich.markup import escape
from rich.padding import Padding
from rich.progress import Progress
from rich.table import Table
from rich.text import Text
from yaml import YAMLError

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import (
    Identifier,
    T_Identifier,
    T_RequestResource,
    T_ResponseResource,
)
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import ContainerId, InternalId, RawTableId, SpaceId, ViewId
from cognite_toolkit._cdf_tk.client.resource_classes.function import FunctionRequest
from cognite_toolkit._cdf_tk.client.resource_classes.function_app import FunctionAppRequest
from cognite_toolkit._cdf_tk.client.resource_classes.group import AclType, AllScope, DataSetsAcl, DataSetScope, IDScope
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand
from cognite_toolkit._cdf_tk.commands._utils import (
    confirm_by_typing_project_name,
    print_soft_delete_panel,
    validate_no_out_of_scope_view_references,
    validate_soft_delete_capacity,
)
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildLineage
from cognite_toolkit._cdf_tk.commands.deploy_v2.module_lock import (
    ModuleLockManager,
    SuccessfulLockResult,
)
from cognite_toolkit._cdf_tk.constants import DRY_RUN_ID, HINT_LEAD_TEXT
from cognite_toolkit._cdf_tk.data_classes import CommandDisplay
from cognite_toolkit._cdf_tk.data_classes._insights import (
    BuildError,
    BuildWarning,
    DeployWarning,
    Insight,
    InsightCode,
    InsightList,
)
from cognite_toolkit._cdf_tk.data_classes._tracking_info import DeploymentTracking, ResourceDeploymentStat
from cognite_toolkit._cdf_tk.dataio.selectors import RawTableSelector, SelectedTable, Selector
from cognite_toolkit._cdf_tk.exceptions import (
    ResourceCreationError,
    ResourceDeleteError,
    ResourceRetrievalError,
    ResourceUpdateError,
    ResourceUpsertError,
    SandboxUnavailableError,
    ToolkitError,
    ToolkitNotADirectoryError,
    ToolkitUserAbortError,
    ToolkitValidationError,
    ToolkitValueError,
    ToolkitWrongResourceError,
    ToolkitYAMLFormatError,
)
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.resource_ios import (
    RESOURCE_IO_BY_FOLDER_NAME,
    ContainerIO,
    EdgeIO,
    FunctionAppIO,
    FunctionIO,
    GroupAllScopedIO,
    NodeIO,
    RawTableIO,
    ResourceContainerIO,
    ResourceIO,
    ResourceType,
    SpaceIO,
    ViewIO,
)
from cognite_toolkit._cdf_tk.rule_registry import SkippedRule
from cognite_toolkit._cdf_tk.tk_warnings import (
    LowSeverityWarning,
    ToolkitWarning,
)
from cognite_toolkit._cdf_tk.tracker import Tracker
from cognite_toolkit._cdf_tk.ui import (
    AuraColor,
    ToolkitPanel,
    ToolkitPanelSection,
    ToolkitTable,
    hanging_indent,
)
from cognite_toolkit._cdf_tk.utils import humanize_collection, sanitize_filename, to_diff
from cognite_toolkit._cdf_tk.utils.file import ensure_ignored
from cognite_toolkit._cdf_tk.utils.git_helpers import Git
from cognite_toolkit._version import __version__

Operation: TypeAlias = Literal["deploy", "clean"]
InsightsByResource: TypeAlias = dict[tuple[ResourceType, Identifier], list[Insight]]


_DUPLICATED_IDENTIFIER = SkippedRule(
    code="DUPLICATED-IDENTIFIER",
    resource_types=("All",),
    context="Deploy",
    reported_when="Several resource files define the same resource. The Cognite Toolkit deploys the first definition.",
)
_MISSING_READ_ACCESS = SkippedRule(
    code="MISSING-READ-ACCESS",
    resource_types=("All",),
    context="Deploy",
    reported_when="The Cognite Toolkit can't compare the resources with CDF, so it skips them.",
)
_MISSING_RESOURCE = SkippedRule(
    code="MISSING-REFERENCED-RESOURCE",
    resource_types=("All",),
    context="Deploy",
    reported_when="The resource to delete doesn't exist in CDF.",
)
_NONEMPTY_RESOURCE = SkippedRule(
    code="NONEMPTY-RESOURCE",
    resource_types=("All",),
    context="Deploy",
    reported_when="The resource contains data, so cdf deploy and cdf clean don't delete or update it.",
)
_UNSUPPORTED_REMOVAL = SkippedRule(
    code="UNSUPPORTED-RESOURCE-REMOVAL",
    resource_types=("All",),
    context="Deploy",
    reported_when="The resource type doesn't support deletion.",
)


@dataclass
class DeployOptions:
    operation: Operation = "deploy"
    cdf_project: str | None = None
    dry_run: bool = False
    include: Sequence[str] | None = None
    force_update: bool = False
    verbose: bool = False
    drop: bool = False
    drop_data: bool = False
    environment_variables: dict[str, str | None] | None = None
    deployment_dir: Path | None = None

    @property
    def requires_drop_confirmation(self) -> bool:
        return self.drop and self.drop_data and not self.dry_run

    @property
    def runs_delete_pass(self) -> bool:
        # In deploy dry-run, apply_plan already accounts for drop, so no separate delete pass is needed.
        return self.drop and (self.operation == "clean" or not self.dry_run)


@dataclass
class ResourceDirectory:
    directory: Path
    files_by_crud: dict[type[ResourceIO], list[Path]] = field(default_factory=lambda: defaultdict(list))
    invalid_files: list[Path] = field(default_factory=list)
    extra_files: list[Path] = field(default_factory=list)


@dataclass
class ReadBuildDirectory:
    path: Path
    resource_directories: list[ResourceDirectory] = field(default_factory=list)
    skipped_directories: list[ResourceDirectory] = field(default_factory=list)
    invalid_directories: list[Path] = field(default_factory=list)
    is_strict_validation: bool = False
    cdf_project: str | None = None

    def create_warnings(self) -> Iterable[ToolkitWarning]:
        for invalid_dir in self.invalid_directories:
            yield LowSeverityWarning(f"Unrecognized resource directory {invalid_dir.name!r} in build output, skipping.")
        for resource_dir in self.resource_directories:
            for invalid_file in resource_dir.invalid_files:
                yield LowSeverityWarning(
                    f"File {invalid_file.name!r} in {resource_dir.directory.name!r} does not match any known resource type, skipping."
                )

    def skipped_cruds(self) -> set[type[ResourceIO]]:
        return {crud for dir in self.skipped_directories for crud in dir.files_by_crud.keys()}

    def as_files_by_crud(self) -> dict[type[ResourceIO], list[Path]]:
        files_by_crud: dict[type[ResourceIO], list[Path]] = {}
        for dir in self.resource_directories:
            files_by_crud.update(dir.files_by_crud)
        return files_by_crud


@dataclass
class ReadResource(Generic[T_RequestResource]):
    request: T_RequestResource
    raw_dict: dict[str, Any]
    source_files: list[Path] = field(default_factory=list)
    missing_env_vars: set[str] = field(default_factory=set)


@dataclass
class DeploymentStep(Generic[T_RequestResource]):
    """A deployment step

    Args:
        crud_cls: The CRUD class to use for this step.
        files: The files to deploy in this step, all of which should be of the same structure.
        skipped_cruds: Resource types that this step depends on but are skipped due to the include filter.
            This is used to warn the user about potential issues with the deployment.
        resource_requests: Resources that are given directly in their request form, rather than being read from files.

    """

    crud_cls: type[ResourceIO]
    files: list[Path]
    skipped_cruds: Set[type[ResourceIO]] = field(default_factory=set)
    resource_requests: list[T_RequestResource] | None = None


@dataclass
class Skipped(Generic[T_Identifier]):
    id: T_Identifier
    code: InsightCode
    source_file: Path
    reason: str


@dataclass
class ResourceToDeploy(Generic[T_Identifier, T_RequestResource]):
    to_create: list[T_RequestResource] = field(default_factory=list)
    to_delete: list[T_Identifier] = field(default_factory=list)
    to_update: list[T_RequestResource] = field(default_factory=list)
    unchanged: list[T_Identifier] = field(default_factory=list)
    skipped: list[Skipped[T_Identifier]] = field(default_factory=list)
    missing_env_vars_by_id: dict[T_Identifier, set[str]] = field(default_factory=dict)

    def get_ids(
        self,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        action: Literal["create", "delete", "update", "upsert"],
    ) -> list[T_Identifier]:
        if action == "create":
            return [crud.get_id(resource) for resource in self.to_create]
        elif action == "delete":
            return self.to_delete
        elif action == "update":
            return [crud.get_id(resource) for resource in self.to_update]
        elif action == "upsert":
            return [crud.get_id(resource) for resource in self.to_create + self.to_update]
        else:
            return []


@dataclass
class DeploymentResult:
    resource_name: str
    is_dry_run: bool
    created_ids: list[Identifier]
    updated_ids: list[Identifier]
    deleted_ids: list[Identifier]
    unchanged_ids: list[Identifier]
    is_missing_write_acl: bool
    is_missing_read_acl: bool = False
    is_write_acl_unknown: bool = False
    skipped: list[Skipped] = field(default_factory=list)
    warnings: list[DeployWarning] = field(default_factory=list)

    @property
    def created_count(self) -> int:
        return len(self.created_ids)

    @property
    def deleted_count(self) -> int:
        return len(self.deleted_ids)

    @property
    def updated_count(self) -> int:
        return len(self.updated_ids)

    @property
    def unchanged_count(self) -> int:
        return len(self.unchanged_ids)

    @property
    def skipped_count(self) -> int:
        return len(self.skipped)

    @property
    def total_count(self) -> int:
        return self.created_count + self.deleted_count + self.updated_count + self.unchanged_count + self.skipped_count

    def __iadd__(self, other: "DeploymentResult") -> "DeploymentResult":
        self.is_missing_write_acl = self.is_missing_write_acl or other.is_missing_write_acl
        self.is_missing_read_acl = self.is_missing_read_acl or other.is_missing_read_acl
        self.is_write_acl_unknown = self.is_write_acl_unknown or other.is_write_acl_unknown
        self.skipped.extend(other.skipped)
        # The clean and deploy passes read the same files, so they can emit the same warnings.
        self.warnings.extend(warning for warning in other.warnings if warning not in self.warnings)
        self.created_ids.extend(other.created_ids)
        self.updated_ids.extend(other.updated_ids)
        self.deleted_ids.extend(other.deleted_ids)
        self.unchanged_ids.extend(other.unchanged_ids)
        return self


class DeployV2Command(ToolkitCommand):
    def deploy(
        self,
        user_build_dir: Path,
        env_vars: EnvironmentVariables | None = None,
        client: ToolkitClient | None = None,
        options: DeployOptions | None = None,
        display: CommandDisplay = CommandDisplay(),
    ) -> Sequence[DeploymentResult]:
        options = options or DeployOptions(environment_variables=env_vars.dump() if env_vars else None)
        build_lineage = self.read_build_lineage(user_build_dir)
        insights_by_resource = self.read_insights_by_resource(user_build_dir, build_lineage)
        build_dir = self.read_build_directory(user_build_dir, options.include, build_lineage)

        client = self._get_client(client, env_vars, build_dir.is_strict_validation)
        console = client.console if client else Console(markup=True)

        self._validate_cdf_project(build_dir, options.operation, options.cdf_project, client.config.project)

        with self._module_lock_context(client, options.dry_run, build_lineage, console):
            plan = self.create_deployment_plan(build_dir)
            if display.header:
                self._display_setup(options.operation, build_dir, plan, client.config.project, console, options.verbose)

            with display.progress_bar(console) as progress:
                clean_result = self._drop_phase(client, plan, options, progress, console, insights_by_resource)

                if options.operation == "clean":
                    clean_result = clean_result or []
                    self._display_results(clean_result, options.operation, console, options.verbose)
                    return clean_result

                results = self.apply_plan(
                    client, plan, options, progress, console=console, insights_by_resource=insights_by_resource
                )

        if clean_result is not None:
            self._merge_clean_results(results, clean_result)

        if display.results:
            self._display_results(results, options.operation, console, options.verbose)
        self._track_deployment_result(self.tracker, client, results, options.operation)

        if build_lineage and (raw_files := self._find_raw_tables(build_lineage)):
            # To aviod circular imports, we import UploadCommand here.
            from cognite_toolkit._cdf_tk.commands import UploadCommand

            self._display_deprecation_warning(raw_files, console)
            UploadCommand.upload_data(
                cast(Mapping[Selector, list[Path]], raw_files),
                user_build_dir,
                client,
                options.dry_run,
                console,
                options.verbose,
                self.tracker,
            )

        return results

    def _drop_phase(
        self,
        client: ToolkitClient,
        plan: list[DeploymentStep],
        options: DeployOptions,
        progress: Progress,
        console: Console,
        insights_by_resource: InsightsByResource | None,
    ) -> Sequence[DeploymentResult] | None:
        """Validates, confirms, and runs the delete pass. Raises ToolkitUserAbortError if the user declines."""
        if not options.drop:
            return None
        self._validate_plan_container_references(client, plan, options, console)
        if options.requires_drop_confirmation and not self._confirm_drop_data(client, plan, options):
            raise ToolkitUserAbortError("Drop data aborted by user. No resources were deleted.")
        if not options.runs_delete_pass:
            return None
        return self.apply_plan(
            client,
            list(reversed(plan)),
            options,
            is_delete=True,
            progress=progress,
            console=console,
            insights_by_resource=insights_by_resource,
        )

    @staticmethod
    def _module_lock_context(
        client: ToolkitClient, dry_run: bool, build_lineage: BuildLineage | None, console: Console
    ) -> AbstractContextManager[SuccessfulLockResult | None, bool | None]:
        if (
            not Flags.DEPLOY_PROTECTION.is_enabled()
            or build_lineage is None
            or build_lineage.deploy_protection != "protected"
        ):
            return nullcontext()
        return ModuleLockManager(
            client,
            Git(),
            dry_run,
            build_lineage.deploy_branch,
            module_ids=[module.module_id for module in build_lineage.module_lineage],
            console=console,
        )

    @classmethod
    def _get_client(
        cls, client: ToolkitClient | None, env_vars: EnvironmentVariables | None, is_strict_validation: bool
    ) -> ToolkitClient:
        if client is None:
            if env_vars is None:
                raise ToolkitValueError("Either env_vars or client must be provided.")
            client = env_vars.get_client(is_strict_validation=is_strict_validation)
        return client

    @classmethod
    def read_build_lineage(cls, build_dir: Path) -> BuildLineage | None:
        if (lineage_path := (build_dir / BuildLineage.filename)).exists():
            return BuildLineage.from_yaml_file(lineage_path)
        return None

    @classmethod
    def read_insights_by_resource(
        cls, build_dir: Path, build_lineage: BuildLineage | None
    ) -> InsightsByResource | None:
        """Read insights.csv/json from the build directory and map them to resources via lineage.

        Returns None if lineage or the insights file is missing, or if the file cannot be read.
        Insights are matched to resources by comparing the relative source_file stored in the
        insights file with each resource's source path in the lineage.
        """
        if build_lineage is None:
            return None
        insight_path: Path | None = None
        for suffix in ("csv", "json"):
            candidate = build_dir / f"insights.{suffix}"
            if candidate.exists():
                insight_path = candidate
                break
        if insight_path is None:
            return None
        insights = InsightList.from_file(insight_path, build_lineage.organization_dir)

        resources_by_source_path: dict[Path, list[tuple[ResourceType, Identifier]]] = defaultdict(list)
        for module in build_lineage.module_lineage:
            for resource in module.resource_lineage:
                resources_by_source_path[build_lineage.organization_dir / resource.source_file].append(
                    (resource.type, resource.identifier)
                )

        insights_by_resource: InsightsByResource = defaultdict(list)
        for insight in insights:
            for resource_type, identifier in resources_by_source_path.get(insight.source_file, []):
                insights_by_resource[(resource_type, identifier)].append(insight)
        return dict(insights_by_resource) or None

    @classmethod
    def read_build_directory(
        cls, build_dir: Path, include: Sequence[str] | None = None, build_lineage: BuildLineage | None = None
    ) -> ReadBuildDirectory:
        """Reads the build directory and returns a structured representation of the resources to be deployed.

        Args:
            build_dir: The build directory to read.
            include: The include filter to apply to the resources to deploy

        Returns:
            A ReadBuildDirectory object containing the structured representation of the resources to be deployed,
            as well as any warnings or errors encountered during the reading process.
        """
        if not build_dir.is_dir():
            raise ToolkitNotADirectoryError(f"Build directory {build_dir!s} does not exist.")
        available_resource_types = set(RESOURCE_IO_BY_FOLDER_NAME.keys())
        if include and (invalid := set(include) - available_resource_types):
            raise ToolkitValidationError(
                f"Invalid resource types specified: {humanize_collection(invalid)}, available types: {humanize_collection(available_resource_types)}"
            )
        # Note we support running without linage. This is for example used when deploying resources
        # with the upload command.from
        cdf_project: str | None = None
        if build_lineage:
            build_lineage.validate_source_files_unchanged()
            cdf_project = build_lineage.cdf_project
        include_set = set(include) if include else None
        invalid_resource_dirs: list[Path] = []
        resource_directories: list[ResourceDirectory] = []
        skipped_resource_dirs: list[ResourceDirectory] = []
        for resource_dir in build_dir.iterdir():
            if not resource_dir.is_dir():
                continue
            if resource_dir.name not in RESOURCE_IO_BY_FOLDER_NAME:
                invalid_resource_dirs.append(resource_dir)
                continue
            resources = ResourceDirectory(resource_dir)
            cruds = RESOURCE_IO_BY_FOLDER_NAME[resource_dir.name]
            for yaml_file in resource_dir.glob("*.yaml"):
                matched = False
                stem = yaml_file.stem.casefold()
                for crud in cruds:
                    if stem.endswith(crud.kind.casefold()):
                        resources.files_by_crud[crud].append(yaml_file)
                        matched = True
                    elif any(stem.endswith(extra_kind.casefold()) for extra_kind in crud.extra_kinds):
                        resources.extra_files.append(yaml_file)
                        matched = True
                if not matched:
                    resources.invalid_files.append(yaml_file)

            if include_set is not None and resource_dir.name not in include_set:
                skipped_resource_dirs.append(resources)
            else:
                resource_directories.append(resources)

        if not resource_directories:
            raise ToolkitValueError(f"No resources found in {build_dir.as_posix()} directory.")

        return ReadBuildDirectory(
            path=build_dir,
            resource_directories=resource_directories,
            invalid_directories=invalid_resource_dirs,
            skipped_directories=skipped_resource_dirs,
            cdf_project=cdf_project,
        )

    def _display_setup(
        self,
        operation: str,
        build_dir: ReadBuildDirectory,
        plan: list[DeploymentStep],
        cdf_project: str,
        console: Console,
        verbose: bool,
    ) -> None:
        startup_section = ToolkitPanelSection(
            content=[
                f"Target project: {cdf_project!r}",
                f"Toolkit version: {__version__!s}",
                f"Build path: {build_dir.path.as_posix()}/",
            ],
        )

        read_dir_warnings = list(build_dir.create_warnings())
        resource_dir_count = len(build_dir.resource_directories)
        skipped_dir_count = len(build_dir.skipped_directories)
        invalid_dir_count = len(build_dir.invalid_directories)
        resource_file_count = sum(
            len(files) for dir_ in build_dir.resource_directories for files in dir_.files_by_crud.values()
        )
        invalid_yaml_file_count = sum(len(dir_.invalid_files) for dir_ in build_dir.resource_directories)
        has_issues = bool(read_dir_warnings or invalid_dir_count or invalid_yaml_file_count)

        read_dir_summary = [
            f"[green]✓[/] [bold]{resource_dir_count}[/] resource directories",
            f"[green]✓[/] [bold]{resource_file_count:,}[/] resource files",
        ]
        if read_dir_warnings:
            read_dir_summary.append(f"[yellow]![/] [bold]{len(read_dir_warnings)}[/] warnings during reading")
        if skipped_dir_count:
            read_dir_summary.append(f"[dim]○[/] [bold]{skipped_dir_count}[/] skipped directories")
        if invalid_dir_count:
            read_dir_summary.append(f"[red]✗[/] [bold]{invalid_dir_count}[/] invalid directories")
        if invalid_yaml_file_count:
            read_dir_summary.append(f"[red]✗[/] [bold]{invalid_yaml_file_count}[/] invalid yaml files")

        read_dir_subsections: list[RenderableType] = [ToolkitPanelSection(content=read_dir_summary)]
        if verbose:
            if build_dir.skipped_directories:
                read_dir_subsections.append(
                    ToolkitPanelSection(
                        title="Skipped directories (excluded by --include)",
                        content=[
                            hanging_indent("○", dir_.directory.as_posix(), marker_style="dim")
                            for dir_ in build_dir.skipped_directories
                        ],
                    )
                )
            if build_dir.invalid_directories:
                read_dir_subsections.append(
                    ToolkitPanelSection(
                        title="Invalid directories (will be skipped)",
                        content=[
                            hanging_indent("✗", inv_dir.as_posix(), marker_style=AuraColor.RED.rich)
                            for inv_dir in build_dir.invalid_directories
                        ],
                    )
                )
            if invalid_yaml_file_count:
                read_dir_subsections.append(
                    ToolkitPanelSection(
                        title="Invalid YAML files (will be skipped)",
                        content=[
                            hanging_indent("✗", file.as_posix(), marker_style=AuraColor.RED.rich)
                            for dir_ in build_dir.resource_directories
                            for file in dir_.invalid_files
                        ],
                    )
                )
        elif skipped_dir_count or invalid_dir_count or invalid_yaml_file_count:
            read_dir_subsections.append(
                ToolkitPanelSection(
                    description=f"{HINT_LEAD_TEXT} Use --verbose to see details about skipped and invalid directories and files."
                )
            )
        read_dir_section = ToolkitPanelSection(
            title="Processed build directory",
            content=read_dir_subsections,
        )

        if not plan:
            plan_section = ToolkitPanelSection(description=f"[bold]No resources to {operation}.[/]")
        else:
            step_count = len(plan)
            total_files = sum(len(step.files) for step in plan)
            plan_section = ToolkitPanelSection(
                title="Plan",
                content=[
                    f"[green]✓[/] [bold]{step_count}[/] resource types to {operation}",
                    f"[green]✓[/] [bold]{total_files}[/] resource files to {operation}",
                ],
            )

        border_style = AuraColor.AMBER.rich if (has_issues or not plan) else AuraColor.GREEN.rich
        console.print(
            ToolkitPanel(
                Group(Padding(startup_section, (0, 0, 1, 0)), read_dir_section, plan_section),
                title=f"Setting up {operation} operation",
                border_style=border_style,
            )
        )

    def _validate_cdf_project(
        self,
        build_dir: ReadBuildDirectory,
        operation: str,
        cli_cdf_project: str | None,
        client_cdf_project: str,
    ) -> None:
        """Validates that the user is deploying to the CDF project they intended"""
        if cli_cdf_project is not None and cli_cdf_project != client_cdf_project:
            raise ToolkitValidationError(
                f"The CDF project in your command argument does not match your credentials, "
                f"{cli_cdf_project!r}≠{client_cdf_project!r}."
            )
        elif (
            cli_cdf_project is None
            and build_dir.cdf_project is not None
            and build_dir.cdf_project != client_cdf_project
        ):
            raise ToolkitValidationError(
                f"The configurations were built for the {build_dir.cdf_project!r} CDF project, but your credentials are for {client_cdf_project!r}, "
                f"{build_dir.cdf_project!r}≠{client_cdf_project!r}."
            )
        elif cli_cdf_project is None and build_dir.cdf_project is None:
            typed_project = questionary.text(
                f"Enter the name of CDF project you are {operation}ing. This must match the CDF_PROJECT={client_cdf_project!r} in you environment variables.\n",
            ).unsafe_ask()
            if typed_project != client_cdf_project:
                raise ToolkitValidationError(
                    f"The CDF project you typed does not match your credentials, "
                    f"{typed_project!r}≠{client_cdf_project!r}."
                )

    @classmethod
    def create_deployment_plan(cls, read_dir: ReadBuildDirectory) -> list[DeploymentStep]:
        """Creates the deployment plan for the build directory.

        This function topological sorts the resource types based on their dependencies on each other.

        Args:
            read_dir: The structured representation of the build directory.

        Returns:
            A list of DeploymentStep objects representing the deployment plan.
        """
        files_by_crud = read_dir.as_files_by_crud()
        skipped_cruds = read_dir.skipped_cruds()
        dependencies_by_crud: dict[type[ResourceIO], Set[type[ResourceIO]]] = {}
        skipped_by_crud: dict[type[ResourceIO], Set[type[ResourceIO]]] = {}
        for crud_cls in files_by_crud.keys():
            dependencies = crud_cls.dependencies
            if missing := (skipped_cruds.intersection(dependencies)):
                skipped_by_crud[crud_cls] = missing
            dependencies_by_crud[crud_cls] = dependencies

        try:
            ordered = list(TopologicalSorter(dependencies_by_crud).static_order())
        except CycleError as e:
            raise RuntimeError("Bug in Toolkit. Cyclic dependencies in support resource types detected.") from e

        if GroupAllScopedIO in ordered:
            ordered.remove(GroupAllScopedIO)
            ordered.insert(0, GroupAllScopedIO)

        plan: list[DeploymentStep] = []
        for step in ordered:
            if step not in files_by_crud:
                continue
            plan.append(
                DeploymentStep(crud_cls=step, files=files_by_crud[step], skipped_cruds=skipped_by_crud.get(step, set()))
            )
        return plan

    @classmethod
    def _display_plan(cls, plan: list[DeploymentStep], operation: str, operation_noun: str, console: Console) -> None:
        if not plan:
            console.print(f"[bold yellow]No resources to {operation}.[/]")
            return

        step_count = len(plan)
        total_files = sum(len(step.files) for step in plan)

        summary_lines = [
            f"[green]✓[/] [bold]{step_count}[/] resource types to {operation}",
            f"[green]✓[/] [bold]{total_files}[/] resources to {operation}",
        ]
        console.print(
            ToolkitPanel(
                "\n".join(summary_lines),
                title=f"[bold]{operation_noun.title()} plan[/]",
                border_style="green",
                expand=False,
            )
        )

    def _count_dms_instances_in_plan(
        self,
        client: ToolkitClient,
        plan: list[DeploymentStep],
        options: DeployOptions,
    ) -> int:
        """Count instances that would be soft-deleted by the plan.

        Only SpaceCRUD, NodeCRUD, and EdgeCRUD cause instance soft-deletion.
        Deleting containers does not soft-delete instances.
        """
        total = 0
        for step in plan:
            if step.crud_cls not in (SpaceIO, NodeIO, EdgeIO):
                continue
            crud = cast(ResourceContainerIO[Any, Any, Any, Any], step.crud_cls(client))
            resource_by_id = self._read_resource_files(crud, step.files, options)
            if not resource_by_id:
                continue
            existing = crud.retrieve(list(resource_by_id.keys()))
            if not existing:
                continue
            if step.crud_cls is SpaceIO:
                space_ids = [s.space for s in existing]
                space_statistics = client.statistics.spaces.retrieve([SpaceId(space=space) for space in space_ids])
                for space_stats in space_statistics:
                    total += space_stats.nodes + space_stats.edges
            else:
                total += len(existing)
        return total

    def _validate_plan_container_references(
        self,
        client: ToolkitClient,
        plan: list[DeploymentStep],
        options: DeployOptions,
        console: Console,
    ) -> None:
        """Raise ToolkitValueError if any container in the plan is referenced by views outside the build directory."""
        container_ids: list[ContainerId] = []
        for step in plan:
            if step.crud_cls is not ContainerIO:
                continue
            crud = step.crud_cls(client)
            resource_by_id = self._read_resource_files(crud, step.files, options)
            if not resource_by_id:
                continue
            existing = crud.retrieve(list(resource_by_id.keys()))
            container_ids.extend(ContainerId(space=c.space, external_id=c.external_id) for c in existing)
        if not container_ids:
            return
        in_scope_view_ids: set[ViewId] = set()
        for step in plan:
            if step.crud_cls is not ViewIO:
                continue
            view_crud = step.crud_cls(client)
            view_resource_by_id = self._read_resource_files(view_crud, step.files, options)
            in_scope_view_ids.update(view_resource_by_id.keys())
        inspect_results = client.containers.inspect(container_ids)
        validate_no_out_of_scope_view_references(
            inspect_results,
            list(in_scope_view_ids),
            action="cleaning resources from the CDF project"
            if options.operation == "clean"
            else "deploying with --drop flag",
            scope="build directory",
            console=console,
        )

    def _confirm_drop_data(
        self, client: ToolkitClient, plan: list[DeploymentStep], options: DeployOptions, console: Console | None = None
    ) -> bool:
        """Show safety gates before any --drop-data deletion. Returns False if the user aborts."""
        instance_count = self._count_dms_instances_in_plan(client, plan, options)
        if instance_count > 0:
            project_instance_statistics = client.statistics.retrieve().instances
            validate_soft_delete_capacity(
                project_instance_statistics.soft_deleted_instances,
                project_instance_statistics.soft_deleted_instances_limit,
                instance_count,
                action="dropping data from resources",
            )
            print_soft_delete_panel(
                project_instance_statistics.soft_deleted_instances,
                project_instance_statistics.soft_deleted_instances_limit,
                instance_count,
                console or client.console,
            )
            acknowledge = questionary.confirm(
                "Do you understand the soft-delete resource limit impact and wish to continue?",
                default=False,
            ).ask()
            if not acknowledge:
                return False
        (console or client.console).print(
            ToolkitPanel(
                "[red]WARNING:[/red] This operation [bold]cannot be undone[/bold]! "
                "Resources and their data will be permanently deleted.",
                title="Drop data",
                border_style="red",
                expand=False,
            )
        )
        return confirm_by_typing_project_name(
            "You are about to delete resources and their data", client.config.project, console or client.console
        )

    @classmethod
    def apply_plan(
        cls,
        client: ToolkitClient,
        plan: list[DeploymentStep],
        options: DeployOptions,
        progress: Progress,
        is_delete: bool = False,
        console: Console | None = None,
        insights_by_resource: InsightsByResource | None = None,
    ) -> Sequence[DeploymentResult]:
        """Applies the given plan using the given client.

        Args:
            client: The client to use to apply the plan.
            plan: The plan to apply.
            options: The options to use when applying the plan.
            progress: The progress bar to use when applying the plan.
            is_delete: Whether this plan application is a delete/clean operation.
            console: The console to use for output. If None, a new console will be created.
            insights_by_resource: Optional mapping of resources to related build insights.

        Returns:
            A list of DeploymentResult objects matching the given plan.
        """

        results: list[DeploymentResult] = []
        console = console or client.console
        collected_warnings: list[DeployWarning] = []
        total_files = sum(len(step.files) for step in plan)
        task_id = progress.add_task(f"Starting {options.operation}", total=total_files)
        with cls._print_warnings_on_error(collected_warnings, console):
            for step in plan:
                step_warning_start = len(collected_warnings)
                crud = step.crud_cls(client, on_warning=collected_warnings.append)
                resource_name = crud.display_name
                progress.update(task_id, description=f"Reading {resource_name}")

                if step.files:
                    resource_by_id = cls._read_resource_files(crud, step.files, options, is_delete=is_delete)
                else:
                    resource_by_id = {}
                resource_by_id.update(
                    {
                        crud.get_id(request): ReadResource(request=request, raw_dict=request.dump(context="toolkit"))
                        for request in (step.resource_requests or [])
                    }
                )
                if not resource_by_id:
                    # If the CRUD is a GroupScoped and the resources are all scoped.
                    progress.update(task_id, advance=len(step.files))
                    continue
                resource_count = len(resource_by_id)
                request_resources = [resource.request for resource in resource_by_id.values()]

                is_missing_read, is_missing_write, is_write_acl_unknown = cls.validate_access(
                    crud, request_resources, is_dry_run=options.dry_run
                )
                if is_missing_read:
                    progress.update(task_id, description=f"Missing READ access for {resource_name}, skipping")
                    results.append(
                        DeploymentResult(
                            resource_name=resource_name,
                            is_dry_run=options.dry_run,
                            created_ids=[],
                            deleted_ids=[],
                            updated_ids=[],
                            unchanged_ids=[],
                            is_missing_write_acl=is_missing_write,
                            is_missing_read_acl=is_missing_read,
                            is_write_acl_unknown=is_write_acl_unknown,
                            skipped=[
                                Skipped(
                                    id=crud.get_id(resource.request),
                                    code=_MISSING_READ_ACCESS.code,
                                    source_file=resource.source_files[0],
                                    reason=f"Missing READ access for {resource_name}",
                                )
                                for resource in resource_by_id.values()
                            ],
                            warnings=collected_warnings[step_warning_start:],
                        )
                    )
                    progress.update(task_id, advance=len(step.files))
                    continue

                progress.update(task_id, description=f"Comparing {resource_count} {resource_name} to CDF")
                try:
                    cdf_resource_by_id = {
                        crud.get_id(resource): resource for resource in crud.retrieve(list(resource_by_id.keys()))
                    }
                except ValidationError as validation_error:
                    cls._handle_validation_error(
                        validation_error,
                        "retrieve",
                        crud,
                        [read.request for read in resource_by_id.values()],
                        options.deployment_dir,
                    )
                resources_to_deploy = cls.categorize_resources(
                    crud,
                    resource_by_id,
                    cdf_resource_by_id,
                    console,
                    options,
                    is_delete,
                    is_data_resource=isinstance(crud, ResourceContainerIO),
                )

                if options.dry_run:
                    result = cls.deploy_dry_run(
                        crud, resources_to_deploy, is_missing_write, is_write_acl_unknown, options
                    )
                    progress.update(task_id, description=f"Would have {options.operation}ed {resource_name} to CDF")
                else:
                    if resources_to_deploy.to_delete and crud.drop_confirmation_message:
                        progress.stop()
                        confirmed = questionary.confirm(crud.drop_confirmation_message, default=False).ask()
                        progress.start()
                        if not confirmed:
                            resources_to_deploy.to_delete.clear()
                    progress.update(task_id, description=f"{options.operation.title()}ing {resource_name} to CDF")
                    result = cls.deploy_resources(
                        crud,
                        resources_to_deploy,
                        step.skipped_cruds,
                        options.deployment_dir,
                        insights_by_resource,
                    )
                    progress.update(task_id, description=f"{options.operation.title()}ed {resource_name} successfully.")

                result.warnings.extend(collected_warnings[step_warning_start:])
                results.append(result)

                progress.update(task_id, advance=len(step.files))
        finished = "Finished dry-run." if options.dry_run else f"Finished {options.operation}ing."
        progress.update(task_id, description=finished, completed=total_files)
        return results

    @classmethod
    @contextmanager
    def _print_warnings_on_error(cls, warnings: list[DeployWarning], console: Console) -> Generator[None, None, None]:
        """Collected warnings are only shown in the results, which are never displayed if the deployment fails."""
        try:
            yield
        except BaseException:
            if warnings:
                console.print(
                    ToolkitPanel(
                        Group(*(cls._render_warning(warning) for warning in warnings)),
                        title="Warnings",
                        border_style=AuraColor.AMBER.rich,
                    )
                )
            raise

    @classmethod
    def _read_resource_files(
        cls,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        filepaths: list[Path],
        options: DeployOptions,
        is_delete: bool = False,
    ) -> dict[T_Identifier, ReadResource[T_RequestResource]]:
        """# Load all resources from files, get ids, and remove duplicates."""
        to_deploy_by_id: dict[T_Identifier, ReadResource[T_RequestResource]] = {}
        environment_variables = options.environment_variables or {}
        for filepath in filepaths:
            with cls._capture_missing_env_vars(crud) as missing_env_vars:
                try:
                    resource_list = crud.load_resource_file(filepath, environment_variables)
                except YAMLError as e:
                    raise ToolkitYAMLFormatError(f"YAML validation error for {filepath.as_posix()}: {e}")
            for resource_dict in resource_list:
                try:
                    # When deleting, only the identifier is needed. Resources referenced by external ID, for example,
                    # data sets in group scopes, may not exist yet as they are created in the subsequent deploy pass.
                    # Thus, we use dry-run lookups which return a placeholder ID instead of None.
                    is_dry_run = options.dry_run or is_delete
                    # The load resource modifies the resource_dict, so we deepcopy it to avoid side effects.
                    request_resource = crud.load_resource(deepcopy(resource_dict), is_dry_run)
                except ToolkitWrongResourceError:
                    # The ToolkitWrongResourceError is a special exception that as of 21/12/24 is used by
                    # the GroupAllScopedLoader and GroupResourceScopedLoader to signal that the resource
                    # should be handled by the other loader.
                    continue
                identifier = crud.get_id(request_resource)

                if identifier not in to_deploy_by_id:
                    to_deploy_by_id[identifier] = ReadResource(
                        request=request_resource,
                        raw_dict=resource_dict,
                        source_files=[filepath],
                        missing_env_vars=missing_env_vars,
                    )
                else:
                    to_deploy_by_id[identifier].source_files.append(filepath)

        return to_deploy_by_id

    @staticmethod
    @contextmanager
    def _capture_missing_env_vars(crud: ResourceIO) -> Generator[set[str], None, None]:
        """Missing environment variables are not shown to the user, only used to explain failed deployments."""
        missing_env_vars: set[str] = set()
        forward_warning = crud.on_warning

        def on_warning(warning: DeployWarning) -> None:
            if warning.code == "UNRESOLVED-VARIABLE" and isinstance(warning.context, Set):
                missing_env_vars.update(warning.context)
            else:
                forward_warning(warning)

        crud.on_warning = on_warning
        try:
            yield missing_env_vars
        finally:
            crud.on_warning = forward_warning

    @classmethod
    def validate_access(
        cls,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        resources: list[T_RequestResource],
        is_dry_run: bool,
    ) -> tuple[bool, bool, bool]:
        """Validate that the user has access to the resources they are deploying.

        Note if not in dry-run mode, this will raise an error if the user is missing any required ACLs.

        Returns:
            A tuple of (is_missing_read_acl, is_missing_write_acl, is_write_acl_unknown). The last flag is
            only set in dry-run when resources reference datasets that are not yet in CDF (``DRY_RUN_ID``),
            so write-protected dataset ownership cannot be verified, or when permissions cannot be inspected
            (Cognite sandbox).
        """

        if not isinstance(crud, FunctionIO | FunctionAppIO):
            minimum_scope = crud.get_minimum_scope(resources)
            if minimum_scope is None:
                return False, False, False
            minimum_scopes = [minimum_scope]
        else:
            # Special case for functions, as a function can be scoped to either a dataset or spaces,
            # so we need to check both.
            # We know that all the resources are function requests, so we can safely cast here.
            minimum_scopes = list(
                FunctionIO.get_minimum_scopes(cast(list[FunctionRequest | FunctionAppRequest], resources))
            )
            if not minimum_scopes:
                return False, False, False

        data_set_ids: list[int] = []
        for scope in minimum_scopes:
            if isinstance(scope, DataSetScope):
                data_set_ids.extend(scope.ids)
            elif isinstance(scope, AllScope):
                # If the minimum scope is AllScope, then at least one of the resources are unscoped. But there
                # can still be resources that are scoped to a dataset, so we check for those and add the ownership ACLs
                # for those datasets if they are write-protected.
                data_set_ids.extend(cls._get_data_set_ids(resources))

        dataset_owner: DataSetsAcl | None = None
        if write_protected_ids := cls._write_protected_datasets(crud.client, data_set_ids):
            dataset_owner = DataSetsAcl(actions=["OWNER"], scope=IDScope(ids=list(write_protected_ids)))

        if is_dry_run:
            read_acl: list[AclType] = []
            write_acl: list[AclType] = []
            for scope in minimum_scopes:
                read_acl.extend(crud.create_acl({"READ"}, scope))
                write_acl.extend(crud.create_acl({"WRITE"}, scope))

            if dataset_owner:
                write_acl.append(dataset_owner)
            is_write_acl_unknown = cls._resources_have_unresolved_data_set(resources)
            try:
                is_missing_read_acl = bool(crud.client.token.verify_acls(cls._dedupe_acls(read_acl)))
                is_missing_write_acl = bool(crud.client.token.verify_acls(cls._dedupe_acls(write_acl)))
            except SandboxUnavailableError:
                # Permissions cannot be inspected in a sandbox, so access is reported as unknown.
                return False, False, True
            return is_missing_read_acl, is_missing_write_acl, is_write_acl_unknown
        else:
            # Is not dry run
            read_write_acls: list[AclType] = []
            for scope in minimum_scopes:
                read_write_acls.extend(crud.create_acl({"READ", "WRITE"}, scope))
            if dataset_owner:
                read_write_acls.append(dataset_owner)
            try:
                missing = crud.client.token.verify_acls(cls._dedupe_acls(read_write_acls))
            except SandboxUnavailableError:
                return False, False, False
            if missing:
                raise crud.client.token.create_error(missing, action=f"deploy {crud.display_name}")
            return False, False, False

    @staticmethod
    def _dedupe_acls(acls: list[AclType]) -> list[AclType]:
        """Remove duplicate ACLs, preserving order.

        AclType models are not hashable, so we key on a stable JSON representation.
        """
        seen: set[str] = set()
        unique: list[AclType] = []
        for acl in acls:
            # ACL name is not included in the model_dump_json
            key = acl.acl_name + acl.model_dump_json()  # stable, includes acl_name + actions + scope
            if key not in seen:
                seen.add(key)
                unique.append(acl)
        return unique

    @staticmethod
    def _resources_have_unresolved_data_set(resources: list[T_RequestResource]) -> bool:
        return any(hasattr(resource, "data_set_id") and resource.data_set_id == DRY_RUN_ID for resource in resources)

    @classmethod
    def _get_data_set_ids(cls, resources: list[T_RequestResource]) -> list[int]:
        """Return the list of dataset ids that are referenced by the given resources."""
        data_set_ids: set[int] = set()
        for resource in resources:
            data_set_id = getattr(resource, "data_set_id", None)
            if isinstance(data_set_id, int) and data_set_id != DRY_RUN_ID:
                data_set_ids.add(data_set_id)
        return list(data_set_ids)

    @classmethod
    def _write_protected_datasets(cls, client: ToolkitClient, ids: list[int]) -> set[int]:
        """Return the set of dataset ids that are write-protected for the given client."""
        known_ids = [id_ for id_ in ids if id_ != DRY_RUN_ID]
        if not known_ids:
            return set()
        # We use cache_response=True to avoid making multiple requests for the same dataset ids as this is in a hot-loop.
        return {
            dataset.id
            for dataset in client.datasets.retrieve([InternalId(id=id_) for id_ in known_ids], cache_response=True)
            if dataset.write_protected is True
        }

    @classmethod
    def categorize_resources(
        cls,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        resource_by_id: dict[T_Identifier, ReadResource[T_RequestResource]],
        cdf_by_id: dict[T_Identifier, T_ResponseResource],
        console: Console | None = None,
        options: DeployOptions | None = None,
        is_delete: bool = False,
        is_data_resource: bool = False,
    ) -> ResourceToDeploy:
        options = options or DeployOptions("deploy", drop_data=False, force_update=False, verbose=False)
        resources = ResourceToDeploy[T_Identifier, T_RequestResource]()
        for identifier, resource in resource_by_id.items():
            if len(resource.source_files) > 1:
                first_file = resource.source_files[0]
                for filepath in resource.source_files[1:]:
                    resources.skipped.append(
                        Skipped(
                            identifier,
                            _DUPLICATED_IDENTIFIER.code,
                            filepath,
                            f"Identifier is not unique. Will use definition in {first_file.as_posix()}",
                        )
                    )
            # Persist as this is used in the deploy context.
            resources.missing_env_vars_by_id[identifier] = resource.missing_env_vars

            cdf_resource = cdf_by_id.get(identifier)

            if is_delete:
                if cdf_resource is None:
                    resources.skipped.append(
                        Skipped(
                            identifier,
                            code=_MISSING_RESOURCE.code,
                            source_file=resource.source_files[0],
                            reason=f"Will not delete {identifier!s} does not exist in CDF",
                        )
                    )
                    continue
                if not options.drop_data and is_data_resource:
                    resources.skipped.append(
                        Skipped(
                            identifier,
                            code=_NONEMPTY_RESOURCE.code,
                            source_file=resource.source_files[0],
                            reason=f"{identifier!s} has data and --drop-data flag is not set, skipping deletion to avoid data loss",
                        )
                    )
                    continue
                if not crud.support_drop:
                    resources.skipped.append(
                        Skipped(
                            identifier,
                            code=_UNSUPPORTED_REMOVAL.code,
                            source_file=resource.source_files[0],
                            reason=f"{crud.display_name.capitalize()!s} does not support deletion, skipping",
                        )
                    )
                    continue
                resources.to_delete.append(identifier)
            else:
                if cdf_resource is None:
                    resources.to_create.append(resource.request)
                    continue
                cdf_dict = crud.dump_resource(cdf_resource, resource.raw_dict)
                if not options.force_update and cdf_dict == resource.raw_dict:
                    resources.unchanged.append(identifier)
                    continue
                if crud.support_update:
                    resources.to_update.append(resource.request)
                elif is_data_resource:
                    resources.skipped.append(
                        Skipped(
                            identifier,
                            code=_NONEMPTY_RESOURCE.code,
                            source_file=resource.source_files[0],
                            reason=(f"{identifier!s} contains data and does not support updates."),
                        )
                    )
                else:
                    resources.to_delete.append(identifier)
                    resources.to_create.append(resource.request)
                if options.verbose:
                    if console is None:
                        console = crud.client.console
                    diff_str = "\n".join(to_diff(cdf_dict, resource.raw_dict))
                    for sensitive in crud.sensitive_strings(resource.request):
                        diff_str = diff_str.replace(sensitive, "********")
                    console.print(
                        ToolkitPanel(
                            diff_str,
                            title=f"{crud.display_name}: {identifier}",
                            expand=False,
                        )
                    )
        return resources

    @classmethod
    def deploy_dry_run(
        cls,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        resources: ResourceToDeploy[T_Identifier, T_RequestResource],
        is_missing_write_acl: bool,
        is_write_acl_unknown: bool,
        options: DeployOptions,
    ) -> DeploymentResult:
        created_ids, updated_ids, deleted_ids, unchanged_ids = cls._collect_resource_ids(crud, resources)

        is_container = isinstance(crud, ResourceContainerIO)
        if options.drop and crud.support_drop and (not is_container or options.drop_data):
            # If drop/drop_data arguments are passed, then we will delete and recreate resources.
            recreated = [*unchanged_ids, *updated_ids]
            created_ids = [*created_ids, *recreated]
            deleted_ids = [*deleted_ids, *recreated]
            updated_ids = []
            unchanged_ids = []

        return DeploymentResult(
            resource_name=crud.display_name,
            is_dry_run=True,
            skipped=resources.skipped,
            is_missing_write_acl=is_missing_write_acl,
            is_write_acl_unknown=is_write_acl_unknown,
            created_ids=created_ids,
            updated_ids=updated_ids,
            deleted_ids=deleted_ids,
            unchanged_ids=unchanged_ids,
        )

    @staticmethod
    def _format_able_to_deploy(result: DeploymentResult) -> str:
        if result.is_missing_write_acl:
            return "[red]No[/]"
        if result.is_write_acl_unknown:
            return "[yellow]Unknown[/]"
        return "[green]Yes[/]"

    @classmethod
    def deploy_resources(
        cls,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        resources: ResourceToDeploy[T_Identifier, T_RequestResource],
        skipped_cruds: Set[type[ResourceIO]],
        deploy_dir: Path | None = None,
        insights_by_resource: InsightsByResource | None = None,
    ) -> DeploymentResult:
        deleted_ids: list[T_Identifier] = []
        created_ids: list[T_Identifier] = []
        updated_ids: list[T_Identifier] = []
        action: Literal["create", "delete", "update", "upsert"] | None = None
        try:
            if resources.to_delete:
                action = "delete"
                deleted_ids = list(crud.delete(resources.to_delete))
            if isinstance(crud, ViewIO) and (resources.to_create and resources.to_update):
                # Since the upsert endpoint for views validates cross-references between views, we need to
                # to combine the create and update operations to avoid dependency errors in
                # case a view to be updated references a view to be created and vice versa.
                action = "upsert"
                to_create_ids = {crud.get_id(item) for item in resources.to_create}  # type: ignore[arg-type]
                to_upsert = [*resources.to_create, *resources.to_update]
                upserted_ids = list(crud.get_ids(crud.create(to_upsert)))
                created_ids = [id_ for id_ in upserted_ids if id_ in to_create_ids]
                updated_ids = [id_ for id_ in upserted_ids if id_ not in to_create_ids]
            else:
                if resources.to_create:
                    action = "create"
                    created_ids = list(crud.get_ids(crud.create(resources.to_create)))
                if resources.to_update:
                    action = "update"
                    updated_ids = list(crud.get_ids(crud.update(resources.to_update)))
        except ToolkitAPIError as error:
            cls._handle_deploy_error(error, action, crud, resources, skipped_cruds, deploy_dir, insights_by_resource)
        except ValidationError as error:
            cls._handle_validation_error(error, action, crud, resources.to_create + resources.to_update, deploy_dir)

        return DeploymentResult(
            resource_name=crud.display_name,
            is_dry_run=False,
            skipped=resources.skipped,
            is_missing_write_acl=False,
            # We know that the ID types are correct here.
            created_ids=created_ids,  # ty: ignore[invalid-argument-type]
            updated_ids=updated_ids,  # ty: ignore[invalid-argument-type]
            deleted_ids=deleted_ids,  # ty: ignore[invalid-argument-type]
            unchanged_ids=resources.unchanged,  # ty: ignore[invalid-argument-type]
        )

    @classmethod
    def _collect_resource_ids(
        cls,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        resources: ResourceToDeploy[T_Identifier, T_RequestResource],
    ) -> tuple[list[Identifier], list[Identifier], list[Identifier], list[Identifier]]:
        created_ids: list[Identifier] = []
        created_ids.extend(crud.get_id(resource) for resource in resources.to_create)
        updated_ids: list[Identifier] = []
        updated_ids.extend(crud.get_id(resource) for resource in resources.to_update)
        deleted_ids: list[Identifier] = []
        deleted_ids.extend(resources.to_delete)
        unchanged_ids: list[Identifier] = []
        unchanged_ids.extend(resources.unchanged)
        return created_ids, updated_ids, deleted_ids, unchanged_ids

    @classmethod
    def _handle_deploy_error(
        cls,
        error: ToolkitAPIError,
        action: Literal["create", "delete", "update", "upsert"] | None,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        resources: ResourceToDeploy[T_Identifier, T_RequestResource],
        skipped_cruds: Set[type[ResourceIO]],
        deploy_dir: Path | None = None,
        insights_by_resource: InsightsByResource | None = None,
    ) -> None:
        if action is None:
            raise RuntimeError("Bug in Toolkit. No action to perform but got API error.") from error
        if error_message := cls._missing_environment_variables(crud, resources, action):
            raise cls._get_resource_exception(action)(error_message) from error

        suffix = ""
        if deploy_dir:
            deploy_dir.mkdir(parents=True, exist_ok=True)
            ensure_ignored(deploy_dir)
            filepath = deploy_dir / f"{sanitize_filename(datetime.now(UTC).isoformat())}.json"
            suffix = (
                f"\nThe request body and response has been written to {filepath.as_posix()} for debugging purposes."
            )
            json_str = json.dumps(error.as_debug_dict(), indent=2, sort_keys=False)
            for item in resources.to_create + resources.to_update:
                for string in crud.sensitive_strings(item):
                    json_str = json_str.replace(string, "********")
            filepath.write_text(json_str, encoding="utf-8")

        api_error = f"Failed to {action} {crud.display_name} due to API error: {error.message}."
        if skipped_cruds:
            error_message = (
                f"{api_error}\n    This is likely due to missing dependencies on "
                f"{humanize_collection([crud.display_name for crud in skipped_cruds])} which were "
                f"skipped based on the include filter.{suffix}"
            )
        elif insights_by_resource and (
            related_insights := cls._get_related_error_or_warnings(
                insights_by_resource, list(resources.get_ids(crud, action)), crud.as_resource_type()
            )
        ):
            cls._display_related_insights(crud.client.console, related_insights, action, crud.display_name)
            error_message = (
                f"{api_error}\n    Likely causes detected during build are shown in the panel above.{suffix}"
            )
        else:
            error_message = f"{api_error}{suffix}"
        raise cls._get_resource_exception(action)(error_message) from error

    @classmethod
    def _display_related_insights(
        cls,
        console: Console,
        related_insights: list[BuildError | BuildWarning],
        action: str,
        display_name: str,
    ) -> None:
        """Render the build insights related to a failed deployment in a prominent panel.

        The panel highlights each insight's message, code and source location, and - when a
        suggested fix is available - shows it prominently so it does not get lost in the surrounding
        output. The internal severity is intentionally omitted as it has no meaning for the user.
        """
        insight_count = len(related_insights)
        plural = "s" if insight_count != 1 else ""
        sections: list[RenderableType] = [
            ToolkitPanelSection(
                description=(
                    f"The failed {action} is likely caused by the following {insight_count} "
                    f"cause{plural} produced during [bold]build[/]:"
                )
            )
        ]
        for insight in related_insights:
            lines: list[RenderableType] = [
                f"[bold]{escape(insight.message)}[/]",
                f"[dim]Code:[/] {escape(insight.code)}",
                f"[dim]Source:[/] {escape(insight.display_source)}",
            ]
            if insight.fix:
                lines.append(
                    f"[bold {AuraColor.GREEN.rich}]Suggested fix:[/] [{AuraColor.GREEN.rich}]{escape(insight.fix)}[/]"
                )
            sections.append(
                ToolkitPanelSection(content=[hanging_indent("✗", Group(*lines), marker_style=AuraColor.RED.rich)])
            )

        console.print(
            ToolkitPanel(
                Group(*sections),
                title=f"Insights related to failed {action} of {display_name}",
                border_style=AuraColor.AMBER.rich,
            )
        )

    @classmethod
    def _get_related_error_or_warnings(
        cls,
        insights_by_resource: InsightsByResource,
        identifier: list[Identifier],
        resource_type: ResourceType,
    ) -> list[BuildError | BuildWarning]:
        seen: set[int] = set()
        related_insights: list[BuildError | BuildWarning] = []
        for resource_id in identifier:
            key = (resource_type, resource_id)
            if key in insights_by_resource:
                for insight in insights_by_resource[key]:
                    if id(insight) not in seen and isinstance(insight, BuildError | BuildWarning):
                        seen.add(id(insight))
                        related_insights.append(insight)
        return related_insights

    @classmethod
    def _handle_validation_error(
        cls,
        error: ValidationError,
        action: Literal["retrieve", "create", "delete", "update", "upsert"] | None,
        crud: ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any],
        resources: Sequence[T_RequestResource],
        deploy_dir: Path | None = None,
    ) -> None:
        if action is None:
            raise RuntimeError("Bug in Toolkit. No action to perform but got Validation error.") from error

        suffix = ""
        if deploy_dir:
            deploy_dir.mkdir(parents=True, exist_ok=True)
            ensure_ignored(deploy_dir)
            filepath = deploy_dir / f"{sanitize_filename(datetime.now(UTC).isoformat())}.json"
            suffix = f"\nThe error details has been written to {filepath.as_posix()} for debugging purposes."
            json_str = json.dumps(list(error.errors()), indent=2, sort_keys=False)
            for resource in resources:
                for string in crud.sensitive_strings(resource):
                    json_str = json_str.replace(string, "********")
            filepath.write_text(json_str, encoding="utf-8")

        error_message = f"Failed to {action} {crud.display_name} due to unexpected CDF API response: {error}.{suffix}"
        raise cls._get_resource_exception(action)(error_message) from error

    @classmethod
    def _missing_environment_variables(
        cls, crud: ResourceIO, resources: ResourceToDeploy, action: Literal["create", "delete", "update", "upsert"]
    ) -> str | None:
        item_ids = resources.get_ids(crud, action)
        match = set(item_ids) & set(resources.missing_env_vars_by_id)
        if not match:
            return None
        missing_variables = [variable for id in match for variable in resources.missing_env_vars_by_id[id]]
        if not missing_variables:
            return None
        variables_str = escape(humanize_collection(missing_variables))
        suffix = "s" if len(missing_variables) > 1 else ""
        return f"\n  {HINT_LEAD_TEXT}This is likely due to missing environment variable{suffix}: {variables_str}"

    @classmethod
    def _get_resource_exception(
        cls, action: Literal["create", "retrieve", "update", "delete", "upsert"]
    ) -> type[ToolkitError]:
        return {
            "update": ResourceUpdateError,
            "delete": ResourceDeleteError,
            "create": ResourceCreationError,
            "upsert": ResourceUpsertError,
            "retrieve": ResourceRetrievalError,
        }[action]

    def _merge_clean_results(
        self, results: Sequence[DeploymentResult], clean_results: Sequence[DeploymentResult]
    ) -> None:
        """Merge results from the clean operation into the deploy results.

        This modifies `results` in place, adding counts from `other` (typically the clean/delete operation).
        Results are matched by resource_name.
        """
        other_by_name = {result.resource_name: result for result in clean_results}
        for result in results:
            if other_result := other_by_name.get(result.resource_name):
                result += other_result

    @classmethod
    def _display_results(
        cls, results: Sequence[DeploymentResult], operation: str, console: Console, verbose: bool
    ) -> None:
        if not results:
            console.print(
                ToolkitPanel(
                    f"No resources were {operation}ed.",
                    title=f"{operation.title()} summary",
                )
            )
            return

        is_dry_run = results[0].is_dry_run
        panel_title = f"{operation.title()} summary"
        if is_dry_run:
            panel_title += " [dim](dry run)[/]"

        table = ToolkitTable()
        table.add_column("Resource", style="cyan")
        if is_dry_run:
            table.add_column("Would create", justify="right", style="green")
            table.add_column("Would update", justify="right", style="yellow")
            table.add_column("Would delete", justify="right", style="red")
        else:
            table.add_column("Created", justify="right", style="green")
            table.add_column("Updated", justify="right", style="yellow")
            table.add_column("Deleted", justify="right", style="red")
        table.add_column("Unchanged", justify="right", style="dim")
        table.add_column("Skipped", justify="right", style="yellow")
        table.add_column("Total", justify="right", style="cyan")
        if is_dry_run:
            table.add_column(f"Able to {operation}", justify="right")

        total = DeploymentResult(
            "All",
            is_dry_run=is_dry_run,
            created_ids=[],
            deleted_ids=[],
            updated_ids=[],
            unchanged_ids=[],
            skipped=[],
            is_missing_write_acl=False,
        )
        for result in results:
            if result.is_missing_read_acl:
                resource_name = f"[red]{result.resource_name}[/]"
            else:
                resource_name = result.resource_name
            row = [
                resource_name,
                str(result.created_count),
                str(result.updated_count),
                str(result.deleted_count),
                str(result.unchanged_count),
                str(result.skipped_count),
                str(result.total_count),
            ]
            if is_dry_run:
                row.append(cls._format_able_to_deploy(result))
            table.add_row(*row)
            total += result

        if len(results) > 1:
            table.add_section()
            last_row = [
                f"[bold]{total.resource_name}[/]",
                f"[bold]{total.created_count}[/]",
                f"[bold]{total.updated_count}[/]",
                f"[bold]{total.deleted_count}[/]",
                f"[bold]{total.unchanged_count}[/]",
                f"[bold]{total.skipped_count}[/]",
                f"[bold]{total.total_count}[/]",
            ]
            if is_dry_run:
                last_row.append(cls._format_able_to_deploy(total))
            table.add_row(*last_row)

        sections: list[RenderableType] = [ToolkitPanelSection(content=[table.as_panel_detail()])]

        if warning_rows := cls._warning_rows(results):
            sections.append(ToolkitPanelSection(title="Warnings", content=warning_rows))

        if total.skipped and not verbose:
            most_common = Counter(skip.code for skip in total.skipped).most_common(n=3)
            sections.append(
                ToolkitPanelSection(
                    description=(
                        f"{HINT_LEAD_TEXT}A total of {total.skipped_count} resources were skipped during {operation}. "
                        f"The most common reasons were: {', '.join(f'{code} ({count} occurrences)' for code, count in most_common)}. "
                        "Use --verbose to list each resource and its outcome."
                    )
                )
            )

        console.print(ToolkitPanel(Group(*sections), title=panel_title))
        if verbose:
            cls._print_verbose_resources(results, is_dry_run, console)

    @classmethod
    def _warning_rows(cls, results: Sequence[DeploymentResult]) -> list[RenderableType]:
        return [cls._render_warning(warning) for result in results for warning in result.warnings]

    @staticmethod
    def _render_warning(warning: DeployWarning) -> RenderableType:
        lines: list[RenderableType] = [
            Text.assemble((warning.heading, "bold"), (f"  [{warning.code}]", "dim")),
            Text(warning.display_location, style=f"underline {AuraColor.SKY.rich}"),
            Text(warning.message),
        ]
        if warning.fix:
            lines.append(hanging_indent("→", Text(warning.fix), marker_style=AuraColor.GREEN.rich))
        return hanging_indent("!", Group(*lines), marker_style="yellow")

    # Outcome order puts the long unchanged list last so creates, updates, deletes, and skips stay visible.
    _VERBOSE_OUTCOMES: tuple[tuple[str, str, str], ...] = (
        ("created", "green", "+"),
        ("updated", "yellow", "~"),
        ("deleted", "red", "-"),
        ("skipped", "yellow", "!"),
        ("unchanged", "dim", "·"),
    )

    @classmethod
    def _print_verbose_resources(cls, results: Sequence[DeploymentResult], is_dry_run: bool, console: Console) -> None:
        blocks: list[RenderableType] = []
        for result in results:
            section = cls._verbose_resource_section(result, is_dry_run)
            if section is None:
                continue
            if blocks:
                blocks.append("")
            blocks.append(section)
        if not blocks:
            return
        title = "Resources"
        if is_dry_run:
            title += " [dim](dry run)[/]"
        console.print(ToolkitPanel(Group(*blocks), title=title, expand=True))

    @classmethod
    def _verbose_resource_section(cls, result: DeploymentResult, is_dry_run: bool) -> ToolkitPanelSection | None:
        content = cls._verbose_outcome_rows(result, is_dry_run)
        if not content:
            return None
        style = "red" if result.is_missing_read_acl else "cyan"
        return ToolkitPanelSection(title=f"[{style}]{escape(result.resource_name)}[/]", content=content)

    @classmethod
    def _verbose_outcome_rows(cls, result: DeploymentResult, is_dry_run: bool) -> list[RenderableType]:
        ids_by_status: dict[str, Sequence[Identifier]] = {
            "created": result.created_ids,
            "updated": result.updated_ids,
            "deleted": result.deleted_ids,
            "unchanged": result.unchanged_ids,
        }
        rows: list[RenderableType] = []
        for status, style, marker in cls._VERBOSE_OUTCOMES:
            label = cls._verbose_status_label(status, is_dry_run)
            if status == "skipped":
                if result.skipped:
                    rows.append(cls._verbose_status_grid(label, style, marker, len(result.skipped), Text("")))
                    rows.extend(cls._skipped_rows(result.skipped))
                continue
            identifiers = ids_by_status[status]
            if identifiers:
                rows.append(cls._verbose_identifier_row(label, style, marker, identifiers))
        return rows

    @staticmethod
    def _verbose_status_label(status: str, is_dry_run: bool) -> str:
        if is_dry_run and status in {"created", "updated", "deleted"}:
            return f"would {status.removesuffix('d')}"
        return status

    @classmethod
    def _verbose_identifier_row(
        cls, label: str, style: str, marker: str, identifiers: Sequence[Identifier]
    ) -> RenderableType:
        text = Text(overflow="fold")
        for index, identifier in enumerate(sorted(str(identifier) for identifier in identifiers)):
            if index:
                text.append(" · ", style="dim")
            text.append(identifier)
        return cls._verbose_status_grid(label, style, marker, len(identifiers), text)

    @staticmethod
    def _verbose_status_grid(label: str, style: str, marker: str, count: int, detail: RenderableType) -> Table:
        grid = Table.grid(padding=(0, 1), expand=True)
        grid.add_column(width=15, no_wrap=True, overflow="ellipsis")
        grid.add_column(width=6, justify="right", style="dim", no_wrap=True)
        grid.add_column(ratio=1, overflow="fold")
        grid.add_row(f"[{style}]{marker} {label}[/]", str(count), detail)
        return grid

    @classmethod
    def _skipped_rows(cls, skipped: Sequence[Skipped[Identifier]]) -> list[RenderableType]:
        return [
            hanging_indent(
                "!",
                f"[bold]{escape(str(skip.id))}[/] {escape(skip.source_file.as_posix())} "
                f"[{escape(skip.code)}] {escape(skip.reason)}",
                marker_style="yellow",
            )
            for skip in sorted(skipped, key=lambda item: (item.code, str(item.id)))
        ]

    @classmethod
    def _track_deployment_result(
        cls, tracker: Tracker, client: ToolkitClient, results: Sequence[DeploymentResult], operation: str
    ) -> None:
        if not results:
            return

        is_dry_run = results[0].is_dry_run

        resource_stats = [
            ResourceDeploymentStat(
                resource_name=result.resource_name,
                created=result.created_count,
                updated=result.updated_count,
                deleted=result.deleted_count,
                unchanged=result.unchanged_count,
                skipped=result.skipped_count,
                total=result.total_count,
            )
            for result in results
        ]

        event = DeploymentTracking(
            is_dry_run=is_dry_run,
            operation=operation,
            resource_types=[result.resource_name for result in results],
            resource_stats=resource_stats,
            total_created=sum(r.created_count for r in results),
            total_updated=sum(r.updated_count for r in results),
            total_deleted=sum(r.deleted_count for r in results),
            total_unchanged=sum(r.unchanged_count for r in results),
            total_skipped=sum(r.skipped_count for r in results),
            total_resources=sum(r.total_count for r in results),
            resource_type_count=len(results),
        )
        tracker.track(event, client)

    @classmethod
    def _find_raw_tables(cls, build_lineage: BuildLineage) -> Mapping[RawTableSelector, list[Path]]:
        selections: dict[RawTableSelector, list[Path]] = defaultdict(list)
        for module in build_lineage.module_lineage:
            for resource in module.resource_lineage:
                if (
                    resource.type.resource_folder == RawTableIO.folder_name
                    and resource.type.kind == RawTableIO.kind
                    and isinstance(resource.identifier, RawTableId)
                ):
                    for file_type in ["csv", "parquet"]:
                        if (data_file := resource.source_file.with_suffix(f".{file_type}")).is_file():
                            key_col = cls._detect_key_column(data_file)
                            selections[
                                RawTableSelector(
                                    table=SelectedTable(
                                        db_name=resource.identifier.db_name, table_name=resource.identifier.name
                                    ),
                                    key=key_col,
                                )
                            ].append(data_file)
        return selections

    @staticmethod
    def _detect_key_column(data_file: Path) -> str | None:
        """Return the key column name if the file follows the v1 naming convention.

        Preserves v1 behaviour: if the first column is named 'key' the value from
        that column is used as the RAW row key, matching what v1 did with
        ``insert_dataframe`` (which treats the DataFrame index as the row key after
        ``set_index("key")``).  Returns ``None`` when the convention is not met so
        that the upload path falls back to generating a UUID per row.
        """
        if data_file.suffix == ".csv":
            try:
                with data_file.open(encoding="utf-8", newline="") as fh:
                    header = next(csv.reader(fh), [])
                if header and header[0] == "key":
                    return "key"
            except (OSError, csv.Error):
                pass
        elif data_file.suffix == ".parquet":
            try:
                import pyarrow as pa
                import pyarrow.parquet as pq

                names = pq.read_schema(data_file).names
                if names and names[0] == "key":
                    return "key"
            except (ImportError, OSError, pa.ArrowException):
                pass
        return None

    @classmethod
    def _display_deprecation_warning(cls, raw_files: Mapping[RawTableSelector, list[Path]], console: Console) -> None:
        raw_table_count = len(raw_files)
        file_count = sum(len(files) for files in raw_files.values())
        plural_t = "" if raw_table_count == 1 else "s"
        plural_f = "" if file_count == 1 else "s"
        console.print(
            ToolkitPanel(
                Group(
                    ToolkitPanelSection(
                        description=f"[bold]{raw_table_count}[/] raw table{plural_t} from [bold]{file_count}[/] file{plural_f}."
                    ),
                    ToolkitPanelSection(
                        description=(
                            "Support for deploying raw tables through the deploy command will be removed in a future release. "
                            "Please migrate your raw tables to use the new data plugin. See the documentation for more details."
                        )
                    ),
                ),
                title="Deprecation warning",
                border_style=AuraColor.AMBER.rich,
            )
        )
