import os
import re
import shutil
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from itertools import zip_longest
from pathlib import Path
from typing import Any, ClassVar, Literal, cast

import questionary
import yaml
from pydantic import ValidationError
from pydantic.alias_generators import to_camel
from questionary import Choice
from rich.console import Console, Group, RenderableType
from rich.markup import escape
from rich.padding import Padding
from rich.progress import Progress
from rich.text import Text

from cognite_toolkit._cdf_tk.cdf_toml import CDFToml
from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import Identifier
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand
from cognite_toolkit._cdf_tk.commands.build_v2._module_parser import ModuleParser
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import (
    BuildFolder,
    BuildInput,
    BuildLineage,
    BuildParameters,
    BuildVariable,
    BuiltModule,
    ConfigYAML,
    Module,
    ModuleDirectory,
    SuccessfulReadYAMLFile,
)
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._build import (
    UNRESOLVED_VARIABLE_PATTERN,
    BuiltResource,
    ConfigFile,
    PostBuildParameters,
    ValidationResultList,
)
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._config import DeployProtection
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._module import (
    SUPPORTS_VARIABLE_REPLACEMENT,
    FailedReadYAMLFile,
    IgnoredFile,
    ModuleId,
    ModuleScanResult,
    ReadResource,
    ReadYAMLFile,
)
from cognite_toolkit._cdf_tk.constants import (
    BUILD_FOLDER_ENCODING,
    BUILD_MODULE_ARG,
    EXCL_FILES,
    HINT_LEAD_TEXT,
    MODULES,
)
from cognite_toolkit._cdf_tk.data_classes import CommandDisplay, OutputFormat
from cognite_toolkit._cdf_tk.data_classes._insights import (
    BuildError,
    BuildWarning,
    Insight,
    InsightDefinition,
    InsightList,
    InsightListAdapter,
    Recommendation,
)
from cognite_toolkit._cdf_tk.data_classes._tracking_info import BuildTracking, ResourceBuildStat
from cognite_toolkit._cdf_tk.data_classes._types import AbsoluteFilePath, RelativeDirPath, ValidationType
from cognite_toolkit._cdf_tk.exceptions import (
    ToolkitFileNotFoundError,
    ToolkitNotADirectoryError,
    ToolkitValidationError,
    ToolkitValueError,
)
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.resource_ios import RESOURCE_BASE_IO_BY_FOLDER_NAME, ResourceIO
from cognite_toolkit._cdf_tk.resource_ios._base_ios import (
    BaseResourceIO,
    FailedReadExtra,
    ReadExtra,
    ResourceFileIO,
    ResourceType,
    SuccessExtra,
)
from cognite_toolkit._cdf_tk.rule_registry import ErrorRule, WarningRule
from cognite_toolkit._cdf_tk.ui import AuraColor, ToolkitPanel, ToolkitPanelSection, ToolkitTable, hanging_indent
from cognite_toolkit._cdf_tk.utils import (
    calculate_directory_hash,
    calculate_hash,
    humanize_collection,
    safe_write,
    tmp_build_directory,
)
from cognite_toolkit._cdf_tk.utils.file import (
    YamlPosition,
    read_yaml_content,
    relative_to_if_possible,
    safe_rmtree,
    yaml_error_position,
    yaml_positions,
    yaml_safe_dump,
)
from cognite_toolkit._cdf_tk.utils.git_helpers import Git
from cognite_toolkit._cdf_tk.utils.hashing import calculate_hash_multi_file
from cognite_toolkit._cdf_tk.validation import (
    INVALID_FIELD,
    UNRECOGNIZED_FIELD,
    UNRECOGNIZED_VALUE,
    ValidationMessage,
    humanize_validation_error,
    humanize_validation_error_categorized,
)
from cognite_toolkit._cdf_tk.yaml_classes import ToolkitResource

SelectionSource = Literal["cli-arg", "config", "interactive"]

# Precompiled once at import time so it isn't recompiled/looked up per file when
# scanning 100s of resource files. Matches e.g. "# rules: ignore[UNGOVERNED-RESOURCE, INVALID-REFERENCED-RESOURCE]".
_IGNORE_RULE_PATTERN = re.compile(r"#\s*rules?\s*:\s*ignore\s*\[([^\]]*)\]")


_MISSING_FILE_SUFFIX = WarningRule(
    code="MISSING-FILE-SUFFIX",
    resource_types=("All",),
    context="Build",
    reported_when="The filename has no resource-type suffix, so the Cognite Toolkit skips the file.",
)
_INVALID_FILE_SUFFIX = ErrorRule(
    code="INVALID-FILE-SUFFIX",
    resource_types=("All",),
    context="Build",
    reported_when="The resource type in the filename is unknown for the folder.",
)
_UNREADABLE_FILE = ErrorRule(
    code="UNREADABLE-FILE",
    resource_types=("All",),
    context="Build",
    reported_when="The Cognite Toolkit can't read the file, or can't read the identifier of a resource in the file.",
)
_INVALID_FILE_CONTENT = ErrorRule(
    code="INVALID-FILE-CONTENT",
    resource_types=("All",),
    context="Build",
    reported_when="The YAML file is empty, or the Cognite Toolkit can't parse it.",
)
_VALIDATION_WARNING_RULES: dict[str, WarningRule] = {
    rule.code: rule for rule in (UNRECOGNIZED_FIELD, UNRECOGNIZED_VALUE)
}


class BuildV2Command(ToolkitCommand):
    def build(
        self,
        parameters: BuildParameters,
        context: Literal["stand-alone", "integrated"] = "stand-alone",
        post_parameters: PostBuildParameters | None = None,
        client: ToolkitClient | None = None,
        display: CommandDisplay = CommandDisplay(),
    ) -> BuildFolder:
        """Builds modules from the source system and returns the results.

        Args:
            parameters: The build parameters.
            context: The context in which the build is being run. "stand-alone" means the build is being run as a standalone command,
                while "integrated" means the build is being run as part of a larger command (e.g. build, dry-run, validate).
            post_parameters: The post-build parameters, including whether to write insights and lineage, and whether to enforce rules. Only used when context is "stand-alone".
            client: The ToolkitClient to use for validation. If None, no validation that depends on
                the client will be performed.
            display: The display options for the build command.
        Returns:
            BuildFolder: The result of the build, including the source files, source modules, and build folder.

        """
        console = self.create_console(client, display.output_format)

        # Track build duration
        build_start_time = datetime.now(UTC)

        with display.output_format.human_output_to_stderr():
            self.validate_build_parameters(parameters, console, sys.argv)

            module_scan_result, selection_source, build_files = self.read_filesystem_and_find_modules(
                parameters.organization_dir,
                parameters.config_yamls,
                parameters.user_selected_modules,
                parameters.operation,
            )

            # With JSON output, the module summary is part of the JSON document.
            if display.header and not display.output_format.is_json:
                self._display_module_sources(
                    module_scan_result, console, parameters.verbose, selection_source, parameters.config_file_name
                )

            self._prepare_build_directory(parameters.build_dir)
            with display.progress_bar(console) as progress:
                built_modules = self._build_modules(
                    module_scan_result.modules, parameters.build_dir.resolve(), progress
                )

        build_folder = BuildFolder(
            organization_dir=parameters.organization_dir.resolve(),
            build_dir=parameters.build_dir.resolve(),
            built_modules=built_modules,
            all_variables=module_scan_result.all_variables,
            started_at=build_start_time,
            finished_at=datetime.now(UTC),
            deploy_branch=build_files.deploy_branch if build_files else None,
            deploy_protection=build_files.deploy_protection if build_files else None,
            config_hash=calculate_hash_multi_file(parameters.config_yamls, shorten=True)
            if parameters.config_yamls
            else None,
        )

        if context == "integrated":
            return build_folder

        self.post_build(
            build_folder,
            ValidationResultList(),
            client,
            post_parameters,
            console,
            display.results,
            parameters.verbose,
            display.output_format,
        )
        return build_folder

    @classmethod
    def create_console(cls, client: ToolkitClient | None, output_format: OutputFormat = OutputFormat.human) -> Console:
        if output_format.is_json:
            return output_format.create_console()
        return client.console if client else Console(markup=True)

    def post_build(
        self,
        build_folder: BuildFolder,
        validation_results: ValidationResultList,
        client: ToolkitClient | None = None,
        parameters: PostBuildParameters | None = None,
        console: Console | None = None,
        display: bool = True,
        verbose: bool = False,
        output_format: OutputFormat = OutputFormat.human,
    ) -> None:
        """Performs post-build actions:

        - Writes insights to the build folder if requested.
        - Writes lineage to the build folder if requested.
        - Tracks build results to Mixpanel if a client is provided.
        - Enforces rules if requested.
        - Displays insights and build summary if requested.

        Args:
            build_folder: The result of the build, including the source files, source modules, and build folder.
            validation_results: The results of the validation, if any.
            client: The ToolkitClient to use for tracking build results.
            parameters: The post-build parameters, including whether to write insights and lineage, and whether to enforce rules.
            console: The console to use for displaying insights and build summary.
            display: Whether to display insights and build summary in the console.
            verbose: Whether to display verbose output in the console.
            output_format: The format to display the insights and build summary in.

        Returns:

        """
        console = console or self.create_console(client, output_format)
        parameters = parameters or PostBuildParameters()

        # We report all insights in Mixpanel, but only display to the user the insights they have not ignored.
        found_insights = build_folder.module_insights + [
            insight for result in validation_results for insight in result.insights
        ]
        report_insights = self._filter_to_reported_insights(
            found_insights, build_folder.rules_ignored_by_source, parameters.rules_ignore
        )

        insight_path = build_folder.build_dir / f"insights.{parameters.insight_format}"
        if display and output_format.is_json:
            output_format.write(self._build_summary_as_json(build_folder, validation_results, report_insights))
        elif display:
            self.display_insights(report_insights, insight_path, console, verbose)
            self._display_build_summary(build_folder, validation_results, report_insights, console, verbose)

        self._track_build_results(build_folder, found_insights, client)

        # We write all found insights to the build folder, even if they are ignored by the user.
        # This is so that they can be used in the deploy command to improve error messages when the API
        # fails to deploy a resource.
        self._write_results(
            found_insights, build_folder, parameters, insight_path, client.config.project if client else None
        )

        if parameters.rules_enforce:
            self._enforce_rules(report_insights)

    @classmethod
    def _filter_to_reported_insights(
        cls, found_insights: InsightList, local_ignores_by_file: dict[Path, set[str]], global_ignores: set[str]
    ) -> InsightList:
        """Filters the tracked insights to only include those that are not ignored by the user, either globally or locally."""
        return InsightList(
            [
                insight
                for insight in found_insights
                if insight.code not in global_ignores
                and insight.code not in local_ignores_by_file.get(insight.source_file, set())
                and (not insight.alpha or Flags.ALPHA_RULES.is_enabled())
            ]
        )

    @classmethod
    def _enforce_rules(cls, violations: InsightList) -> None:
        """Fails the build when blocking rule violations are found.

        Args:
            violations: The insights reported to the user (already filtered for ignored rules).

        Raises:
            ToolkitValidationError: If any blocking rule violations are found, with a summary of the violations.
        """
        if not violations:
            return
        counts_by_code = Counter(insight.code or "UNDEFINED" for insight in violations)
        raise ToolkitValidationError(
            f"Build failed due to rule enforcement. Found {len(violations)} blocking rule violation(s) "
            f"across {len(counts_by_code)} rule code(s). See the insights above for details."
        )

    @classmethod
    def read_filesystem_and_find_modules(
        cls,
        organization_dir: Path,
        config_yamls: list[Path] | None = None,
        user_selected_modules: list[str] | None = None,
        operation: str | None = None,
    ) -> tuple[ModuleScanResult, SelectionSource, BuildInput]:
        """Reads the file system to find the YAML files to build along with config.<name>.yaml if it exists,
        and then finds the modules to build.

        Returns:
            A tuple containing the ModuleScanResult and the SelectionSource indicating how the modules were selected (from user input, config file, or interactive selection).
        """
        build_files = cls._read_file_system(organization_dir, config_yamls, user_selected_modules)

        if user_selected_modules:
            selection_source: SelectionSource = "cli-arg"
        elif build_files.config_files and any(config_file.selected_modules for config_file in build_files.config_files):
            selection_source = "config"
        else:
            selection_source = "interactive"

        module_scan_result = cls._find_modules(build_files, operation or "build")
        return module_scan_result, selection_source, build_files

    @classmethod
    def select_module(
        cls,
        organization_dir: Path,
        selected_module: str | None = None,
        operation: str | None = None,
        allow_creation: bool = False,
        module_scan_result: ModuleScanResult | None = None,
    ) -> ModuleDirectory:
        if module_scan_result is None:
            results, *_ = cls.read_filesystem_and_find_modules(
                organization_dir,
                user_selected_modules=[selected_module] if selected_module else [f"{MODULES}/"],
                operation=operation,
            )
        else:
            results = module_scan_result
        if errors := results.non_existing_module_names:
            error = errors[0]
            raise ToolkitValueError(
                f"Module '{error.name}' does not exist in the organization directory '{organization_dir}'."
                f"Did you mean one of these? {humanize_collection(error.closest_matches)}"
            )
        if results.modules and selected_module is not None:
            return results.modules[0]

        choices = [Choice(title=module.id.as_posix(), value=module) for module in results.modules]
        if allow_creation:
            choices.append(Choice(title="Create a new module", value="NEW"))
        if not choices:
            raise ToolkitValueError(
                f"No modules found to {operation or 'build'} in the organization directory '{organization_dir}'."
            )
        selected = questionary.select(f"Select a module to {operation or 'build'}:", choices=choices).unsafe_ask()
        if selected is None:
            raise ToolkitValueError("Module selection cancelled by user.")
        if selected == "NEW":

            def _validate_new_module_path(u: str) -> bool | str:
                if not u:
                    return "Please enter a module path."
                try:
                    (organization_dir / MODULES / Path(u)).resolve().relative_to((organization_dir / MODULES).resolve())
                except ValueError:
                    return "Module path must be inside the modules directory."
                relative = (Path(MODULES) / Path(u)).as_posix()
                _, error = cls._validate_user_module(relative, organization_dir)
                # A path that does not yet exist is expected here (we are creating it),
                # so only surface non-existence-related errors.
                if error and "does not exist" not in error:
                    return error
                return True

            user_type_path = questionary.text(
                f"Enter the relative path to the new module {organization_dir}/{MODULES}:",
                validate=_validate_new_module_path,
            ).unsafe_ask()
            if not user_type_path:
                raise ToolkitValueError("No module path provided.")
            new_module_path = organization_dir / MODULES / Path(user_type_path)
            new_module_path.mkdir(parents=True, exist_ok=True)
            return ModuleDirectory(id=new_module_path.relative_to(organization_dir), path=new_module_path)
        return selected

    def tmp_build(
        self,
        organization_dir: Path,
        config_yaml: Path | None = None,
        client: ToolkitClient | None = None,
        output_format: OutputFormat = OutputFormat.human,
    ) -> BuildLineage:
        """Build modules to a temporary directory and cache lineage for incremental rebuilds.

        On the first run, all selected modules are built and lineage is written to
        ``build_cache.yaml`` (or ``build_cache.<env>.yaml`` when a config file is used).
        Subsequent runs compare module directory hashes against the cache and only rebuild
        modules that have changed since the last run. If a config YAML is passed and its
        content has changed, the entire cache is invalidated and all modules are rebuilt.
        """
        console = self.create_console(client, output_format)
        self.validate_build_parameters(
            BuildParameters(organization_dir=organization_dir, config_yamls=[config_yaml] if config_yaml else None),
            console,
            sys.argv,
        )

        organization_dir = organization_dir.resolve()
        config_yaml_path = config_yaml.resolve() if config_yaml else None
        base_parameters = BuildParameters(
            organization_dir=organization_dir,
            config_yamls=[config_yaml_path] if config_yaml_path else None,
            user_selected_modules=[f"{MODULES}/"],
        )

        cache_path = self._build_cache_path(organization_dir, config_yaml_path)
        cached_lineage: BuildLineage | None = None
        if cache_path.exists():
            try:
                cached_lineage = BuildLineage.from_yaml_file(cache_path)
            except ToolkitValidationError:
                # For example, a cache written by an older Toolkit version. Rebuilding replaces it.
                cached_lineage = None

        needs_rebuild, has_deletions = self._modules_needing_rebuild(base_parameters, cached_lineage)
        if needs_rebuild is not None and not needs_rebuild and cached_lineage is not None:
            # There is a cached lineage file,
            if has_deletions:
                lineage = self._merge_build_lineage(cached_lineage, None)
                safe_write(cache_path, lineage.to_yaml())
                return lineage
            return cached_lineage

        with tmp_build_directory() as build_dir:
            if needs_rebuild is None:
                user_selected_modules = [f"{MODULES}/"]
            else:
                user_selected_modules = [module_path.as_posix() for module_path in needs_rebuild]

            build_parameters = BuildParameters(
                organization_dir=organization_dir,
                build_dir=build_dir,
                config_yamls=[config_yaml_path] if config_yaml_path else [],
                user_selected_modules=user_selected_modules,
            )
            build_folder = self.build(
                build_parameters,
                context="stand-alone",
                client=client,
                display=CommandDisplay(header=False, results=False, output_format=output_format),
            )
            cdf_project = client.config.project if client else None
            lineage = BuildLineage.from_build(
                build_folder, cdf_project, [config_yaml_path] if config_yaml_path else None
            )
            if cached_lineage is not None and needs_rebuild is not None:
                lineage = self._merge_build_lineage(cached_lineage, lineage)

            safe_write(cache_path, lineage.to_yaml())
            return lineage

    @staticmethod
    def _build_cache_path(organization_dir: Path, config_yaml: Path | None) -> Path:
        if config_yaml is None:
            return organization_dir / "build_cache.yaml"
        config_name = config_yaml.name
        if config_name.startswith("config.") and config_name.endswith(".yaml"):
            env = config_name[len("config.") : -len(".yaml")]
            return organization_dir / f"build_cache.{env}.yaml"
        return organization_dir / "build_cache.yaml"

    def _modules_needing_rebuild(
        self, parameters: BuildParameters, cached_lineage: BuildLineage | None
    ) -> tuple[set[RelativeDirPath] | None, bool]:
        if cached_lineage is None:
            return None, False

        if parameters.config_yamls:
            current_config_hash = calculate_hash_multi_file(parameters.config_yamls, shorten=True)
            if cached_lineage.config_hash != current_config_hash:
                return None, False

        build_files = self._read_file_system(
            parameters.organization_dir, parameters.config_yamls, parameters.user_selected_modules
        )
        source_by_module_id, _ = ModuleParser.find_modules(build_files.organization_dir, build_files.yaml_files)
        module_scan = ModuleParser.parse(build_files, {Path(MODULES)}, source_by_module_id, [])

        cached_hash_by_path = {
            cached_lineage.organization_dir / item.module_path: item.module_hash
            for item in cached_lineage.module_lineage
        }

        needs_rebuild: set[RelativeDirPath] = set()
        seen_module_ids: set[RelativeDirPath] = set()
        current_module_paths: set[Path] = set()
        for source in module_scan.modules:
            if source.id in seen_module_ids:
                continue
            seen_module_ids.add(source.id)
            module_path = source.path
            current_module_paths.add(module_path)
            current_hash = calculate_directory_hash(module_path, shorten=True)
            cached_hash = cached_hash_by_path.get(module_path)
            if not cached_hash or cached_hash != current_hash:
                needs_rebuild.add(source.id)

        has_deletions = any(cached_path not in current_module_paths for cached_path in cached_hash_by_path)

        return needs_rebuild, has_deletions

    @staticmethod
    def _merge_build_lineage(cached_lineage: BuildLineage, new_lineage: BuildLineage | None) -> BuildLineage:
        if new_lineage is not None:
            rebuilt_paths = {item.module_path for item in new_lineage.module_lineage}
            merged_modules = list(new_lineage.module_lineage)
        else:
            rebuilt_paths = set()
            merged_modules = []

        for item in cached_lineage.module_lineage:
            if item.module_path in rebuilt_paths:
                continue
            # Filter out cached modules whose directories no longer exist on disk.
            if not (cached_lineage.organization_dir / item.module_path).exists():
                continue
            merged_modules.append(item)

        modules_summary = {
            "processed": len(merged_modules),
            "succeeded": sum(1 for module in merged_modules if module.is_success),
            "failed": sum(1 for module in merged_modules if not module.is_success),
        }
        insights_summary: dict[str, int] = defaultdict(int)
        for module in merged_modules:
            for insight_type, count in module.insights_summary.items():
                insights_summary[insight_type] += count

        template = new_lineage if new_lineage is not None else cached_lineage
        return BuildLineage(
            timestamp=template.timestamp,
            duration=template.duration,
            organization_dir=template.organization_dir,
            build_dir=template.build_dir,
            cdf_project=template.cdf_project,
            config_hash=template.config_hash,
            module_lineage=merged_modules,
            modules_summary=modules_summary,
            insights_summary=dict(insights_summary),
        )

    @classmethod
    def validate_build_parameters(cls, parameters: BuildParameters, console: Console, user_args: list[str]) -> None:
        """Checks that the user has the correct folders set up and that the config file (if provided) exists."""

        # Set up the variables
        organization_dir = parameters.organization_dir
        config_yaml_paths: list[Path] | None = (
            [path.resolve() for path in parameters.config_yamls] if parameters.config_yamls else None
        )
        module_directory = parameters.modules_directory

        # Execute the checks.
        if module_directory.exists() and (
            config_yaml_paths is None or all(path.exists() for path in config_yaml_paths)
        ):
            # All good.
            return

        # Display what Toolkit expects.
        if config_yaml_paths is not None and config_yaml_paths:
            content_lines = [f"  ┣ {MODULES}/"]
            for config_path in config_yaml_paths[:-1]:
                content_lines.append(f"  ┣ {config_path.name}")
            content_lines.append(f"  ┗ {config_yaml_paths[-1].name}\n")
            content = "\n".join(content_lines)
        else:
            content = f"  ┗ {MODULES}\n"
        organization_dir_display = relative_to_if_possible(organization_dir)
        expected_panel = ToolkitPanel(
            f"Toolkit expects the following structure:\n{organization_dir_display.as_posix()!r}/\n{content}",
            expand=False,
        )
        console.print(expected_panel)

        if not organization_dir.exists():
            raise ToolkitNotADirectoryError(f"Organization directory '{organization_dir_display.as_posix()}' not found")
        elif (
            module_directory.exists()
            and config_yaml_paths is not None
            and (missing_config_paths := [path for path in config_yaml_paths if not path.exists()])
        ):
            suffix = "s" if len(missing_config_paths) > 1 else ""
            raise ToolkitFileNotFoundError(
                f"Config YAML file{suffix} '{humanize_collection([relative_to_if_possible(path).as_posix() for path in missing_config_paths])}' not found"
            )
        elif not module_directory.exists():
            # This is likely the most common error. The user pass in Path.cwd() as the organization directory,
            # but the actual organization directory is a subdirectory.
            candidate_org = next(
                (subdir for subdir in Path.cwd().iterdir() if subdir.is_dir() and (subdir / MODULES).exists()), None
            )
            if candidate_org:
                display_path = relative_to_if_possible(candidate_org)
                suggested_command = cls._create_suggested_command(display_path, user_args)
                console.print(
                    f"\n{HINT_LEAD_TEXT}Did [red]you[/red] mean to use the command {suggested_command}?\n",
                    markup=True,
                )
                cdf_toml = CDFToml.load_module_context()
                if not cdf_toml.cdf.has_user_set_default_org:
                    console.print(
                        f"{HINT_LEAD_TEXT} You can specify a 'default_organization_dir = ...' in the 'cdf' section of your "
                        f"'{CDFToml.file_name}' file to avoid using the -o/--organization-dir argument",
                        markup=True,
                    )
            raise ToolkitNotADirectoryError(
                f"Could not find the modules directory at '{relative_to_if_possible(module_directory).as_posix()}'"
            )
        else:
            raise NotImplementedError("Unhandled case. Please report this.")

    @classmethod
    def _create_suggested_command(cls, display_path: Path, user_args: list[str]) -> str:
        suggestion = ["cdf"]
        skip_next = False
        found = False
        for arg in user_args[1:]:
            if skip_next:
                skip_next = False
                continue

            arg_name = arg.split("=")[0]
            if arg_name in ("-o", "--organization-dir"):
                suggestion.append(f"{arg_name} {display_path}")
                found = True
                if "=" not in arg:
                    skip_next = True
                continue
            suggestion.append(arg)
        if not found:
            suggestion.append(f"-o {display_path}")
        return f"'{' '.join(suggestion)}'"

    @classmethod
    def _find_modules(cls, build: BuildInput, operation: str) -> ModuleScanResult:
        source_by_module_id, orphan_files = ModuleParser.find_modules(build.organization_dir, build.yaml_files)

        if build.user_selected_modules is None and all(
            file.selected_modules is None for file in build.config_files or []
        ):
            user_selected_modules = cls._ask_user_to_select_modules(list(source_by_module_id.values()), operation)
        else:
            user_selected_modules = build.user_selected_modules

        return ModuleParser.parse(build, user_selected_modules, source_by_module_id, orphan_files)

    @classmethod
    def _ask_user_to_select_modules(
        cls, available_modules: list[ModuleDirectory], operation: str
    ) -> set[RelativeDirPath | str]:
        choices = [
            Choice(
                title=f"{module.name} ({module.id.as_posix()})",
                value=module.id,
            )
            for module in available_modules
        ]
        if not available_modules:
            raise ToolkitValueError(f"No modules found to {operation}.")
        result = questionary.checkbox(f"Which modules would you like to {operation}?", choices=choices).unsafe_ask()
        if result is None:
            raise ToolkitValueError(f"{operation.title()} cancelled by user.")
        return set(result)

    def _display_module_sources(
        self,
        build_source: ModuleScanResult,
        console: Console,
        verbose: bool,
        selection_source: SelectionSource,
        config_file_name: str,
    ) -> None:
        module_count = len(build_source.modules)
        total_files = build_source.total_files
        read_variables = len({variable.id for module in build_source.modules for variable in module.variables})
        resource_type_count = len(
            {
                resource_type
                for module in build_source.modules
                for resource_type in module.resource_files_by_folder.keys()
            }
        )
        ambiguous_selected_count = sum(1 for selection in build_source.ambiguous_selection if selection.is_selected)
        misplaced_modules_count = len(build_source.misplaced_modules)
        non_existing_module_count = len(build_source.non_existing_module_names)
        invalid_variable_count = len(build_source.invalid_variables)
        orphan_yaml_count = len(build_source.orphan_yaml_files)

        module_dir_display = relative_to_if_possible(build_source.module_dir)

        summary_sections: list[ToolkitPanelSection] = []
        summary_sections.append(
            ToolkitPanelSection(
                title="Directory",
                description=module_dir_display.as_posix(),
            )
        )

        if verbose:
            summary_sections.append(
                ToolkitPanelSection(
                    title="Selection",
                    description=self._module_selection_message(selection_source, config_file_name),
                    content=[
                        f"[{AuraColor.GREEN.rich}] -[/] {module.id.as_posix()}" for module in build_source.modules
                    ],
                )
            )
        summary_sections.append(
            ToolkitPanelSection(
                title="Loaded",
                content=[
                    f"[{AuraColor.GREEN.rich}]✓[/] [bold]{module_count}[/] modules",
                    f"[{AuraColor.GREEN.rich}]✓[/] [bold]{total_files}[/] total resource files",
                    f"[{AuraColor.GREEN.rich}]✓[/] [bold]{resource_type_count}[/] resource types",
                    *(
                        [f"[{AuraColor.GREEN.rich}]✓[/] [bold]{read_variables}[/] read variables"]
                        if read_variables
                        else []
                    ),
                ],
            )
        )

        border_color = 0
        errors: list[str] = []
        issue_summary_section_content: list[str] = []
        issue_details_section_content: list[RenderableType] = []

        if ambiguous_selected_count:
            issue_summary_section_content.append(
                f"[{AuraColor.RED.rich}]✗[/] [bold]{ambiguous_selected_count}[/] user-selected modules had an ambiguous match with multiple module directories."
            )
            table = ToolkitTable(title="Ambiguous Module Selections")
            table.add_column("Module Name", style=AuraColor.RED.rich)
            table.add_column("Matching Paths", style="dim")
            for selection in build_source.ambiguous_selection:
                if selection.is_selected:
                    paths_str = ", ".join(p.as_posix() for p in selection.module_paths)
                    table.add_row(selection.name, paths_str)
            issue_details_section_content.append(table.as_panel_detail())
            border_color = max(border_color, 2)
            errors.append("ambiguous selected")

        if misplaced_modules_count:
            issue_summary_section_content.append(
                f"[{AuraColor.AMBER.rich}]![/] [bold]{misplaced_modules_count}[/] modules are located directly under another module (misplaced modules)."
            )
            table = ToolkitTable(title="Misplaced Modules")
            table.add_column("Module Path", style=AuraColor.RED.rich)
            table.add_column("Parent Modules", style="dim")
            for misplaced in build_source.misplaced_modules:
                parents_str = ", ".join(p.as_posix() for p in misplaced.parent_modules)
                table.add_row(misplaced.id.as_posix(), parents_str)
            issue_details_section_content.append(table.as_panel_detail())
            border_color = max(border_color, 1)
        if non_existing_module_count:
            issue_summary_section_content.append(
                f"[{AuraColor.RED.rich}]✗[/] [bold]{non_existing_module_count}[/] user-selected module names did not match any module directory (non existing module names)."
            )
            table = ToolkitTable(title="Non-Existing Module Names")
            table.add_column("Module Name", style=AuraColor.RED.rich)
            table.add_column("Closest Matches", style="dim")
            for non_existing in build_source.non_existing_module_names:
                matches_str = ", ".join(non_existing.closest_matches) if non_existing.closest_matches else "-"
                table.add_row(non_existing.name, matches_str)
            issue_details_section_content.append(table.as_panel_detail())
            border_color = max(border_color, 2)
            errors.append("non existing modules")

        if invalid_variable_count:
            issue_summary_section_content.append(
                f"[{AuraColor.AMBER.rich}]![/] [bold]{invalid_variable_count}[/] invalid variables found across modules and config YAML (invalid variables)."
            )
            table = ToolkitTable(title="Invalid Variables")
            table.add_column("Variable Path", style=AuraColor.RED.rich)
            table.add_column("Error", style="dim")
            for invalid_var in build_source.invalid_variables:
                table.add_row(invalid_var.id.as_posix(), invalid_var.error.message)
            issue_details_section_content.append(table.as_panel_detail())
            border_color = max(border_color, 1)

        if orphan_yaml_count:
            issue_summary_section_content.append(
                f"[{AuraColor.AMBER.rich}]![/] [bold]{orphan_yaml_count}[/] YAML files found directly under the modules directory that are not part of any module (orphan YAML files)."
            )
            table = ToolkitTable(title="Orphan YAML Files")
            table.add_column("File Path", style=AuraColor.AMBER.rich)
            for orphan_file in build_source.orphan_yaml_files:
                table.add_row(orphan_file.as_posix())
            issue_details_section_content.append(table.as_panel_detail())
            border_color = max(border_color, 1)

        if issue_summary_section_content:
            if not verbose:
                issue_summary_section_content.append("[italic]Use -v or --verbose to see details[/italic]")

            summary_sections.append(ToolkitPanelSection(title="Issues detected", content=issue_summary_section_content))

        if verbose and issue_details_section_content:
            summary_sections.append(ToolkitPanelSection(title="Issue details", content=issue_details_section_content))

        border_style = {0: AuraColor.GREEN.rich, 1: AuraColor.AMBER.rich, 2: AuraColor.RED.rich}[border_color]
        console.print(ToolkitPanel(Group(*summary_sections), title="Loading modules", border_style=border_style))

        if errors:
            console.print("\n")
            raise ToolkitValueError(
                f"Cannot build {module_dir_display.as_posix()!r}. You are not allowed to have"
                f" {humanize_collection(errors)}."
            )

    @staticmethod
    def _module_selection_message(selection_source: SelectionSource, config_file_name: str) -> str:
        if selection_source == "cli-arg":
            return "provided as arguments, overrides selection in config.env.yaml"
        if selection_source == "config":
            return f"specified in {config_file_name or 'config.env.yaml'}"
        return "interactive"

    @classmethod
    def _read_file_system(
        cls,
        organization_dir: Path,
        config_yamls: list[Path] | None,
        user_selected_modules: list[str] | None,
    ) -> BuildInput:
        """Reads the file system to find the YAML files to build along with config.<name>.yaml if they exists."""
        env_cdf_project: str | None = os.environ.get("CDF_PROJECT")
        cdf_project: str = env_cdf_project if env_cdf_project else "UNKNOWN"
        validation_type: ValidationType = "prod"
        deploy_branch: str | None = None
        deploy_protection: DeployProtection | None = None

        if config_yamls and len(config_yamls) > 1 and user_selected_modules is not None:
            # This should have been caught a lot earlier, but keep it for safety.
            raise ToolkitValueError(
                f"Cannot specify multiple config YAML files and also provide {BUILD_MODULE_ARG} argument. "
                f"The {BUILD_MODULE_ARG} argument is used to overwrite the selected section in the config YAML file, "
                "but this is not supported for multiple config files"
            )

        parsed_user_selected: set[RelativeDirPath | str] | None = None
        if user_selected_modules:
            parsed_user_selected, errors = cls.parse_user_selection(user_selected_modules, organization_dir)
            if errors:
                raise ToolkitValueError(
                    f"Invalid module selection given by the {BUILD_MODULE_ARG}:\n"
                    + "\n".join(f"- {error}" for error in errors)
                )

        config_files: list[ConfigFile] | None = None
        if config_yamls:
            config_files = []
            projects: Counter[str] = Counter()
            validation_types: Counter[ValidationType] = Counter()
            deploy_branches: Counter[str | None] = Counter()
            deploy_protections: Counter[DeployProtection | None] = Counter()
            missing_selected: list[Path] = []
            for config_yaml in config_yamls:
                config_path_resolved = config_yaml.resolve()
                try:
                    config = ConfigYAML.from_yaml_file(config_path_resolved)
                except ValidationError as e:
                    errors = humanize_validation_error(e)
                    raise ToolkitValueError(
                        f"Config YAML file '{relative_to_if_possible(config_path_resolved).as_posix()}' is invalid:\n{'- '.join(errors)}"
                    ) from e
                selected: set[RelativeDirPath | str] | None = None
                config_selected: set[RelativeDirPath | str] | None = None
                if config.environment.selected and not parsed_user_selected:
                    config_selected, errors = cls.parse_user_selection(config.environment.selected, organization_dir)
                    if errors:
                        raise ToolkitValueError(
                            f"Invalid module selection in {relative_to_if_possible(config_path_resolved).as_posix()}:\n"
                            + "\n".join(f"- {error}" for error in errors)
                        )

                if parsed_user_selected:
                    # CLI args override config YAML selection, so we use the parsed user selection if provided.
                    # This can only happen if there is a single config YAML file, as we check for this above.
                    selected = parsed_user_selected
                elif Flags.GIT_DIFF_SELECT.is_enabled() and config.environment.selection_type == "git-diff":
                    if not config_selected:
                        raise ToolkitValueError(
                            f"No `selected` modules set in {relative_to_if_possible(config_path_resolved).as_posix()}. "
                            "When `selection-type` is 'git-diff', `selected` must list the modules (or module "
                            "directories) that changed modules are allowed to be built from, "
                            f"for example `selected: ['{MODULES}/']`."
                        )
                    try:
                        git_diff_selected, uncommitted_changes = cls.parse_git_diff_selection(
                            organization_dir, Git(), config.environment.deploy_branch
                        )
                    except RuntimeError as e:
                        raise ToolkitValueError(f"Failed to determine git changes: {e}") from e
                    selected = cls._restrict_git_diff_selection(git_diff_selected, config_selected)
                    if git_diff_selected and not selected:
                        raise ToolkitValueError(
                            "None of the modules changed according to the git diff selection are part of the "
                            f"selected modules in {relative_to_if_possible(config_path_resolved).as_posix()}.\n"
                            f"Changed modules: {humanize_collection([Path(m).as_posix() for m in git_diff_selected])}"
                        )
                    if not selected:
                        suffix = ""
                        if uncommitted_changes:
                            suffix = (
                                f"{HINT_LEAD_TEXT}The following uncommitted changes were found. To build based on the git diff selection, please commit these changes:\n"
                                + "\n".join(
                                    f"- {relative_to_if_possible(file).as_posix()}" for file in uncommitted_changes
                                )
                            )
                        raise ToolkitValueError(
                            f"No modules were found to build based on the git diff selection in "
                            f"{relative_to_if_possible(config_path_resolved).as_posix()}. "
                            "Please ensure you are running this command from within a Git repository and that there are "
                            f"changes in the modules directory compared to the default branch.\n{suffix}"
                        )
                elif config_selected:
                    selected = config_selected
                else:
                    missing_selected.append(config_path_resolved)

                projects.update([config.environment.project])
                validation_types.update([config.environment.validation_type])
                deploy_branches.update([config.environment.deploy_branch])
                deploy_protections.update([config.environment.deploy_protection])
                config_files.append(
                    ConfigFile(
                        selected_modules=selected,
                        variables=config.variables or {},
                        path=config_path_resolved,
                        variable_sources=config.variable_sources,
                    )
                )

            if len(config_yamls) > 1 and missing_selected:
                raise ToolkitValueError(
                    "Multiple config YAML files provided, but the following config YAML files do not specify any "
                    "selected modules: "
                    f"{', '.join(relative_to_if_possible(path).as_posix() for path in missing_selected)}. "
                    f"When using multiple config YAML files, all config YAML files must specify selected modules."
                )

            if len(projects) > 1:
                raise ToolkitValueError(
                    f"Multiple config YAML files provided with different CDF projects: "
                    f"{', '.join(f'{project} ({count})' for project, count in projects.items())}. "
                    f"Please ensure all config YAML files specify the same CDF project."
                )
            if len(validation_types) > 1:
                raise ToolkitValueError(
                    f"Multiple config YAML files provided with different validation types: "
                    f"{', '.join(f'{validation_type} ({count})' for validation_type, count in validation_types.items())}. "
                    f"Please ensure all config YAML files specify the same validation type."
                )
            if len(deploy_branches) > 1:
                raise ToolkitValueError(
                    f"Multiple config YAML files provided with different deploy branches: "
                    f"{', '.join(f'{deploy_branch} ({count})' for deploy_branch, count in deploy_branches.items())}. "
                    f"Please ensure all config YAML files specify the same deploy branch."
                )
            if len(deploy_protections) > 1:
                raise ToolkitValueError(
                    f"Multiple config YAML files provided with different deploy protections: "
                    f"{', '.join(f'{deploy_protection} ({count})' for deploy_protection, count in deploy_protections.items())}. "
                    f"Please ensure all config YAML files specify the same deploy protection."
                )

            validation_type = validation_types.most_common(1)[0][0]
            cdf_project = projects.most_common(1)[0][0]
            if env_cdf_project is not None and env_cdf_project != cdf_project:
                suffix = "" if len(projects) == 1 else "s"
                yaml_files_display = humanize_collection(
                    [relative_to_if_possible(yaml_path).as_posix() for yaml_path in config_yamls]
                )
                raise ToolkitValueError(
                    f"Environment variable CDF_PROJECT is set to '{env_cdf_project}',\n    "
                    f"but the config YAML file{suffix} {yaml_files_display} specify "
                    f"the CDF project '{cdf_project}'. Please ensure they match."
                )
            if deploy_branches:
                deploy_branch = deploy_branches.most_common(1)[0][0]
            if deploy_protections:
                deploy_protection = deploy_protections.most_common(1)[0][0]

        yaml_files = [
            yaml_file.relative_to(organization_dir) for yaml_file in (organization_dir / MODULES).rglob("*.y*ml")
        ]

        return BuildInput(
            yaml_files=yaml_files,
            user_selected_modules=parsed_user_selected,
            validation_type=validation_type,
            cdf_project=cdf_project,
            organization_dir=organization_dir.resolve(),
            config_files=config_files,
            deploy_branch=deploy_branch,
            deploy_protection=deploy_protection,
        )

    @classmethod
    def parse_user_selection(
        cls, user_selected_modules: list[str], organization_dir: Path
    ) -> tuple[set[RelativeDirPath | str], list[str]]:
        selected: set[RelativeDirPath | str] = set()
        errors: list[str] = []
        for item in user_selected_modules:
            item_path, error = cls._validate_user_module(item, organization_dir)
            if error:
                errors.append(error)
            elif item_path is not None:
                selected.add(item_path)
        return selected, errors

    @classmethod
    def parse_git_diff_selection(
        cls, organization_dir: Path, git: Git, user_deploy_branch: str | None = None
    ) -> tuple[set[RelativeDirPath | str], list[Path]]:
        """
        Parse the modules selected based on the Git diff.

        Returns a tuple containing a set of selected module paths and
           a list of uncommitted file paths (that are inside a module).
        """
        if not git.is_git_repo():
            raise ToolkitValueError(
                "Git diff selection is enabled, but the current directory is not a Git repository. "
                "Please run this command from within a Git repository."
            )
        module_absolute_path = (organization_dir / MODULES).resolve()
        # Git reports paths relative to the repository root, not the current working directory.
        repo_root = git.get_root()
        if repo_root is None:
            raise ToolkitValueError("Failed to determine the Git repository root directory.")
        deploy_branch = user_deploy_branch or git.get_default_branch()
        current_branch = git.get_current_branch()
        if current_branch == deploy_branch:
            changed_files = git.get_changed_files_last_commit()
        else:
            changed_files = git.get_changed_files(deploy_branch, current_branch)
        changed_file_paths = {(repo_root / file).resolve() for file in changed_files}
        selected, _ = cls._find_modules_from_files(changed_file_paths, module_absolute_path)
        if selected:
            return selected, []

        uncommitted_changes = git.get_uncommitted_changes()
        uncommitted_paths = {(repo_root / file).resolve() for file in uncommitted_changes}
        _, uncommitted_modules = cls._find_modules_from_files(uncommitted_paths, module_absolute_path)
        return selected, list(uncommitted_modules)

    @classmethod
    def _restrict_git_diff_selection(
        cls, git_diff_selected: set[RelativeDirPath | str], config_selected: set[RelativeDirPath | str]
    ) -> set[RelativeDirPath | str]:
        """Keep only the changed modules that match the selection (by module name, module path, or parent path)."""
        changed_modules = [Path(module) for module in git_diff_selected]
        return set(ModuleParser._select_modules(changed_modules, config_selected))

    @classmethod
    def _find_modules_from_files(
        cls, changed_file_paths: set[Path], module_absolute_path: Path
    ) -> tuple[set[RelativeDirPath | str], set[Path]]:
        module_paths: set[RelativeDirPath | str] = set()
        module_files: set[Path] = set()
        relevant_files = {
            file
            for file in changed_file_paths
            if file.is_relative_to(module_absolute_path) and file.name not in EXCL_FILES
        }
        if not relevant_files:
            return module_paths, module_files
        # We anchor changed files to the modules that actually exist on disk, using the same discovery logic
        # as the build. This lets any file type (YAML, SQL, Python, CSV, ...) select its module, and avoids
        # misattributing files in code bundles (e.g. functions/<fn>/auth/x.py) whose subdirectories happen
        # to share a name with a resource folder.
        source_by_module_id, _ = ModuleParser.find_modules(module_absolute_path)
        absolute_module_paths = {(module_absolute_path / module_id).resolve() for module_id in source_by_module_id}
        for changed_file_path in relevant_files:
            # Parents are ordered from innermost to outermost, so the first match is the closest module.
            module_path = next((p for p in changed_file_path.parents if p in absolute_module_paths), None)
            if module_path is not None:
                # We want the module path relative to the organization directory, e.g. modules/my_module.
                module_paths.add(module_path.relative_to(module_absolute_path.parent))
                module_files.add(changed_file_path)
        return module_paths, module_files

    @classmethod
    def _validate_user_module(cls, item: str, organization_dir: Path) -> tuple[RelativeDirPath | str | None, str]:
        if "/" not in item:
            # Module name provided
            return item, ""

        item_path = Path(item)
        if item_path.is_absolute():
            return (
                None,
                f"Selected module path {item_path.as_posix()!r} should be relative to the organization directory",
            )
        absolute_path = organization_dir / item_path
        if not absolute_path.exists():
            return (
                None,
                f"Selected module path {item_path.as_posix()!r} does not exist under the organization directory",
            )
        if not absolute_path.is_dir():
            return None, f"Selected module path {item_path.as_posix()!r} is not a directory"
        return item_path, ""

    def _prepare_build_directory(self, build_dir: Path) -> None:
        """Ensures the build directory is clean before a build."""
        if build_dir.exists():
            safe_rmtree(build_dir)
        build_dir.mkdir(parents=True)

    def _build_modules(
        self, module_sources: Sequence[ModuleDirectory], build_dir: Path, progress: Progress
    ) -> list[BuiltModule]:
        built_modules: list[BuiltModule] = []
        # If parallelizing the build, this should be a multiprocessing.Manager().Counter() or similar.
        resource_counter: Counter = Counter()

        total_files = sum(source.total_files for source in module_sources)
        build_task = progress.add_task("Building modules", total=total_files)
        for source in module_sources:
            module_name = source.name
            progress.update(build_task, description=f"Building {module_name}")

            # Inside this loop, do not raise exceptions.
            module = self._import_module(source)

            built_resources = self._export_resources(
                module.files, resource_counter, build_dir, source.variables, source.as_id()
            )
            extra_file_paths = {
                read_extra.source_path.resolve()
                for resource in built_resources
                for read_extra in resource.read_extra_files
            }

            built_modules.append(
                BuiltModule(
                    module_id=module.id,
                    resources=built_resources,
                    syntax_errors_by_source={
                        file.source_path: file.syntax_errors
                        for file in module.files
                        if isinstance(file, SuccessfulReadYAMLFile)
                        # If the file has unresolved variables (e.g. "{{space}}"), the syntax error is
                        # almost certainly caused by that and is already reported as its own insight.
                        and not file.unresolved_variables
                        and file.syntax_errors
                    },
                    syntax_warnings_by_source={
                        file.source_path: file.syntax_warnings
                        for file in module.files
                        if isinstance(file, SuccessfulReadYAMLFile)
                        and file.syntax_warnings
                        and not file.unresolved_variables
                    },
                    failed_files=[file for file in module.files if isinstance(file, FailedReadYAMLFile)],
                    ignored_files=[
                        ignored_file
                        for ignored_file in module.ignored_files
                        if ignored_file.filepath.resolve() not in extra_file_paths
                    ],
                    unresolved_variables_by_source={
                        file.source_path: file.unresolved_variables
                        for file in module.files
                        if file.unresolved_variables
                    },
                    yaml_line_count=sum(
                        file.line_count for file in module.files if isinstance(file, SuccessfulReadYAMLFile)
                    ),
                    ignore_rules_by_source={
                        file.source_path: file.rules_ignore
                        for file in module.files
                        if isinstance(file, SuccessfulReadYAMLFile)
                    },
                    variables=source.variables,
                )
            )
            progress.update(build_task, description=f"Built {module_name}", advance=source.total_files)
        progress.update(
            build_task, completed=total_files, description=f"Finished building. Built {len(built_modules)} modules"
        )

        return built_modules

    def _import_module(self, source: ModuleDirectory) -> Module:
        resources: list[ReadYAMLFile] = []
        ignored_files: list[IgnoredFile] = []
        for resource_folder, resource_files in source.resource_files_by_folder.items():
            crud_classes = RESOURCE_BASE_IO_BY_FOLDER_NAME.get(resource_folder)
            if not crud_classes:
                # This is handled in the module parsing phase.
                continue
            class_by_kind = {crud_class.kind.lower(): crud_class for crud_class in crud_classes}
            for resource_file in resource_files:
                ignored, failed, crud_class = self._validate_filename(resource_file, resource_folder, class_by_kind)
                if ignored:
                    ignored_files.append(ignored)
                    continue
                elif failed:
                    result: ReadYAMLFile = failed
                elif crud_class is not None:
                    result = self._read_resource_file(resource_file, crud_class, source.variables)
                else:
                    raise RuntimeError(
                        "Toolkit bug: _validate_filename returned None for ignored, failed and crud_class. Please report this issue."
                    )
                resources.append(result)
        return Module(id=source.as_id(), files=resources, ignored_files=ignored_files)

    @classmethod
    def _validate_filename(
        cls, resource_file: Path, resource_folder: str, class_by_kind: dict[str, type[BaseResourceIO]]
    ) -> tuple[IgnoredFile | None, FailedReadYAMLFile | None, type[BaseResourceIO] | None]:
        if "." not in resource_file.stem:
            return (
                IgnoredFile(
                    filepath=resource_file,
                    rule=_MISSING_FILE_SUFFIX,
                    reason=f"Resource file {resource_file.name!r} is ignored because it does not have a suffix to indicate the resource type.",
                    fix=f"Rename it with the resource type: {resource_file.stem}.<ResourceType>{resource_file.suffix}.",
                ),
                None,
                None,
            )
        resource_type = resource_file.stem.rsplit(".", maxsplit=1)[-1]
        kind_key = resource_type.lower()
        if kind_key not in class_by_kind:
            return (
                None,
                FailedReadYAMLFile(
                    source_path=resource_file,
                    rule=_INVALID_FILE_SUFFIX,
                    error=f"Resource file {resource_file.name!r} has unknown resource type '{resource_type}' for folder '{resource_folder}'",
                ),
                None,
            )
        return None, None, class_by_kind[kind_key]

    def _read_resource_file(
        self,
        resource_file: AbsoluteFilePath,
        crud_class: type[BaseResourceIO],
        variables: list[BuildVariable],
    ) -> ReadYAMLFile:
        try:
            # The file hash has to be calculated here as the .safe_read
            # modifies the content for certain kinds of resources such at for example data modeling resources that have
            # version.
            file_hash = calculate_hash(resource_file, shorten=True)
            content = crud_class.safe_read(resource_file)
        except Exception as read_error:
            return FailedReadYAMLFile(
                source_path=resource_file,
                error=f"Failed to read resource file: {read_error!s}",
                rule=_UNREADABLE_FILE,
            )
        # Ignore rules in file?
        rules_ignore = self._get_ignore_rule_codes(content)

        # Content read successfully.
        substituted_content = content
        line_count = content.count("\n") + (1 if content and not content.endswith("\n") else 0)
        if variables:
            substituted_content = crud_class.substitute_variables_content(content, variables)

        unresolved_variables = self._find_unresolved_variables(substituted_content)
        parsed_yaml = self._parse_yaml(substituted_content, unresolved_variables, resource_file)

        if isinstance(parsed_yaml, FailedReadYAMLFile):
            return parsed_yaml
        elif parsed_yaml is None:
            return FailedReadYAMLFile(
                source_path=resource_file,
                rule=_INVALID_FILE_CONTENT,
                error="The YAML file is empty. Please add content to the file or remove it if it is not needed.",
                unresolved_variables=unresolved_variables,
            )
        result = SuccessfulReadYAMLFile(
            source_path=resource_file,
            source_hash=file_hash,
            source_type=crud_class.as_resource_type(),
            line_count=line_count,
            unresolved_variables=unresolved_variables,
            rules_ignore=rules_ignore,
            resources=[],  # Will be filled in later after validation
        )

        if isinstance(parsed_yaml, dict):
            return self._validate_single_resource(
                parsed_yaml, result, crud_class, resource_file, variables, substituted_content
            )
        elif isinstance(parsed_yaml, list):
            return self._validate_multi_resource(
                parsed_yaml, result, crud_class, resource_file, variables, substituted_content
            )
        else:
            raise RuntimeError(
                "Toolkit bug: parsed YAML content is neither a dict, a list or empty. Please report this issue."
            )

    @classmethod
    def _parse_yaml(
        cls, content: str, unresolved_variables: list[str], resource_file: Path
    ) -> dict[str, Any] | list[dict[str, Any]] | None | FailedReadYAMLFile:
        try:
            return read_yaml_content(content)
        except yaml.YAMLError as yaml_error:
            error = f"Failed to parse YAML content.\n{yaml_error!s}"
            position = yaml_error_position(yaml_error)
            return FailedReadYAMLFile(
                source_path=resource_file,
                rule=_INVALID_FILE_CONTENT,
                error=error,
                unresolved_variables=unresolved_variables,
                line=position.line if position else None,
                column=position.column if position else None,
            )

    def _validate_single_resource(
        self,
        parsed_yaml: dict[str, Any],
        result: SuccessfulReadYAMLFile,
        crud_class: type[BaseResourceIO],
        resource_file: Path,
        variables: list[BuildVariable],
        content: str,
    ) -> ReadYAMLFile:
        toolkit_resource: ToolkitResource | None = None
        try:
            toolkit_resource = crud_class.validate_object(parsed_yaml, extra="forbid")
        except ValidationError as errors:
            syntax_error, syntax_warnings = self._create_syntax_insights(
                errors, resource_file, content, crud_class.yaml_cls
            )
            result.syntax_warnings.extend(syntax_warnings)
            if syntax_error:
                result.syntax_errors.append(syntax_error)
            try:
                identifier = crud_class.get_id(parsed_yaml)
            except KeyError:
                return FailedReadYAMLFile(
                    source_path=result.source_path,
                    rule=_UNREADABLE_FILE,
                    error=f"Failed to get identifier for resource file '{resource_file.name!r}' after validation error: {errors!s}",
                )
        else:
            identifier = toolkit_resource.as_id()
            result.syntax_warnings.extend(toolkit_resource.extra_insights(resource_file, crud_class.as_resource_type()))

        extra_files = self._substitute_variables_extra_content(
            crud_class.get_extra_files(resource_file, identifier, parsed_yaml), variables
        )
        if issubclass(crud_class, ResourceFileIO):
            self._append_resources(result, crud_class, parsed_yaml, toolkit_resource, extra_files, resource_file)
        else:
            result.resources.append(
                ReadResource(
                    raw=parsed_yaml,
                    identifier=identifier,
                    resource_type=crud_class.as_crud_type(),
                    validated=toolkit_resource,
                    extra_files=extra_files,
                )
            )
        return result

    def _validate_multi_resource(
        self,
        parsed_yaml: list[dict[str, Any]],
        result: SuccessfulReadYAMLFile,
        crud_class: type[BaseResourceIO],
        resource_file: Path,
        variables: list[BuildVariable],
        content: str,
    ) -> ReadYAMLFile:
        toolkit_resources: list[ToolkitResource] = []
        try:
            toolkit_resources = crud_class.validate_list(parsed_yaml, extra="forbid")
        except ValidationError as errors:
            syntax_error, syntax_warnings = self._create_syntax_insights(
                errors, resource_file, content, crud_class.yaml_cls
            )
            result.syntax_warnings.extend(syntax_warnings)
            if syntax_error:
                result.syntax_errors.append(syntax_error)

        for tk_resource, raw in zip_longest(toolkit_resources, parsed_yaml, fillvalue=None):
            # We know that the parse_yaml list will always be longer than tk_resource
            # thus raw will never be None.
            raw_dict = cast(dict[str, Any], raw)
            if tk_resource is None:
                try:
                    identifier = crud_class.get_id(raw_dict)
                except KeyError:
                    return FailedReadYAMLFile(
                        source_path=result.source_path,
                        rule=_UNREADABLE_FILE,
                        error=f"Failed to get identifier for resource in file '{resource_file.name!r}' after validation error.",
                    )
            else:
                identifier = tk_resource.as_id()
                result.syntax_warnings.extend(tk_resource.extra_insights(resource_file, crud_class.as_resource_type()))

            extra_files = self._substitute_variables_extra_content(
                crud_class.get_extra_files(resource_file, identifier, raw_dict), variables
            )
            if issubclass(crud_class, ResourceFileIO):
                self._append_resources(result, crud_class, raw_dict, tk_resource, extra_files, resource_file)
            else:
                result.resources.append(
                    ReadResource(
                        raw=raw_dict,
                        identifier=identifier,
                        resource_type=crud_class.as_crud_type(),
                        validated=tk_resource,
                        extra_files=extra_files,
                    )
                )
        return result

    @classmethod
    def _append_resources(
        cls,
        result: SuccessfulReadYAMLFile,
        crud_class: type[ResourceFileIO],
        parsed_yaml: dict[str, Any],
        toolkit_resource: ToolkitResource | None,
        extra_files: list[ReadExtra],
        resource_file: Path,
    ) -> None:
        for crud_result in crud_class.to_crud_types(parsed_yaml, resource_file, toolkit_resource):
            if isinstance(crud_result, BuildError):
                result.syntax_errors.append(crud_result)
            elif isinstance(crud_result, BuildWarning):
                result.syntax_warnings.append(crud_result)
                continue
            else:
                result.resources.append(
                    ReadResource(
                        raw=crud_result.raw,
                        identifier=crud_result.identifier,
                        resource_type=crud_result.type_,
                        validated=crud_result.validated,
                        extra_files=extra_files,
                    )
                )

    @classmethod
    def _get_ignore_rule_codes(cls, content: str) -> set[str]:
        codes: set[str] = set()
        for match in _IGNORE_RULE_PATTERN.findall(content):
            codes.update(code.strip() for code in match.split(",") if code.strip())
        return codes

    @classmethod
    def _find_unresolved_variables(cls, content: str) -> list[str]:
        return list(
            dict.fromkeys(
                # Removing the '{{' and '}}'
                variable[2:-2].strip()
                for variable in UNRESOLVED_VARIABLE_PATTERN.findall(content)
            )
        )

    @classmethod
    def _substitute_variables_extra_content(
        cls, extra_files: Iterable[ReadExtra], variables: list[BuildVariable]
    ) -> list[ReadExtra]:
        output: list[ReadExtra] = []
        for extra_file in extra_files:
            if (
                isinstance(extra_file, SuccessExtra)
                and extra_file.content
                and extra_file.suffix in SUPPORTS_VARIABLE_REPLACEMENT
            ):
                extra_file.content = BuildVariable.substitute(extra_file.content, variables, extra_file.suffix)
            output.append(extra_file)
        return output

    def _create_syntax_insights(
        self, error: ValidationError, resource_file: AbsoluteFilePath, content: str, validation_type: Any = None
    ) -> tuple[BuildError | None, list[BuildWarning]]:
        validation_messages = humanize_validation_error_categorized(error, validation_type, for_insights=True) or [
            ValidationMessage("The YAML doesn't follow the required format.", "error")
        ]
        positions = yaml_positions(content)
        warnings = [item for item in validation_messages if item.category == "warning"]
        errors = [item for item in validation_messages if item.category == "error"]

        syntax_error = None
        if errors:
            line, column = self._single_position(errors, positions)
            syntax_error = INVALID_FIELD.create(
                message="\n".join(item.message for item in errors),
                fix="Compare the YAML with reference documentation and make sure it is valid.",
                source_file=resource_file,
                line=line,
                column=column,
            )

        syntax_warnings: list[BuildWarning] = []
        for warning in warnings:
            line, column = self._single_position([warning], positions)
            syntax_warnings.append(
                _VALIDATION_WARNING_RULES[warning.code].create(
                    message=warning.message,
                    source_file=resource_file,
                    line=line,
                    column=column,
                    fix="Compare the YAML with reference documentation and make sure it is valid. It will be deployed as-is, but may be ignored or rejected by CDF.",
                )
            )
        return syntax_error, syntax_warnings

    @classmethod
    def _single_position(
        cls, messages: list[ValidationMessage], positions: dict[tuple[str | int, ...], YamlPosition]
    ) -> tuple[int | None, int | None]:
        """The position of the messages, if they refer to exactly one known location."""
        if len(messages) != 1 or messages[0].loc is None or (position := positions.get(messages[0].loc)) is None:
            return None, None
        return position.line, position.column

    def _export_resources(
        self,
        files: Sequence[ReadYAMLFile],
        resource_counter: Counter,
        build_dir: Path,
        variables: list[BuildVariable],
        module_id: ModuleId,
    ) -> list[BuiltResource]:
        built_resources: list[BuiltResource] = []
        for file in files:
            if not isinstance(file, SuccessfulReadYAMLFile):
                continue
            for resource in file.resources:
                resource_type = resource.resource_type
                folder = build_dir / resource_type.resource_folder
                folder.mkdir(parents=True, exist_ok=True)
                # Count the number of resources of this type to create a unique filename for each resource.
                resource_counter.update([resource_type])

                filestem = self._create_filestem(
                    resource.identifier, file.source_path, index=resource_counter[resource_type]
                )
                destination_path = folder / f"{filestem}.{resource_type.kind}.yaml"
                self._write_to_build_dir(resource, destination_path, filestem, folder)

                dependencies: set[tuple[type[ResourceIO], Identifier]] = set()
                if resource.validated:
                    dependencies = set(resource_type.crud_cls.get_dependencies(resource.validated))

                built_resources.append(
                    BuiltResource(
                        identifier=resource.identifier,
                        type=resource_type,
                        source_type=file.source_type,
                        source_hash=file.source_hash,
                        source_path=file.source_path,
                        build_path=destination_path,
                        crud_cls=resource_type.crud_cls,
                        dependencies=dependencies,
                        failed_extra=[extra for extra in resource.extra_files if isinstance(extra, FailedReadExtra)],
                        extra_files=[extra for extra in resource.extra_files if isinstance(extra, SuccessExtra)],
                        has_syntax_error=resource.validated is None,
                        variables=variables,
                        module_id=module_id,
                    )
                )
        return built_resources

    @classmethod
    def _create_filestem(cls, resource_id: Identifier, source_path: Path, index: int) -> str:
        source_stem = source_path.stem.rsplit(".", maxsplit=1)[0]
        identifier_filename = resource_id.as_filename(include_type=False)
        return f"{index}-{source_stem}-{identifier_filename}"

    @classmethod
    def _write_to_build_dir(
        cls, resource: ReadResource[ToolkitResource], destination_path: Path, filestem: str, folder: Path
    ) -> None:
        extra_by_field: dict[str | None, list[SuccessExtra]] = defaultdict(list)
        for extra_file in resource.extra_files:
            if isinstance(extra_file, SuccessExtra):
                extra_by_field[extra_file.resource_field].append(extra_file)

        to_write = dict(resource.raw)
        for field, extra_files in extra_by_field.items():
            if field is None:
                # These extra files are not a specific resource field, it is typically another resource. For
                # example in Functions, the code directory is a zip file.
                for extra_file in extra_files:
                    if not extra_file.write_to_build:
                        continue
                    extra_path = folder / f"{filestem}{extra_file.suffix}"
                    if extra_file.content:
                        safe_write(extra_path, extra_file.content, encoding=BUILD_FOLDER_ENCODING)
                    elif extra_file.content_byte:
                        extra_path.write_bytes(extra_file.content_byte)
                    else:
                        shutil.copy2(extra_file.source_path, extra_path)
            elif extra_files[0].is_list:
                to_write[field] = [
                    ef.content_parsed or ef.content for ef in extra_files if ef.content_parsed or ef.content
                ]
            else:
                to_write[field] = extra_files[0].content_parsed or extra_files[0].content

            for remove_field in extra_files[0].remove_fields:
                to_write.pop(remove_field, None)

        safe_write(destination_path, yaml_safe_dump(to_write), encoding=BUILD_FOLDER_ENCODING)

    @classmethod
    def display_insights(
        cls,
        insights: InsightList,
        insight_path: Path,
        console: Console,
        verbose: bool,
        title: str = "Build Insights",
    ) -> None:
        if not insights:
            return
        cls._display_grouped_insights(insights, insight_path, console, verbose, title)

    _MAX_TERMINAL_MESSAGE_LENGTH: ClassVar[int] = 500

    @classmethod
    def _truncate_for_terminal(cls, message: str) -> RenderableType:
        """Truncates a message for terminal display only."""
        if len(message) <= cls._MAX_TERMINAL_MESSAGE_LENGTH:
            return Text(message)
        truncated_notice = Text.from_markup("[dim italic](truncated, see insights file for more details)[/]")
        return Text.assemble(
            message[: cls._MAX_TERMINAL_MESSAGE_LENGTH],
            "... ",
            truncated_notice,
        )

    @classmethod
    def _select_display_insights(cls, insights: InsightList, max_display_count: int) -> list[Insight]:
        """Prioritize one insight per code, then by severity"""
        insights_by_code: dict[str, Insight] = {}
        remaining_insights: list[Insight] = []

        for insight in insights:
            code = insight.code or "UNDEFINED"
            if code not in insights_by_code:
                insights_by_code[code] = insight
            else:
                remaining_insights.append(insight)

        # Sort the unique codes by severity
        sorted_unique_insights = sorted(insights_by_code.values(), key=lambda i: type(i).severity, reverse=True)
        # Sort remaining by severity
        sorted_remaining = sorted(remaining_insights, key=lambda i: type(i).severity, reverse=True)
        # Combine them
        prioritized_insights = sorted_unique_insights + sorted_remaining
        return sorted(
            prioritized_insights[:max_display_count], key=lambda i: (type(i).severity, i.code or ""), reverse=True
        )

    @classmethod
    def _display_grouped_insights(
        cls, insights: InsightList, insight_path: Path, console: Console, verbose: bool, title: str
    ) -> None:
        severity_style = {
            "Error": (AuraColor.RED.rich, "✗"),
            "Warning": (AuraColor.AMBER.rich, "!"),
            "Recommendation": (AuraColor.SKY.rich, "*"),
        }

        display_groups = cls._select_display_insight_groups(insights, max_display_count=30 if verbose else 5)
        remaining_count = len(insights) - sum(len(group) for group in display_groups)

        max_border_severity = 0
        insight_sections: list[RenderableType] = []
        for group in display_groups:
            style, icon = severity_style.get(group[0].insight_type, ("white", "•"))
            insight_sections.append(cls._render_insight(group, style, icon))
            max_border_severity = max(max_border_severity, type(group[0]).severity)

        insight_destination = relative_to_if_possible(insight_path)
        footer = Text(style="dim")
        if remaining_count > 0:
            footer.append(f"... and {remaining_count} more insights not shown.")
            if not verbose:
                footer.append(" Add --verbose to show more.")
            footer.append(" ")
        footer.append("All insights are written to ")
        footer.append(insight_destination.as_posix(), style=f"underline {AuraColor.SKY.rich}")
        ignore_hint = Text(
            "To ignore a rule, add '# rules: ignore[CODE]' to the file, where [CODE] is the code found above in "
            "brackets, or list the code under 'ignore' in the [rules] section of cdf.toml to ignore it in all files",
            style="dim",
        )
        insight_sections.append(ToolkitPanelSection(content=[footer, ignore_hint]))

        match max_border_severity:
            case severity if severity < 15:
                border_style = AuraColor.GREEN.rich
            case severity if 15 <= severity <= 35:
                border_style = AuraColor.AMBER.rich
            case _:
                border_style = AuraColor.RED.rich
        console.print(
            ToolkitPanel(
                Group(*insight_sections),
                title=title,
                border_style=border_style,
            )
        )

    _MAX_DISPLAY_LOCATIONS: ClassVar[int] = 3

    @classmethod
    def _render_insight(cls, group: list[Insight], style: str, icon: str) -> RenderableType:
        """Renders insights with the same message as a heading, followed by their locations, the message and the fix."""
        insight = group[0]
        heading = Text.assemble((f"{icon} ", style), (insight.heading, f"bold {style}"), (f"  [{insight.code}]", "dim"))
        if len(group) > 1:
            heading.append(f"  ({len(group)})", style="dim")

        locations = list(dict.fromkeys(member.display_location for member in group))
        shown_locations: list[RenderableType] = [
            hanging_indent("╰─", Text(location, style=f"underline {AuraColor.SKY.rich}"), marker_style="dim")
            for location in locations[: cls._MAX_DISPLAY_LOCATIONS]
        ]
        if len(locations) > cls._MAX_DISPLAY_LOCATIONS:
            hidden_count = len(locations) - cls._MAX_DISPLAY_LOCATIONS
            shown_locations.append(Text(f"   + {hidden_count} more files", style="dim"))

        details: list[RenderableType] = [cls._truncate_for_terminal(insight.message)]
        if insight.fix:
            details.append(hanging_indent("→", Text(insight.fix), marker_style=AuraColor.GREEN.rich))

        # The message lines up with the path, which comes after the three characters of the '╰─ ' marker.
        body = Group(*shown_locations, Padding(Group(*details), (0, 0, 0, 3)))
        return Padding(Group(heading, body), (0, 0, 1, 0))

    @classmethod
    def _select_display_insight_groups(cls, insights: InsightList, max_display_count: int) -> list[list[Insight]]:
        """Groups insights with the same message, and prioritizes one group per code, then by severity."""
        groups_by_key: dict[tuple[str, str, str, str | None], list[Insight]] = {}
        for insight in insights:
            groups_by_key.setdefault(insight.group_key, []).append(insight)

        representatives = InsightList([group[0] for group in groups_by_key.values()])
        selected = cls._select_display_insights(representatives, max_display_count)
        return [groups_by_key[insight.group_key] for insight in selected]

    @staticmethod
    def _summary_insight_style(insight_class: type[InsightDefinition]) -> str:
        if insight_class is BuildError:
            return f"[{AuraColor.RED.rich}]✗[/]"
        if insight_class is BuildWarning:
            return f"[{AuraColor.AMBER.rich}]![/]"
        if insight_class is Recommendation:
            return f"[{AuraColor.SKY.rich}]*[/]"
        if insight_class.severity < 15:
            return f"[{AuraColor.GREEN.rich}]✓[/]"
        if insight_class.severity <= 35:
            return f"[{AuraColor.AMBER.rich}]![/]"
        return f"[{AuraColor.RED.rich}]✗[/]"

    @classmethod
    def _display_build_summary(
        cls,
        build_folder: BuildFolder,
        validation_results: ValidationResultList,
        insights: InsightList,
        console: Console,
        verbose: bool,
    ) -> None:
        module_count = len(build_folder.built_modules)
        resource_count = sum(len(module.resources) for module in build_folder.built_modules)
        resource_type_count = len(
            {resource.type for module in build_folder.built_modules for resource in module.resources}
        )
        summary_lines = [
            f"[{AuraColor.GREEN.rich}]✓[/] [bold]{module_count}[/] modules",
            f"[{AuraColor.GREEN.rich}]✓[/] [bold]{resource_count}[/] resources of {resource_type_count} different types.",
        ]
        aggregates = Counter(type(insight) for insight in insights)
        max_severity = 0
        for insight_class, count in sorted(aggregates.items(), key=lambda i: (-i[0].severity, -i[1])):
            max_severity = max(max_severity, insight_class.severity)
            insight_style = cls._summary_insight_style(insight_class)
            insight_type = insight_class.model_fields["insight_type"].default
            insight_label = insight_type if count == 1 else f"{insight_type}s"
            summary_lines.append(f"{insight_style} [bold]{count}[/] {insight_label}")

        validation_errors = [error for result in validation_results for error in result.errors]
        if validation_errors:
            errors_by_validator: Counter[str] = Counter()
            first_error_by_validator: dict[str, str] = {}
            for result in validation_results:
                if result.errors:
                    errors_by_validator[result.name] += len(result.errors)
                    if result.name not in first_error_by_validator:
                        first_error_by_validator[result.name] = result.errors[0].message
            summary_lines.append(
                f"[{AuraColor.RED.rich}]✗[/] [bold]{len(validation_errors)}[/] internal validator exceptions "
                f"across {len(errors_by_validator)} validator(s). Run with --verbose to see details."
            )
            if verbose:
                for validator_name, count in errors_by_validator.most_common():
                    summary_lines.append(f"    [{AuraColor.RED.rich}]-[/] {validator_name}: [bold]{count}[/]")
                    first_error_message = first_error_by_validator.get(validator_name)
                    if first_error_message:
                        summary_lines.append(f"      [dim]{escape(first_error_message)}[/]")

        build_dir_display = relative_to_if_possible(build_folder.build_dir).as_posix()
        if not build_dir_display.endswith("/"):
            build_dir_display = f"{build_dir_display}/"

        match cls._deploy_recommendation(max_severity):
            case "ready-to-deploy":
                border_color = AuraColor.GREEN.rich
                recommendation = f"[{AuraColor.GREEN.rich}]✓[/] [bold]Ready to deploy.[/bold]\nNo critical errors found. You can proceed with deployment."
            case "proceed-with-caution":
                recommendation = (
                    f"[{AuraColor.AMBER.rich}]![/] [bold]Proceed with caution.[/bold]\n"
                    "There are warnings that should be reviewed. Deployment may potentially fail for some resources."
                )
                border_color = AuraColor.AMBER.rich
            case _:
                recommendation = (
                    f"[{AuraColor.RED.rich}]✗[/] [bold]Do not proceed to deploy.[/bold]\n"
                    "There are critical errors that must be fixed before deployment."
                )
                border_color = AuraColor.RED.rich
        summary_lines.append("")
        summary_lines.append(recommendation)
        console.print(
            ToolkitPanel(
                "\n".join(summary_lines),
                title=f"Built to directory {build_dir_display}",
                border_style=border_color,
            )
        )

    @staticmethod
    def _deploy_recommendation(
        max_severity: int,
    ) -> Literal["ready-to-deploy", "proceed-with-caution", "do-not-deploy"]:
        if max_severity < 15:
            return "ready-to-deploy"
        if max_severity <= 35:
            return "proceed-with-caution"
        return "do-not-deploy"

    @classmethod
    def _build_summary_as_json(
        cls, build_folder: BuildFolder, validation_results: ValidationResultList, insights: InsightList
    ) -> dict[str, Any]:
        """The JSON counterpart of the insights and build summary panels. All insights are included."""
        resources = [resource for module in build_folder.built_modules for resource in module.resources]
        max_severity = max((type(insight).severity for insight in insights), default=0)
        return {
            "buildDir": relative_to_if_possible(build_folder.build_dir).as_posix(),
            "recommendation": cls._deploy_recommendation(max_severity),
            "moduleCount": len(build_folder.built_modules),
            "resourceCount": len(resources),
            "resourceTypeCount": len({resource.type for resource in resources}),
            "insightsSummary": insights.summary,
            "insights": [
                {to_camel(key): value for key, value in insight.items()}
                for insight in InsightListAdapter.dump_python(list(insights), mode="json")
            ],
            "validatorExceptions": [
                {"validator": result.name, "message": error.message}
                for result in validation_results
                for error in result.errors
            ],
        }

    def _track_build_results(
        self, build_folder: BuildFolder, insights: InsightList, client: ToolkitClient | None = None
    ) -> None:
        built_resources = [resource for module in build_folder.built_modules for resource in module.resources]
        duration_ms = int((build_folder.finished_at - build_folder.started_at).total_seconds() * 1000)

        stats_by_type: dict[ResourceType, ResourceBuildStat] = {}
        for resource in built_resources:
            if resource.type not in stats_by_type:
                stats_by_type[resource.type] = ResourceBuildStat(
                    resource_folder=resource.type.resource_folder,
                    kind=resource.type.kind,
                )
            stat = stats_by_type[resource.type]
            stat.built_count += 1
            stat.dependency_total += len(resource.dependencies)
            if resource.has_syntax_error:
                stat.syntax_error_count += 1

        resource_stats = sorted(stats_by_type.values(), key=lambda s: (s.resource_folder, s.kind))

        dependency_total = sum(len(resource.dependencies) for resource in built_resources)
        built_count = len(built_resources)
        dependency_average = round((dependency_total / built_count), 6) if built_count else 0.0

        insight_codes_set = {ins.code if ins.code is not None else "UNDEFINED" for ins in insights}
        yaml_line_count = sum(module.yaml_line_count for module in build_folder.built_modules)

        event = BuildTracking(
            build_duration_ms=duration_ms,
            resource_types=sorted(f"{s.resource_folder}.{s.kind}" for s in resource_stats),
            resource_stats=resource_stats,
            insight_codes=sorted(insight_codes_set),
            dependency_total=dependency_total,
            dependency_average=dependency_average,
            built_resource_total=built_count,
            module_count=len(build_folder.built_modules),
            insight_total_count=len(insights),
            yaml_line_count=yaml_line_count,
        )
        self.tracker.track(event, client)

    def _write_results(
        self,
        insights: InsightList,
        build: BuildFolder,
        parameters: PostBuildParameters,
        insight_path: Path,
        cdf_project: str | None = None,
    ) -> None:
        """Write build results including lineage information and insights to the build folder."""
        if parameters.write_insights:
            if parameters.insight_format == "csv":
                insight_file_content = insights.to_csv()
            else:
                insight_file_content = insights.to_json()
            if insight_file_content.strip():
                safe_write(insight_path, insight_file_content, encoding=BUILD_FOLDER_ENCODING)

        if parameters.write_lineage:
            lineage_file = build.build_dir / BuildLineage.filename
            lineage = BuildLineage.from_build(build, cdf_project).to_yaml()
            safe_write(lineage_file, lineage)
