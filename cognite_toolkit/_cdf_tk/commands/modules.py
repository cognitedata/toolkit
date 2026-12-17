import builtins
import difflib
import json
import shutil
import sys
import tempfile
import zipfile
from collections import Counter
from collections.abc import Sequence
from contextlib import nullcontext, redirect_stdout
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Self

import httpx2
import questionary
import typer
from packaging.version import Version
from packaging.version import parse as parse_version
from rich import print
from rich.console import Group
from rich.markdown import Markdown
from rich.padding import Padding
from rich.panel import Panel
from rich.progress import Progress, track
from rich.rule import Rule
from rich.tree import Tree

from cognite_toolkit._cdf_tk.cdf_toml import CDFToml, Library
from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.commands import _cli_commands as CLICommands
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand
from cognite_toolkit._cdf_tk.commands._changes import (
    UPDATE_IMAGE_VERSION_DOCSTRING,
    UPDATE_MODULE_VERSION_DOCSTRING,
    AutomaticChange,
    Changes,
    ManualChange,
    UpdateDockerImageVersion,
    UpdateModuleVersion,
)
from cognite_toolkit._cdf_tk.commands.build_v2._module_parser import ModuleParser
from cognite_toolkit._cdf_tk.commands.build_v2.build_v2 import BuildV2Command
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildLineage, ModuleDirectory
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._lineage import ModuleLineageItem
from cognite_toolkit._cdf_tk.constants import (
    DEFAULT_ENV,
    MODULES,
    SUPPORT_MODULE_UPGRADE_FROM_VERSION,
    EnvType,
)
from cognite_toolkit._cdf_tk.data_classes import (
    BuildConfigYAML,
    Environment,
    InitConfigYAML,
    Package,
    Packages,
)
from cognite_toolkit._cdf_tk.data_classes._insights import (
    ERROR_TYPE,
    RECOMMENDATION_TYPE,
    WARNING_TYPE,
    BuildError,
    BuildWarning,
    InsightDefinition,
    Recommendation,
)
from cognite_toolkit._cdf_tk.exceptions import ToolkitError, ToolkitRequiredValueError, ToolkitValueError
from cognite_toolkit._cdf_tk.hints import verify_module_directory
from cognite_toolkit._cdf_tk.tk_warnings import LowSeverityWarning, MediumSeverityWarning
from cognite_toolkit._cdf_tk.ui import QUESTIONARY_STYLE, ToolkitPanel, ToolkitPanelSection, ToolkitTable
from cognite_toolkit._cdf_tk.utils import humanize_collection, read_yaml_file
from cognite_toolkit._cdf_tk.utils.file import (
    relative_to_if_possible,
    safe_read,
    safe_rmtree,
    safe_write,
    yaml_safe_dump,
)
from cognite_toolkit._cdf_tk.utils.git_helpers import Git
from cognite_toolkit._cdf_tk.utils.repository import FileDownloader
from cognite_toolkit._version import __version__

INDENT = "  "
POINTER = INDENT + "▶"


# Named Rich colors so Windows terminals show green/yellow/red without truecolor.
_INSIGHT_STYLE: dict[str, tuple[str, str]] = {
    ERROR_TYPE: ("red", "✗"),
    WARNING_TYPE: ("yellow", "!"),
    RECOMMENDATION_TYPE: ("green", "*"),
}
_INSIGHT_SEVERITY: dict[str, int] = {
    ERROR_TYPE: BuildError.severity,
    WARNING_TYPE: BuildWarning.severity,
    RECOMMENDATION_TYPE: Recommendation.severity,
}
_INSIGHT_ORDER: tuple[str, ...] = tuple(
    name for name, _ in sorted(_INSIGHT_SEVERITY.items(), key=lambda item: item[1], reverse=True)
)


_FILE_DOWNLOADERS_BY_TYPE: dict[str, type[FileDownloader]] = {
    downloader_cls._type: downloader_cls  # type: ignore[type-abstract]
    for downloader_cls in FileDownloader.__subclasses__()
}


class ModulesCommand(ToolkitCommand):
    def __init__(
        self,
        print_warning: bool = True,
        skip_tracking: bool = False,
        silent: bool = False,
        client: ToolkitClient | None = None,
        temp_dir_suffix: str | None = None,
        module_source_dir: Path | None = None,
    ):
        super().__init__(print_warning, skip_tracking, silent, client)
        self._module_source_dir: Path | None = module_source_dir
        # Use suffix to make temp directory unique (useful for parallel test execution)
        modules_dir_name = f"{MODULES}.{temp_dir_suffix}" if temp_dir_suffix else MODULES
        self._temp_download_dir = Path(tempfile.gettempdir()) / modules_dir_name
        if not self._temp_download_dir.exists():
            self._temp_download_dir.mkdir(parents=True, exist_ok=True)

    def __enter__(self) -> Self:
        """
        Context manager to ensure the temporary download directory is cleaned up after use. It requires the command to be used in a `with` block.
        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,  # Type of the exception
        exc_value: BaseException | None,  # Exception instance
        traceback: TracebackType | None,  # Traceback object
    ) -> None:
        """
        Clean up the temporary download directory.
        """

        if self._temp_download_dir.exists():
            safe_rmtree(self._temp_download_dir)

    @classmethod
    def _create_tree(cls, item: Packages) -> Tree:
        module_locations = [module for package in item.values() for module in package.modules]
        data: dict[str, Any] = {}
        for module in module_locations:
            parts = module.id.parts
            current = data
            for part in parts:
                if part not in current:
                    current[part] = {}
                current = current[part]

        return cls._build_tree(data, Tree(MODULES))

    @classmethod
    def _build_tree(cls, data: dict[str, Any], tree: Tree) -> Tree:
        for key, value in data.items():
            subtree = tree.add(key)
            if isinstance(value, dict):
                cls._build_tree(value, subtree)
        return tree

    def _create(
        self,
        organization_dir: Path,
        selected_packages: Packages,
        environments: Sequence[str],
        modules_source_path: Path,
        mode: Literal["new", "clean", "update"] | None,
        download_data: bool = False,
    ) -> None:
        modules_target_root_dir = organization_dir / MODULES
        if mode == "clean" and modules_target_root_dir.is_dir():
            print(f"{INDENT}[yellow]Clearing directory[/]")
            safe_rmtree(modules_target_root_dir)

        modules_target_root_dir.mkdir(parents=True, exist_ok=True)

        seen_modules: set[Path] = set()
        selected_paths: set[Path] = set()
        downloader_by_repo: dict[str, FileDownloader] = {}

        extra_resources: set[Path] = set()

        for package_name, package in selected_packages.items():
            print(f"{INDENT}[{'yellow' if mode == 'clean' else 'green'}]Creating {package_name}[/]")

            for module in package.modules:
                if module.module_id:
                    self._additional_tracking_info.installed_module_ids.add(module.module_id)
                if module.package_id:
                    self._additional_tracking_info.installed_package_ids.add(module.package_id)

                if module.path in seen_modules:
                    # A module can be part of multiple packages
                    continue
                seen_modules.add(module.path)
                # Add the module and its parent paths to the selected paths, use to load the default.config.yaml
                # files
                selected_paths.update(module.id.parents)
                selected_paths.add(module.id)
                if module.module_toml:
                    extra_resources.update(module.module_toml.extra_resources)

                print(f"{INDENT * 2}[{'yellow' if mode == 'clean' else 'green'}]Creating module {module.name}[/]")
                target_dir = modules_target_root_dir / module.id
                if Path(target_dir).exists() and mode == "update":
                    if questionary.confirm(
                        f"{INDENT}Module {module.name} already exists in folder {target_dir}. Would you like to overwrite?",
                        default=False,
                    ).unsafe_ask():
                        safe_rmtree(target_dir)
                    else:
                        continue
                ignore_patterns = ["default.*"]
                if package.name == "quickstart" and module.name != "cdf_ingestion":
                    ignore_patterns.extend(["workflows", "auth"])

                shutil.copytree(module.path, target_dir, ignore=shutil.ignore_patterns(*ignore_patterns))

                if module.module_toml is not None and download_data:
                    for example_data in module.module_toml.data:
                        if example_data.repo not in downloader_by_repo:
                            try:
                                downloader_cls = _FILE_DOWNLOADERS_BY_TYPE[example_data.repo_type]
                            except KeyError:
                                self.warn(
                                    MediumSeverityWarning(
                                        f"Unsupported repo type for example data: {example_data.repo_type}"
                                    )
                                )
                                continue
                            downloader_by_repo[example_data.repo] = downloader_cls(example_data.repo)

                        downloader = downloader_by_repo[example_data.repo]
                        downloader.copy(example_data.source, target_dir / example_data.destination)

        if extra_resources:
            created_by_module: dict[Path, int] = Counter()
            for extra in extra_resources:
                module_dir, _ = ModuleParser.get_module_path_from_resource_file_path(extra)
                if module_dir is None:
                    self.warn(
                        LowSeverityWarning(
                            f"Extra resource {extra} is not in a module directory, skipping. "
                            "Please check the module.toml file for this resource."
                        )
                    )
                    continue
                extra_full_path = modules_source_path / extra
                target_path = modules_target_root_dir / extra
                if target_path.exists():
                    # Assume that the user has already created this shared resource
                    continue
                if extra_full_path.is_file():
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy(extra_full_path, target_path)
                elif extra_full_path.is_dir():
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copytree(extra_full_path, target_path)
                else:
                    print(f"{INDENT}[red]Extra resource {extra_full_path} not found[/].")
                    continue
                created_by_module[module_dir] += 1
                selected_paths.add(module_dir)
                selected_paths.update(module_dir.parents)

            for module_dir, count in created_by_module.items():
                if count > 0:
                    print(f"{INDENT}Created {count} shared resources in {module_dir.as_posix()!r}.")

        for environment in environments:
            if mode == "update":
                config_init = InitConfigYAML.load_existing(
                    safe_read(Path(organization_dir) / f"config.{environment}.yaml"), organization_dir, environment
                ).load_defaults(modules_source_path, selected_paths)
            else:
                ignore_variable_patterns: list[tuple[str, ...]] | None = None
                if len(selected_packages) == 1 and "quickstart" in selected_packages:
                    ignore_variable_patterns = []

                    for to_ignore in ["sourcesystem", "contextualization"]:
                        ignore_variable_patterns.extend(
                            [
                                ("modules", to_ignore, "*", "workflow"),
                                ("modules", to_ignore, "*", "workflowClientId"),
                                ("modules", to_ignore, "*", "workflowClientSecret"),
                                ("modules", to_ignore, "*", "groupSourceId"),
                            ]
                        )

                config_init = InitConfigYAML(
                    Environment(
                        name=environment,
                        project=f"<my-project-{environment}>",
                        validation_type=environment,
                        selected=[f"{MODULES}/"],
                    )
                ).load_defaults(modules_source_path, selected_paths, ignore_variable_patterns)

                if len(selected_packages) == 1 and "quickstart" in selected_packages:
                    config_init.lift()

            print(
                f"{INDENT}[{'yellow' if mode == 'clean' else 'green'}]{'Updating' if mode == 'update' else 'Creating'} config.{environment}.yaml[/]"
            )
            safe_write(Path(organization_dir) / f"config.{environment}.yaml", config_init.dump_yaml_with_comments())

        CDFToml.write(organization_dir, environments[0] if environments else "dev")

    def init(
        self,
        organization_dir: Path | None = None,
        select_all: bool = False,
        clean: bool = False,
        user_select: str | None = None,
        user_environments: builtins.list[EnvType] | None = None,
        user_download_data: bool | None = None,
        library_url: str | None = None,
        library_checksum: str | None = None,
    ) -> None:
        _ = library_checksum
        if not organization_dir:
            organization_dir = ModulesCommand._prompt_organization_dir()

        modules_root_dir = organization_dir / MODULES

        library: Library | None = Library(url=library_url) if library_url else None
        packages, modules_source_path = self._get_available_packages(library)

        if select_all:
            print(Panel("Instantiating all available modules"))
            mode = self._verify_clean(modules_root_dir, clean)
            self._create(
                organization_dir=organization_dir,
                selected_packages=packages,
                environments=["dev", "prod"],
                mode=mode,
                modules_source_path=modules_source_path,
            )
            return
        is_interactive = user_select is not None
        if not is_interactive:
            print("\n")
            print(
                Panel(
                    "\n".join(
                        [
                            "Wizard for selecting initial modules"
                            "The modules are thematically bundled in packages you can choose between. You can add more by repeating the process.",
                            "You can use the arrow keys ⬆ ⬇  on your keyboard to select modules, and press enter ⮐  to continue with your selection.",
                        ]
                    ),
                    title="Select initial modules",
                    style="green",
                    padding=(1, 2),
                )
            )
        mode = self._verify_clean(modules_root_dir, clean)

        print(f"  [{'yellow' if mode == 'clean' else 'green'}]Using directory [bold]{organization_dir}[/]")

        packages.setdefault(
            "empty",
            Package(name="empty", title="Empty", description="Start with an empty project without any modules"),
        )
        if user_select is None:
            selected = self._select_packages(packages)
        else:
            selected = Packages([v for k, v in packages.items() if k == user_select])
            if not selected:
                raise ToolkitValueError(f"Package {user_select} not found.")

        if "bootcamp" in selected:
            bootcamp_org = Path.cwd() / "ice-cream-dataops"
            if bootcamp_org != organization_dir:
                # Need to rerun the mode as bootcamp has a hardcoded organization directory
                mode = self._verify_clean(bootcamp_org / MODULES, clean)
            # We only ask to verify if the user has not already selected overwrite in the _verify_clean method
            if (
                mode == "clean"
                or questionary.confirm("Would you like to continue with creation?", default=True).unsafe_ask()
            ):
                self._create(
                    organization_dir=bootcamp_org,
                    selected_packages=selected,
                    environments=["test"],
                    mode=mode,
                    modules_source_path=modules_source_path,
                )
            raise typer.Exit()

        if (
            not is_interactive
            and not questionary.confirm("Would you like to continue with creation?", default=True).unsafe_ask()
        ):
            print("Exiting...")
            raise typer.Exit()

        environments: list[EnvType]
        if user_environments is None:
            environments = questionary.checkbox(
                "Which environments would you like to include?",
                instruction="Use arrow up/down, press space to select item(s) and enter to save",
                choices=[
                    questionary.Choice(title="dev", checked=True),
                    questionary.Choice(title="prod", checked=True),
                    questionary.Choice(title="staging", checked=False),
                ],
                qmark=INDENT,
                pointer=POINTER,
                style=QUESTIONARY_STYLE,
                validate=lambda choices: True if choices else "You must select at least one environment.",
            ).unsafe_ask()
        else:
            environments = user_environments

        if user_download_data is None:
            download_data = self._get_download_data(selected)
        else:
            download_data = user_download_data
        self._create(
            organization_dir=organization_dir,
            selected_packages=selected,
            environments=environments,
            mode=mode,
            download_data=download_data,
            modules_source_path=modules_source_path,
        )

        print(
            Panel(
                f"Modules have been prepared in [bold]{organization_dir}[/].",
                style="green",
            )
        )

        if "custom" in selected:
            print(
                Panel(
                    "Please check out https://docs.cognite.com/cdf/deploy/cdf_toolkit/guides/modules/custom for guidance on writing custom modules",
                )
            )
        if not is_interactive:
            raise typer.Exit()

    @staticmethod
    def _prompt_organization_dir() -> Path:
        print(
            "\n".join(
                [
                    "Enter an optional subdirectory for Toolkit content.",
                    "    [bold yellow]HINT[/bold yellow] Use an organization directory if you use the repository for more than Toolkit.",
                    "    [dim]The current directory is the default.[/dim]",
                ]
            )
        )

        organization_dir_raw = questionary.text(message="", default="").unsafe_ask()
        return Path(organization_dir_raw.strip())

    @staticmethod
    def _get_download_data(selected: Packages) -> bool:
        example_data = {
            module.name for package in selected.values() for module in package.modules if module.has_example_data
        }
        download_data = False
        if example_data:
            download_data = questionary.confirm(
                f"The modules {humanize_collection(example_data)} has example data. Would you like to download it?",
                default=True,
            ).unsafe_ask()
        return download_data

    def _select_modules_in_package(self, package: Package) -> builtins.list[ModuleDirectory]:
        dependencies: set[str] = set()
        for module in package.modules:
            if not module.module_toml:
                continue
            for dependency in module.module_toml.dependencies:
                dependencies.add(dependency)

        choices = sorted(
            [
                questionary.Choice(
                    title=module.title or module.name,
                    value=module,
                    checked=(module.name in dependencies)
                    or (module.module_toml.is_selected_by_default if module.module_toml else False),
                    disabled="required" if module.name in dependencies else None,
                )
                for module in package.modules
            ],
            key=lambda choice: not choice.checked,
        )

        return questionary.checkbox(
            f"Which modules in {package.name} would you like to add?",
            instruction="Use arrow up/down, press space to select item(s) and enter to save",
            choices=choices,
            qmark=INDENT,
            pointer=POINTER,
            style=QUESTIONARY_STYLE,
            validate=lambda choices: True if choices else "You must select at least one module.",
        ).unsafe_ask()

    def _select_packages(self, packages: Packages, existing_module_names: builtins.list[str] | None = None) -> Packages:
        adding_to_existing = False
        if existing_module_names is not None:
            adding_to_existing = True
            for item in packages.values():
                item.modules = [module for module in item.modules if module.name not in existing_module_names]

        selected = Packages()

        while True:
            if "bootcamp" in selected:
                break
            if len(selected) > 0:
                print("\n[bold]You have selected the following:[/]\n")

                tree = self._create_tree(selected)
                print(Padding.indent(tree, 5))
                print("\n")

                if not questionary.confirm(
                    "Would you like to make changes to the selection?", default=False
                ).unsafe_ask():
                    break

            if not any([len(package.modules) > 0 for package in packages.values()]):
                print("No more modules available.")
                break

            choices = [
                questionary.Choice(
                    title=f"{package.title}: {package.description} ({len(package.modules)})", value=package
                )
                for package in [
                    package for package in packages.values() if len(package.modules) > 0 or package.name == "empty"
                ]
            ]

            package: Package = questionary.select(
                "Which package would you like to use?",
                instruction="Use arrow up/down and ⮐  to save",
                choices=choices,
                pointer=POINTER,
                style=QUESTIONARY_STYLE,
            ).unsafe_ask()

            if package is None:
                raise typer.Exit(code=0)

            if package.can_cherry_pick and (
                len(package.modules) > 1 or (adding_to_existing and len(package.modules) > 0)
            ):
                selection = self._select_modules_in_package(package)
            else:
                selection = package.modules

            selected[package.name] = Package(
                name=package.name,
                title=package.title,
                description=package.description,
                modules=selection,
            )
        return selected

    def _find_and_select_module(
        self,
        packages: Packages,
        module_name: str,
        existing_module_names: builtins.list[str],
    ) -> Packages:
        """
        Find a package or module by name and return it as a Packages selection.
        Raises ToolkitError if nothing is found or every matched module is already installed.

        The module_name may use the '<package>:<module>' syntax to disambiguate a module
        that exists in more than one package.

        Args:
            packages (Packages): Available packages
            module_name (str): Module name or package name
            existing_module_names (list[str]): Already installed module names

        Returns:
            Packages: Selected package and module(s)
        """
        existing = set(existing_module_names)

        if ":" in module_name:
            return self._find_and_select_module_in_package(packages, module_name, existing)

        name_lower = module_name.casefold()

        by_package = {name.casefold(): pkg for name, pkg in packages.items()}
        by_module: dict[str, list[tuple[Package, ModuleDirectory]]] = {}
        for pkg in packages.values():
            if pkg.can_cherry_pick:
                for module in pkg.modules:
                    by_module.setdefault(module.name.casefold(), []).append((pkg, module))

        if name_lower in by_package:
            package = by_package[name_lower]
            installable = [m for m in package.modules if m.name not in existing]
            if not installable:
                raise ToolkitError(f"All modules in package '{package.name}' are already installed in this project.")
            already_skipped = [m.name for m in package.modules if m.name in existing]
            if already_skipped:
                print(f"[yellow]Skipping already installed modules: {', '.join(already_skipped)}[/]")
            print(f"[green]Selected package '{package.name}' ({len(installable)} module(s)).[/]")
            selected = Packages()
            selected[package.name] = Package(
                name=package.name,
                title=package.title,
                description=package.description,
                modules=installable,
            )
            return selected

        if name_lower in by_module:
            matches = by_module[name_lower]
            if len(matches) > 1:
                pkg_names = ", ".join(f"'{pkg.name}'" for pkg, _ in matches)
                examples = ", ".join(f"'{pkg.name}:{module_name}'" for pkg, _ in matches)
                raise ToolkitError(
                    f"Module '{module_name}' exists in multiple packages: {pkg_names}. "
                    f"Use the '<package>:<module>' syntax to disambiguate, for example {examples}."
                )
            found_package, found_module = matches[0]
            if found_module.name in existing:
                raise ToolkitError(f"Module '{found_module.name}' is already installed in this project.")
            print(f"[green]Selected module '{found_module.name}' from package '{found_package.name}'.[/]")
            selected = Packages()
            selected[found_package.name] = Package(
                name=found_package.name,
                title=found_package.title,
                description=found_package.description,
                modules=[found_module],
            )
            return selected

        close = difflib.get_close_matches(name_lower, list(by_package) + list(by_module), n=1)
        if close:
            match = close[0]
            suggestion = by_package[match].name if match in by_package else by_module[match][0][1].name
            raise ToolkitError(f"'{module_name}' not found. Did you mean '{suggestion}'?")
        raise ToolkitError(
            f"'{module_name}' not found as a package name or module name in any cherry-pickable package."
        )

    @staticmethod
    def _find_and_select_module_in_package(
        packages: Packages,
        package_and_module: str,
        existing: set[str],
    ) -> Packages:
        """
        Find a module in a specific package using the '<package>:<module>' syntax and
        return it as a Packages selection.

        Args:
            packages (Packages): Available packages
            package_and_module (str): Package and module name
            existing (set[str]): Installed module names

        Returns:
            Packages: Selected package and module
        """
        if package_and_module.count(":") != 1:
            raise ToolkitError(
                f"Invalid syntax '{package_and_module}'. Expected exactly one ':' separating "
                f"'<package>:<module>', found {package_and_module.count(':')}."
            )
        package_part, _, module_part = package_and_module.partition(":")
        if not package_part or not module_part:
            raise ToolkitError(f"Invalid syntax '{package_and_module}'. Expected format '<package>:<module>'.")

        by_package = {name.casefold(): pkg for name, pkg in packages.items()}
        package = by_package.get(package_part.casefold())
        if package is None:
            close = difflib.get_close_matches(package_part.casefold(), list(by_package), n=1)
            suggestion = f" Did you mean '{by_package[close[0]].name}'?" if close else ""
            raise ToolkitError(f"Package '{package_part}' not found.{suggestion}")
        if not package.can_cherry_pick:
            raise ToolkitError(f"Package '{package.name}' does not support cherry-picking individual modules.")

        module_lower = module_part.casefold()
        by_package_module = {m.name.casefold(): m for m in package.modules}
        module = by_package_module.get(module_lower)
        if module is None:
            close = difflib.get_close_matches(module_lower, list(by_package_module), n=1)
            suggestion = f" Did you mean '{by_package_module[close[0]].name}'?" if close else ""
            raise ToolkitError(f"Module '{module_part}' not found in package '{package.name}'.{suggestion}")

        if module.name in existing:
            raise ToolkitError(f"Module '{module.name}' is already installed in this project.")

        print(f"[green]Selected module '{module.name}' from package '{package.name}'.[/]")
        selected = Packages()
        selected[package.name] = Package(
            name=package.name,
            title=package.title,
            description=package.description,
            modules=[module],
        )
        return selected

    @staticmethod
    def _verify_clean(modules_root_dir: Path, clean: bool) -> Literal["new", "clean"]:
        if clean:
            return "clean"
        if not modules_root_dir.is_dir():
            return "new"
        user_selection = questionary.select(
            f"Directory {modules_root_dir} already exists. What would you like to do?",
            choices=[
                questionary.Choice("Abort", "abort"),
                questionary.Choice("Overwrite (clean existing)", "clean"),
            ],
            pointer=POINTER,
            style=QUESTIONARY_STYLE,
            instruction="use arrow up/down and " + "⮐ " + " to save",
        ).unsafe_ask()
        if user_selection == "abort":
            print("Aborting...")
            raise typer.Exit()
        return "clean"

    def upgrade(self, organization_dir: Path, verbose: bool = False, force: bool = False) -> Changes:
        module_version = self._get_module_version(organization_dir)
        cli_version = parse_version(__version__)

        if cli_version < module_version:
            upgrade = "poetry add cognite-toolkit@" if CLICommands.use_poetry() else "pip install cognite-toolkit=="
            print(
                f"Modules are at a higher version ({module_version}) than the installed CLI ({__version__})."
                f"Please upgrade the CLI to match the modules: `{upgrade}{module_version}`."
            )
            return Changes()

        if cli_version == module_version:
            print("The modules are already at the same version as the CLI.")
            return Changes()

        if module_version < Version(SUPPORT_MODULE_UPGRADE_FROM_VERSION):
            print(
                f"The modules upgrade command is not supported for versions below {SUPPORT_MODULE_UPGRADE_FROM_VERSION}."
            )
            return Changes()

        git_installed = Git.is_installed()
        use_git = git_installed and Git.is_git_repo()
        if not git_installed:
            self.warn(MediumSeverityWarning("git is not installed. It is strongly recommended to use version control."))
        elif not use_git:
            self.warn(MediumSeverityWarning("git repository not initiated. Did you forget to run `git init`?"))
        else:
            try:
                uncommitted = Git.get_uncommitted_changes(
                    (organization_dir / MODULES).resolve(),
                    f"{organization_dir.resolve().as_posix()}/config.*.yaml",
                    Path.cwd() / "cdf.toml",
                    Path.cwd() / ".github" / "workflows",
                )
            except RuntimeError as e:
                self.warn(MediumSeverityWarning(f"Could not check for uncommitted changes: {e}"))
                uncommitted = []
            if uncommitted and force:
                self.warn(
                    MediumSeverityWarning(
                        f"Uncommitted changes detected in {humanize_collection(uncommitted)}. "
                        "Proceeding with the upgrade because --force is set."
                    )
                )
            elif uncommitted:
                print(
                    f"Uncommitted changes detected in {humanize_collection(uncommitted)}. "
                    "Please commit your changes before upgrading the modules."
                )
                return Changes()
        # Update the docstring of the change 'UpdateModuleVersion' to be more informative
        UpdateModuleVersion.__doc__ = UPDATE_MODULE_VERSION_DOCSTRING.format(
            module_version=module_version, cli_version=cli_version
        )
        UpdateDockerImageVersion.__doc__ = UPDATE_IMAGE_VERSION_DOCSTRING.format(
            module_version=module_version, cli_version=cli_version
        )

        workflow_dir = Path.cwd() / ".github" / "workflows"
        changes = Changes.load(module_version, organization_dir, workflow_dir if workflow_dir.exists() else None)
        if not changes:
            print("No changes required.")
            return changes

        print(
            Panel(
                f"Found {len(changes)} changes from {module_version} to {cli_version}",
                title="Upgrade Modules",
                style="green",
                expand=False,
            )
        )

        total_changed: set[Path] = set()
        iterable = changes if verbose else track(changes, description="Applying changes")
        for change in iterable:
            color = "green"
            changed_files: set[Path] = set()
            if change.has_file_changes:
                if isinstance(change, AutomaticChange):
                    changed_files = change.do()
                    color = "yellow" if changed_files else "green"
                    total_changed.update([file.resolve(strict=False) for file in changed_files])
                elif isinstance(change, ManualChange):
                    changed_files = change.needs_to_change()
                    color = "red" if changed_files else "green"
            if verbose:
                print(
                    Panel(
                        f"Change: {type(change).__name__}",
                        style=color,
                        expand=False,
                    )
                )
                if not changed_files and change.has_file_changes:
                    suffix = "have been changed" if isinstance(change, AutomaticChange) else "need to be changed"
                    print(f"No files {suffix}.")
            else:
                if isinstance(change, ManualChange):
                    print(Markdown(change.instructions(changed_files)))
                elif isinstance(change, AutomaticChange) and verbose:
                    print("The following files have been changed:")
                    for file in changed_files:
                        if file.is_relative_to(organization_dir):
                            print(Markdown(f"  - {file.relative_to(organization_dir).as_posix()}"))
                        else:
                            print(Markdown(f"  - {file.as_posix()}"))
            if verbose:
                print(Markdown(change.__doc__ or "Missing description."))
                print(Rule())

        summary = ["All automatic changes have been applied."]
        color = "green"
        if total_changed:
            summary.append(f"A total of {len(total_changed)} files have been changed.")
        else:
            summary.append("No files have been changed.")
        if manual_changes := [change for change in changes if isinstance(change, ManualChange)]:
            summary.append(
                f"A total of {len(manual_changes)} changes require manual intervention: {', '.join([type(change).__name__ for change in manual_changes])}."
            )
            color = "yellow"
        if use_git and total_changed:
            summary.append("\nPlease review the changes and commit them if you are satisfied.")
            summary.append("You can use `git diff` to see the changes or use your IDE to inspect the changes.")
            summary.append(
                "If you are not satisfied with the changes, you can use `git checkout -- <file>` to revert "
                "a file or `git checkout .` to revert all changes."
            )
        print(Panel("\n".join(summary), title="Upgrade Complete", style=color, expand=False))
        return changes

    @staticmethod
    def _get_module_version(project_path: Path) -> Version:
        cdf_toml = CDFToml.load_module_context(use_singleton=False)
        # After `0.3.0` the version is in the CDF TOML file
        if cdf_toml.is_loaded_from_file and cdf_toml.modules.version:
            return parse_version(cdf_toml.modules.version)

        elif (system_yaml := project_path / "_system.yaml").exists():
            # From 0.2.0a3 we have the _system.yaml on the root of the project
            content = read_yaml_file(system_yaml)
        elif (system_yaml := project_path / "cognite_modules" / "_system.yaml").exists():
            # Up to 0.2.0a2 we have the _system.yaml in the cognite_modules folder
            content = read_yaml_file(system_yaml)
        else:
            raise ToolkitRequiredValueError(
                "No 'cdf.toml' or '_system.yaml' file found in project."
                "This is needed to determine the version of the modules."
            )
        return parse_version(content.get("cdf_toolkit_version", "0.0.0"))

    @classmethod
    def _list_row_from_module(
        cls, module: ModuleLineageItem, organization_dir: Path
    ) -> dict[str, str | int | dict[str, int]]:
        resource_folders = {item.type.resource_folder for item in module.resource_lineage}
        return {
            "module_name": module.module_path.name,
            "resource_folders": len(resource_folders),
            "resources": len(module.resource_lineage),
            "insights": {name: count for name, count in sorted(module.insights_summary.items()) if count},
            "syntax_warnings": module.insights_summary.get(WARNING_TYPE, 0),
            "build_result": "Success" if module.is_success else module.status,
            "location": cls._module_location_display(module.module_path, organization_dir),
        }

    @staticmethod
    def _module_location_display(module_path: Path, organization_dir: Path) -> str:
        resolved_module = module_path.resolve()
        resolved_org = organization_dir.resolve()
        if resolved_module.is_relative_to(resolved_org):
            return resolved_module.relative_to(resolved_org).as_posix()
        return relative_to_if_possible(resolved_module).as_posix()

    def list(
        self,
        organization_dir: Path,
        build_env_name: str | None,
        output_format: Literal["table", "json"] = "table",
        config_yaml: Path | None = None,
    ) -> None:
        if organization_dir in {Path("."), Path("./")}:
            organization_dir = Path.cwd()
        effective_build_env = build_env_name or DEFAULT_ENV
        # Directory checks and the temporary build can both print diagnostics before rendering the list.
        with redirect_stdout(sys.stderr) if output_format == "json" else nullcontext():
            verify_module_directory(organization_dir, effective_build_env)
            lineage = BuildV2Command(
                print_warning=self.print_warning,
                skip_tracking=True,
                silent=self.silent,
                client=self._client,
            ).tmp_build(organization_dir, config_yaml=config_yaml, client=self._client)

        if output_format == "json":
            output = {
                "environment": effective_build_env,
                "organization_dir": organization_dir.as_posix(),
                "modules_summary": lineage.modules_summary,
                "insights_summary": lineage.insights_summary,
                "modules": [
                    self._list_row_from_module(module, organization_dir)
                    for module in sorted(lineage.module_lineage, key=lambda item: item.module_id)
                ],
            }
            # Use plain stdout to keep output machine-parseable and avoid Rich markup processing.
            sys.stdout.write(f"{json.dumps(output, indent=2, sort_keys=True)}\n")
            return

        self._display_modules_list(lineage, effective_build_env, organization_dir)

    def _display_modules_list(
        self,
        lineage: BuildLineage,
        build_env_name: str,
        organization_dir: Path,
    ) -> None:
        modules = sorted(lineage.module_lineage, key=lambda item: item.module_id)
        resource_count = sum(len(module.resource_lineage) for module in modules)
        resource_type_count = len({item.type for module in modules for item in module.resource_lineage})
        processed = lineage.modules_summary.get("processed", len(modules))
        succeeded = lineage.modules_summary.get("succeeded", sum(1 for module in modules if module.is_success))
        failed = lineage.modules_summary.get("failed", processed - succeeded)

        loaded_lines = [
            f"[green]✓[/] [bold]{processed}[/] modules",
            f"[green]✓[/] [bold]{resource_count}[/] resources of {resource_type_count} different types.",
        ]
        if succeeded:
            loaded_lines.append(f"[green]✓[/] [bold]{succeeded}[/] succeeded")
        if failed:
            loaded_lines.append(f"[red]✗[/] [bold]{failed}[/] failed")

        max_severity = 0
        insight_lines = []
        ordered_insights = self._ordered_insight_counts(lineage.insights_summary)
        for insight_type, count in ordered_insights:
            max_severity = max(max_severity, _INSIGHT_SEVERITY.get(insight_type, InsightDefinition.severity))
            insight_lines.append(self._format_insight_line(insight_type, count))
        if not insight_lines:
            insight_lines.append("[green]✓[/] No insights")

        if failed:
            max_severity = max(max_severity, BuildError.severity)

        match max_severity:
            case severity if severity < 15:
                border_color = "green"
                recommendation = "[green]✓[/] [bold]All modules look good.[/bold]\nReady to build and deploy."
            case severity if 15 <= severity <= 35:
                border_color = "yellow"
                recommendation = (
                    "[yellow]![/] [bold]Review warnings before deploying.[/bold]\n"
                    "Modules built, but some resources may be ignored or rejected."
                )
            case _:
                border_color = "red"
                recommendation = (
                    "[red]✗[/] [bold]Fix errors before deploying.[/bold]\n"
                    "One or more modules have issues that will block deployment."
                )

        org_display = relative_to_if_possible(organization_dir).as_posix()
        summary_sections = [
            ToolkitPanelSection(title="Directory", description=org_display),
            ToolkitPanelSection(title="Environment", description=build_env_name),
            ToolkitPanelSection(title="Loaded", content=loaded_lines),
            ToolkitPanelSection(title="Insights", content=insight_lines),
            ToolkitPanelSection(content=[recommendation]),
        ]
        print(
            ToolkitPanel(
                Group(*summary_sections),
                title=f"{build_env_name} modules",
                border_style=border_color,
            )
        )

        table = ToolkitTable(title="Module details")
        table.add_column("Module", no_wrap=True)
        table.add_column("Status", no_wrap=True)
        table.add_column("Resources", justify="right", no_wrap=True)
        table.add_column("Insights", min_width=24, overflow="fold")
        table.add_column("Syntax warnings", justify="right", no_wrap=True)

        for module in modules:
            name_style = self._module_guide_color(module)
            table.add_row(
                f"[bold {name_style}]{module.module_path.name}[/]",
                self._format_module_status(module),
                f"{len(module.resource_lineage):,}",
                self._format_module_insights(module.insights_summary),
                self._format_syntax_warnings(module.insights_summary.get(WARNING_TYPE, 0)),
            )

        print(table)

    @staticmethod
    def _ordered_insight_counts(insights_summary: dict[str, int]) -> tuple[tuple[str, int], ...]:
        known = [(name, insights_summary[name]) for name in _INSIGHT_ORDER if insights_summary.get(name, 0)]
        extras = sorted(
            (name, count) for name, count in insights_summary.items() if name not in _INSIGHT_SEVERITY and count
        )
        return tuple(known + extras)

    @classmethod
    def _format_insight_line(cls, insight_type: str, count: int) -> str:
        style, icon = _INSIGHT_STYLE.get(insight_type, ("white", "•"))
        return f"[{style}]{icon} [bold]{count}[/] {insight_type}[/]"

    @classmethod
    def _format_module_insights(cls, insights_summary: dict[str, int]) -> str:
        lines = []
        for insight_type, count in cls._ordered_insight_counts(insights_summary):
            if insight_type == WARNING_TYPE:
                continue
            lines.append(cls._format_insight_line(insight_type, count))
        if not lines:
            return "[green]✓[/]"
        return "  ".join(lines)

    @staticmethod
    def _format_syntax_warnings(count: int) -> str:
        if count == 0:
            return "[green]0[/]"
        style, icon = _INSIGHT_STYLE[WARNING_TYPE]
        return f"[{style}]{icon} {count:,}[/]"

    @classmethod
    def _module_guide_color(cls, module: ModuleLineageItem) -> str:
        if not module.is_success:
            return "red"
        max_severity = 0
        for insight_type, count in module.insights_summary.items():
            if count:
                max_severity = max(max_severity, _INSIGHT_SEVERITY.get(insight_type, InsightDefinition.severity))
        if max_severity >= 15:
            return "yellow"
        return "green"

    @classmethod
    def _format_module_status(cls, module: ModuleLineageItem) -> str:
        color = cls._module_guide_color(module)
        if module.is_success:
            return f"[{color}]SUCCESS[/]"
        return f"[{color}]FAILED[/]"

    def add(self, organization_dir: Path, deployment_pack: str | None = None) -> None:
        verify_module_directory(organization_dir, None)
        environments = sorted(
            path.name.removeprefix("config.").removesuffix(".yaml")
            for path in organization_dir.glob("config.*.yaml")
            if path.is_file()
        )
        if environments:
            build_env = environments[0]
        else:
            default = BuildConfigYAML.load_default(organization_dir)
            print(
                f"No config.[env].yaml files found in {organization_dir}."
                f"This is required to add modules. Creating {default.filename}."
            )
            safe_write(default.filepath, yaml_safe_dump(default.dump()))
            environments.append(default.environment.validation_type)
            build_env = default.environment.validation_type

        existing_module_names = self._find_existing_modules(organization_dir, build_env)
        available_packages, modules_source_path = self._get_available_packages()

        if deployment_pack is not None:
            added_packages = self._find_and_select_module(available_packages, deployment_pack, existing_module_names)
        else:
            added_packages = self._select_packages(available_packages, existing_module_names)

        download_data = self._get_download_data(added_packages)
        self._create(
            organization_dir=organization_dir,
            selected_packages=added_packages,
            environments=environments,
            mode="update",
            download_data=download_data,
            modules_source_path=modules_source_path,
        )

    @classmethod
    def _find_existing_modules(cls, organization_dir: Path, build_env: str) -> builtins.list[str]:
        """
        Returns a list of existing module names in the given organization directory and build environment.
        """
        build_input = BuildV2Command._read_file_system(
            organization_dir=organization_dir,
            config_yamls=[organization_dir / f"config.{build_env}.yaml"],
            user_selected_modules=[f"{MODULES}/"],
        )

        scan_result = BuildV2Command._find_modules(build_input, "module add")
        return [module.name for module in scan_result.modules]

    def _get_available_packages(self, user_library: Library | None = None) -> tuple[Packages, Path]:
        """
        Returns a list of available packages, either from the CDF TOML file or from external libraries if the feature flag is enabled.
        """

        cdf_toml = CDFToml.load_module_context()

        if self._module_source_dir is None:
            if user_library:
                libraries = {"userdefined": user_library}
            elif cdf_toml.libraries:
                libraries = cdf_toml.libraries
            else:
                self.warn(LowSeverityWarning("No libraries defined in cdf.toml. Using default library."))
                libraries = CDFToml.load_default().libraries
                if not libraries:
                    raise ToolkitError("Toolkit Bug: Default cdf.toml in resources is missing Library configuration.")

            for library_name, library in libraries.items():
                try:
                    if library_name:
                        self._additional_tracking_info.downloaded_library_ids.add(library_name)

                    print(f"[green]Adding library {library_name} from {library.url}[/]")
                    # Extract filename from URL, fallback to library_name.zip if no filename found
                    from urllib.parse import urlparse

                    url_path = urlparse(library.url).path
                    filename = (
                        url_path.split("/")[-1] if url_path and url_path.split("/")[-1] else f"{library_name}.zip"
                    )
                    file_path = self._temp_download_dir / filename
                    self._download(library.url, file_path)
                    self._unpack(file_path)
                    packages = Packages().load(file_path.parent)
                    if packages.warnings:
                        for warning in packages.warnings:
                            self.warn(warning)
                    self._validate_packages(packages, f"library {library_name}")

                    # Track deployment pack download for each package and module
                    for package in packages.values():
                        if package.id:
                            self._additional_tracking_info.downloaded_package_ids.add(package.id)

                        for module in package.modules:
                            if module.module_id:
                                self._additional_tracking_info.downloaded_module_ids.add(module.module_id)

                    return packages, file_path.parent
                except Exception as e:
                    if isinstance(e, ToolkitError):
                        raise e
                    else:
                        raise ToolkitError(
                            f"An unexpected error occurred during downloading {library.url} to {file_path}: {e}"
                        ) from e

                    raise ToolkitError(f"Failed to add library {library_name}, {e}")
            # If no libraries are specified or the flag is not enabled, raise an error
            raise ValueError("No valid libraries found.")
        else:
            if user_library:
                self.warn(
                    MediumSeverityWarning(
                        "External library provided but not enabled in cdf.toml. Please enable the feature flag and try again."
                    )
                )

            if self._module_source_dir is None:
                self.warn(
                    MediumSeverityWarning("No external libraries and no local module source directory specified.")
                )
                return Packages(), Path(".")
            packages = Packages.load(self._module_source_dir)
            self._validate_packages(packages, self._module_source_dir.name)
            return packages, self._module_source_dir

    def _validate_packages(self, packages: Packages, source_name: str) -> None:
        """
        Validates that packages are properly configured and have accessible modules.
        Raises descriptive errors for common misconfigurations.
        """
        if not packages:
            raise ToolkitError(
                f"No packages found in {source_name}. "
                "This may be due to a misconfigured packages.toml file or missing module directories."
            )

        # Check for packages with no modules
        empty_packages = [pkg.name for pkg in packages.values() if not pkg.modules]
        if empty_packages:
            self.warn(
                MediumSeverityWarning(
                    f"The following packages in {source_name} have no modules: {', '.join(empty_packages)}. "
                    "This may indicate a misconfiguration in packages.toml."
                )
            )

        # Check for missing module directories
        missing_paths = []
        for package in packages.values():
            for module in package.modules:
                if not module.path.exists():
                    missing_paths.append(f"{module.name} ({module.path})")

        if missing_paths:
            raise ToolkitError(
                f"The following module paths in {source_name} do not exist:\n"
                f"{chr(10).join(f'  - {path}' for path in missing_paths)}\n"
                "This may be due to:\n"
                "- Incorrect paths in packages.toml\n"
                "- Missing module directories\n"
                "- Corrupted or incomplete module installation"
            )

    def _download(self, url: str, file_path: Path) -> None:
        """
        Downloads a file from a URL to the specified output path.
        If the file already exists, it deletes it before downloading.
        """
        try:
            # normally the context manager exit should handle this, but if the process is killed the file will not be deleted
            if file_path.exists():
                file_path.unlink()

            with httpx2.stream("GET", url, follow_redirects=True) as response:
                response.raise_for_status()  # Raise an exception for HTTP errors

                total_size = int(response.headers.get("content-length", 0))

                with Progress() as progress:
                    task = progress.add_task("Download", total=total_size)
                    with open(file_path, "wb") as f:
                        for chunk in response.iter_bytes(chunk_size=8192):
                            f.write(chunk)
                            progress.update(task, advance=len(chunk))

        except httpx2.HTTPError as e:
            raise ToolkitError(f"Error downloading file from {url}: {e}") from e

    def _unpack(self, file_path: Path) -> None:
        """
        Unzips the downloaded file to the specified output path.
        If the file is not a zip file, it raises an error.
        """
        total_size = file_path.stat().st_size if file_path.exists() else 0

        try:
            with Progress() as progress:
                unzip = progress.add_task("Unzipping", total=total_size)
                with zipfile.ZipFile(file_path, "r") as zip_ref:
                    zip_ref.extractall(file_path.parent)
                    progress.update(unzip, advance=total_size)
        except zipfile.BadZipFile as e:
            raise ToolkitError(f"Error unpacking zip file {file_path}: {e}") from e
        except Exception as e:
            raise ToolkitError(f"An unexpected error occurred while unpacking {file_path}: {e}") from e
