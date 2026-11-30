import difflib
from collections import defaultdict
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, cast

from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import (
    BuildInput,
    ModuleDirectory,
)
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._config import VariableLocation, VariableSource
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._module import (
    AmbiguousSelection,
    BuildVariable,
    InvalidBuildVariable,
    MisplacedModule,
    ModuleScanResult,
    NonExistingModuleName,
)
from cognite_toolkit._cdf_tk.constants import (
    AGENT_EVAL_DIRECTORY,
    EXCL_FILES,
    MODULES,
    RESOURCE_FOLDERS_WITH_CODE_BUNDLES,
)
from cognite_toolkit._cdf_tk.data_classes._insights import BuildError
from cognite_toolkit._cdf_tk.data_classes._types import AbsoluteFilePath, RelativeDirPath, RelativeFilePath
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.resource_ios import RESOURCE_BASE_IO_BY_FOLDER_NAME_INCLUDE_ALPHA, ResourceTypes


class ModuleParser:
    @classmethod
    def parse(
        cls,
        build: BuildInput,
        user_selected_modules: set[RelativeDirPath | str] | None,
        source_by_module_id: dict[RelativeDirPath, ModuleDirectory],
        orphan_yaml_files: list[RelativeFilePath],
    ) -> ModuleScanResult:
        module_ids = list(source_by_module_id.keys())
        available_paths = cls._expand_parents(module_ids)

        invalid_variables: list[InvalidBuildVariable] = []
        module_sources: list[ModuleDirectory] = []
        all_selected_modules: set[RelativeDirPath | str] = set()
        if build.config_files is None and user_selected_modules is not None:
            # Variables are only available when building with config files
            all_selected_modules.update(user_selected_modules)
            selected_modules = cls._select_modules(module_ids, user_selected_modules)
            module_sources.extend(source_by_module_id[module] for module in selected_modules)
        elif build.config_files is not None:
            for config_file in build.config_files:
                # A config file can be missing selected section, which will trigger the use of the CLI-arg
                # or if not given interactively prompt the user for selection. This is handled in the BuildInput class.
                # For more than one config file, and error is already raised as then we require selected modules
                # set for each config file.
                config_selected_modules = config_file.selected_modules or user_selected_modules
                if config_selected_modules is None:
                    raise RuntimeError(
                        "Bug in Toolkit: No selected modules provided to parse modules for config file "
                        f"{config_file.path}"
                    )
                selected_modules = cls._select_modules(module_ids, config_selected_modules)
                selected_paths = cls._expand_parents(selected_modules)
                build_variables, invalid_config_variables = cls._parse_variables(
                    config_file.variables,
                    available_paths,
                    selected_paths,
                    config_file.path,
                    config_file.variable_sources,
                )
                all_selected_modules.update(config_selected_modules)
                invalid_variables.extend(invalid_config_variables)
                for module in selected_modules:
                    source = source_by_module_id[module]
                    module_specific_variables = cls._as_module_variables(build_variables, module)
                    if module_specific_variables:
                        for iteration, variables in module_specific_variables.items():
                            module_sources.append(
                                source.model_copy(update={"variables": variables, "iteration": iteration or 0})
                            )
                    else:
                        module_sources.append(source)
        else:
            raise RuntimeError("Bug in Toolkit: No config files or selected modules provided to parse modules.")

        module_paths_by_name: dict[str, list[RelativeDirPath]] = defaultdict(list)
        for module_path in module_ids:
            module_paths_by_name[module_path.name].append(module_path)

        non_existing_module_names = cls._get_non_existing_module_names(
            {name for name in all_selected_modules if isinstance(name, str)}, set(module_paths_by_name.keys())
        )

        return ModuleScanResult(
            module_dir=build.module_dir,
            modules=module_sources,
            invalid_variables=invalid_variables,
            non_existing_module_names=non_existing_module_names,
            misplaced_modules=cls._get_misplaced_modules(set(module_ids)),
            ambiguous_selection=cls._get_ambiguous_selection(module_paths_by_name, all_selected_modules),
            orphan_yaml_files=orphan_yaml_files,
        )

    @classmethod
    def _as_module_variables(
        cls, build_variables: dict[Path, dict[int | None, list[BuildVariable]]], module: Path
    ) -> dict[int | None, list[BuildVariable]]:
        module_specific_variables: dict[int | None, list[BuildVariable]] = defaultdict(list)
        for path in [module, *module.parents]:
            if path_variables := build_variables.get(path):
                for iteration, variables in path_variables.items():
                    module_specific_variables[iteration].extend(variables)
        if len(module_specific_variables) <= 1 or None not in module_specific_variables:
            return module_specific_variables

        # There is multiple iterations with shared variables
        shared_variables = module_specific_variables[None]
        variables_by_iteration: dict[int | None, list[BuildVariable]] = defaultdict(list)
        for iteration, variables in module_specific_variables.items():
            if iteration is None:
                continue
            variables_by_iteration[iteration].extend(variables)
            variables_by_iteration[iteration].extend(shared_variables)
        return variables_by_iteration

    @classmethod
    def find_modules(
        cls, module_directory: Path, yaml_files: list[RelativeFilePath] | None = None
    ) -> tuple[dict[RelativeDirPath, ModuleDirectory], list[RelativeDirPath]]:
        """Find all module in the given directory and return a mapping of module id to ModuleDirectory, and a list of orphan yaml files.

        Args:
            module_directory: The directory to search for modules in.
            yaml_files: A list of yaml files to search for modules in. If None, all yaml files in the directory will be searched.

        Returns:
            A tuple of a dictionary mapping module id to ModuleDirectory, and a list of orphan yaml files.

        """
        if yaml_files is None:
            search_files = [yaml_file.relative_to(module_directory) for yaml_file in module_directory.rglob("*.y*ml")]
        else:
            search_files = yaml_files
        source_by_module_id: dict[RelativeDirPath, ModuleDirectory] = {}
        orphan_files: list[RelativeDirPath] = []
        for yaml_file in search_files:
            if yaml_file.name in EXCL_FILES:
                continue
            relative_module_path, resource_folder = cls.get_module_path_from_resource_file_path(yaml_file)
            if relative_module_path and resource_folder:
                if cls._is_in_code_bundle_subdirectory(yaml_file, resource_folder):
                    continue
                if Flags.AGENT_EVALS.is_enabled() and cls._is_agent_eval_file(yaml_file, resource_folder):
                    continue
                if relative_module_path not in source_by_module_id:
                    source_by_module_id[relative_module_path] = ModuleDirectory(
                        path=module_directory / relative_module_path,
                        id=relative_module_path,
                    )
                source = source_by_module_id[relative_module_path]
                if resource_folder not in source.resource_files_by_folder:
                    source.resource_files_by_folder[resource_folder] = []
                source.resource_files_by_folder[resource_folder].append(module_directory / yaml_file)
            else:
                orphan_files.append(yaml_file)
        return source_by_module_id, orphan_files

    @staticmethod
    def _is_in_code_bundle_subdirectory(yaml_file: Path, resource_folder: ResourceTypes) -> bool:
        """Return True when YAML lives inside a code-bundle subdirectory of a resource folder.

        For example, ``function_config.yaml`` under ``functions/<externalId>/`` is function code,
        not a CDF resource definition.
        """
        if resource_folder not in RESOURCE_FOLDERS_WITH_CODE_BUNDLES:
            return False
        for parent in yaml_file.parents:
            if parent.name == resource_folder:
                return yaml_file.parent != parent
        return False

    @staticmethod
    def _is_agent_eval_file(yaml_file: Path, resource_folder: ResourceTypes) -> bool:
        """Return True when YAML is part of an agent eval suite, for example ``agents/my_agent/eval/eval.yaml``.

        Eval suites are run with ``cdf agents eval`` and are not CDF resource definitions. Agent definitions
        (``*.Agent.yaml``) are still read, even if they are inside an ``eval`` directory.
        """
        if resource_folder != "agents" or yaml_file.stem.casefold().endswith(".agent"):
            return False
        for parent in yaml_file.parents:
            if parent.name == resource_folder:
                return False
            if parent.name == AGENT_EVAL_DIRECTORY:
                return True
        return False

    @staticmethod
    def get_module_path_from_resource_file_path(resource_file: Path) -> tuple[Path | None, ResourceTypes | None]:
        """Return the module path and resource folder for a given resource file path."""
        for parent in resource_file.parents:
            if parent.name in RESOURCE_BASE_IO_BY_FOLDER_NAME_INCLUDE_ALPHA:
                # We know that all keys in RESOURCE_BASE_IO_BY_FOLDER_NAME_INCLUDE_ALPHA are valid ResourceTypes,
                # so this cast is safe.
                return parent.parent, cast(ResourceTypes, parent.name)
        return None, None

    @classmethod
    def _expand_parents(cls, module_ids: Sequence[Path]) -> set[Path]:
        return {Path("")} | set(module_ids) | {parent for module in module_ids for parent in module.parents}

    @classmethod
    def _select_modules(
        cls, module_paths: Iterable[RelativeDirPath], selection: set[RelativeDirPath | str]
    ) -> list[RelativeDirPath]:
        return [
            module_path
            for module_path in module_paths
            if module_path in selection
            or module_path.name in selection
            or any(parent in selection for parent in module_path.parents)
        ]

    @classmethod
    def _get_non_existing_module_names(
        cls, selected_module_names: set[str], available_names: set[str]
    ) -> list[NonExistingModuleName]:
        non_existing: list[NonExistingModuleName] = []
        for name in sorted(selected_module_names - available_names):
            closest_matches = list(difflib.get_close_matches(name, available_names))
            non_existing.append(NonExistingModuleName(name=name, closest_matches=closest_matches))
        return non_existing

    @classmethod
    def _get_misplaced_modules(cls, module_ids: set[RelativeDirPath]) -> list[MisplacedModule]:
        misplaced_modules: list[MisplacedModule] = []
        for module_path in sorted(module_ids):
            module_parents = set(module_path.parents)
            if parent_modules := (module_ids & module_parents):
                misplaced_modules.append(MisplacedModule(id=module_path, parent_modules=sorted(parent_modules)))
        return misplaced_modules

    @classmethod
    def _get_ambiguous_selection(
        cls, module_paths_by_name: dict[str, list[RelativeDirPath]], selected_modules: set[str | RelativeDirPath]
    ) -> list[AmbiguousSelection]:
        return [
            AmbiguousSelection(
                name=name,
                module_paths=module_paths,
                is_selected=name in selected_modules,
            )
            for name, module_paths in module_paths_by_name.items()
            if len(module_paths) > 1
        ]

    @classmethod
    def _parse_variables(
        cls,
        variables: dict[str, Any],
        available_paths: set[RelativeDirPath],
        selected_paths: set[RelativeDirPath],
        config_path: AbsoluteFilePath,
        variable_sources: dict[VariableLocation, VariableSource] | None = None,
    ) -> tuple[dict[RelativeDirPath, dict[int | None, list[BuildVariable]]], list[InvalidBuildVariable]]:
        variables_by_path_and_iteration: dict[RelativeDirPath, dict[int | None, list[BuildVariable]]] = defaultdict(
            lambda: defaultdict(list)
        )
        sources = variable_sources or {}
        invalid_variables: list[InvalidBuildVariable] = []
        to_check: list[tuple[RelativeDirPath, int | None, dict[str, Any], VariableLocation, VariableSource]] = [
            (Path(""), None, variables, (), VariableSource(file=config_path))
        ]
        while to_check:
            path, iteration, subdict, parent_location, parent_source = to_check.pop()
            for key, value in subdict.items():
                subpath = path / key
                location = (*parent_location, key)
                # Without a known source, the variable is in the same file as its parent, at an unknown position.
                source = sources.get(location) or VariableSource(file=parent_source.file)
                if value is None:
                    # An empty key, e.g. `modules:` without any children, is treated as an empty dict.
                    value = {}
                if isinstance(value, str | float | int | bool):
                    variables_by_path_and_iteration[path][iteration].append(
                        BuildVariable(
                            id=subpath,
                            value=value,
                            is_selected=path in selected_paths,
                            source=source,
                            iteration=iteration,
                        )
                    )
                elif isinstance(value, dict):
                    if subpath in available_paths:
                        to_check.append((subpath, iteration, value, location, source))
                    else:
                        invalid_variables.append(
                            InvalidBuildVariable(
                                id=subpath,
                                value=str(value),
                                is_selected=path in selected_paths,
                                iteration=iteration,
                                source=source,
                                error=BuildError(
                                    code="INVALID-VARIABLE-PATH",
                                    message=f"Invalid variable path: {'.'.join(subpath.parts)}. This does not correspond to the "
                                    f"folder structure inside the {MODULES} directory.",
                                    fix="Ensure that the variable paths correspond to the folder structure inside the modules directory.",
                                    source_file=source.file,
                                    line=source.line,
                                    column=source.column,
                                ),
                            )
                        )
                elif isinstance(value, list):
                    if all(isinstance(item, str | float | int | bool) for item in value):
                        variables_by_path_and_iteration[path][iteration].append(
                            BuildVariable(
                                id=subpath,
                                value=value,
                                is_selected=path in selected_paths,
                                iteration=iteration,
                                source=source,
                            )
                        )
                    elif all(isinstance(item, dict) for item in value):
                        for idx, item in enumerate(value, start=1):
                            item_location = (*location, idx - 1)
                            to_check.append((subpath, idx, item, item_location, sources.get(item_location, source)))
                    else:
                        invalid_variables.append(
                            InvalidBuildVariable(
                                id=subpath,
                                value=str(value),
                                is_selected=path in selected_paths,
                                iteration=iteration,
                                source=source,
                                error=BuildError(
                                    code="INVALID-VARIABLE-TYPE",
                                    message=f"Invalid variable type in list for variable {'.'.join(subpath.parts)}.",
                                    fix="Ensure that all items in the list are of the same supported type either (str, int, float, bool) or dict.",
                                    source_file=source.file,
                                    line=source.line,
                                    column=source.column,
                                ),
                            )
                        )
                else:
                    raise NotImplementedError(f"Unsupported variable type: {type(value)} for variable {subpath}")
        return variables_by_path_and_iteration, invalid_variables
