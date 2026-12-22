import re
import sys
import tomllib
import urllib.parse
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from tomllib import TOMLDecodeError
from typing import Any, ClassVar, Literal, Self, get_args

from packaging.version import Version
from rich import print
from rich.console import Console

from cognite_toolkit import _version
from cognite_toolkit._cdf_tk.constants import RESOURCES_PATH, clean_name
from cognite_toolkit._cdf_tk.exceptions import (
    ToolkitError,
    ToolkitRequiredValueError,
    ToolkitTOMLFormatError,
    ToolkitVersionError,
)
from cognite_toolkit._cdf_tk.tk_warnings import MediumSeverityWarning

# Must match the values of OutputFormat in cognite_toolkit/_cdf_tk/data_classes/_output_format.py
OutputFormatName = Literal["human", "json", "json-compact", "json-pretty"]


@dataclass
class CLIConfig:
    default_organization_dir: Path
    default_env: str | None = None
    default_config_yaml: str | None = None
    default_output_format: OutputFormatName = "human"
    file_encoding: str | None = None
    file_upload_timeout_seconds: int = 120
    has_user_set_default_org: bool = False
    has_user_set_default_env: bool = False

    @classmethod
    def load(cls, raw: dict[str, Any], cwd: Path) -> Self:
        has_user_set_default_org = "default_organization_dir" in raw
        has_user_set_default_env = "default_env" in raw
        default_organization_dir = cwd / raw["default_organization_dir"] if has_user_set_default_org else Path.cwd()
        default_output_format = raw.get("default_output_format", "human")
        if default_output_format not in get_args(OutputFormatName):
            raise ToolkitTOMLFormatError(
                f"Invalid 'default_output_format' {default_output_format!r} in the 'cdf' section. "
                f"Expected one of {', '.join(map(repr, get_args(OutputFormatName)))}."
            )

        return cls(
            default_organization_dir=default_organization_dir,
            default_env=raw.get("default_env"),
            default_config_yaml=raw.get("default_config_yaml"),
            default_output_format=default_output_format,
            file_encoding=raw.get("file_encoding"),
            has_user_set_default_org=has_user_set_default_org,
            has_user_set_default_env=has_user_set_default_env,
            file_upload_timeout_seconds=raw.get("file_upload_timeout_seconds", 120),
        )


@dataclass
class ModulesConfig:
    version: str
    packages: dict[str, list[str]] = field(default_factory=dict)

    @classmethod
    def load(cls, raw: dict[str, Any], alpha_flags: dict[str, bool]) -> Self:
        version = raw["version"]
        packages = raw.get("packages", {})
        if (
            version == _version.__version__
            or cls._is_help_command()
            or cls._is_upgrade_command()
            or cls._is_dev_version()
            or (
                cls._is_minor_version_compatible(version, _version.__version__)
                and cls._no_active_unknown_alpha_flags(alpha_flags)
            )
        ):
            return cls(version=version, packages=packages)

        raise ToolkitVersionError(
            f"Version mismatch between cdf.toml and CLI:\n"
            f"  - cdf.toml version:       {version}\n"
            f"  - Installed CLI version: {_version.__version__}\n"
            f"\n"
            f"To resolve this, do one of the following:\n"
            f"  - Upgrade the modules to match the CLI:\n"
            f"      cdf modules upgrade\n"
            f"  - Downgrade the CLI to match the modules:\n"
            f"      pip install cognite-toolkit=={version}"
        )

    @classmethod
    def _is_help_command(cls) -> bool:
        return "--help" in sys.argv

    @classmethod
    def _is_upgrade_command(cls) -> bool:
        return len(sys.argv) > 2 and sys.argv[1:3] == ["modules", "upgrade"]

    @classmethod
    def _is_dev_version(cls) -> bool:
        return _version.__version__ == "0.0.0"

    @classmethod
    def _is_minor_version_compatible(cls, version1: str, version2: str) -> bool:
        """Checks if two versions are compatible in terms of major and minor version numbers."""
        try:
            v1 = Version(version1)
            v2 = Version(version2)
            return (v1.major, v1.minor) == (v2.major, v2.minor)
        except Exception:
            return False

    @classmethod
    def _no_active_unknown_alpha_flags(cls, alpha_flags: dict[str, bool]) -> bool:
        """Checks if there are no active unknown alpha flags."""
        from cognite_toolkit._cdf_tk.feature_flags import Flags

        known_flags = {clean_name(flag.name) for flag in Flags}
        for flag_name, is_enabled in alpha_flags.items():
            if is_enabled and flag_name not in known_flags:
                return False
        return True


@dataclass
class Library:
    url: str

    def __post_init__(self) -> None:
        self._validate()

    def _validate(self) -> None:
        parsed_url = urllib.parse.urlparse(self.url)

        if not (parsed_url.scheme and parsed_url.netloc):
            raise ValueError("URL is missing scheme or network location (e.g., 'https://domain.com')")

        if parsed_url.scheme != "https":
            raise ValueError("URL must start with 'https'")

        if not parsed_url.path.casefold().endswith(".zip"):
            raise ValueError("URL must point to a .zip file.")

    @classmethod
    def load(cls, raw: dict[str, Any]) -> Self:
        if "url" not in raw:
            raise ValueError("Library configuration must contain 'url' field.")

        return cls(url=raw["url"])


@dataclass
class RuleSection:
    ignore: list[str] = field(default_factory=list)
    enforce: bool = False  # Todo: Change default to True in v0.10

    @classmethod
    def load(cls, raw: dict[str, Any]) -> Self:

        if not isinstance(raw, dict):
            raise ToolkitTOMLFormatError("The 'rules' section must be a table/dictionary.")
        ignore = raw.get("ignore", [])
        if not isinstance(ignore, list):
            raise ToolkitTOMLFormatError("The 'ignore' field in the 'rules' section must be a list of strings.")
        if not all(isinstance(item, str) for item in ignore):
            raise ToolkitTOMLFormatError("All items in the 'ignore' list must be strings.")
        # Todo: Change default to True in v0.10
        enforce = raw.get("enforce", False)
        if not isinstance(enforce, bool):
            raise ToolkitTOMLFormatError("The 'enforce' field in the 'rules' section must be a boolean.")
        return cls(ignore=ignore, enforce=enforce)


@dataclass
class CDFToml:
    """This is the configuration for the CLI and Modules"""

    file_name: ClassVar[str] = "cdf.toml"

    cdf: CLIConfig
    modules: ModulesConfig
    rules: RuleSection = field(default_factory=RuleSection)
    alpha_flags: dict[str, bool] = field(default_factory=dict)
    plugins: dict[str, bool] = field(default_factory=dict)
    libraries: dict[str, Library] = field(default_factory=dict)

    is_loaded_from_file: bool = False

    @classmethod
    def load_module_context(cls, cwd: Path | None = None, use_singleton: bool = True) -> "CDFToml":
        """This is the entry point for loading the cdf.toml file in the context of the CLI application. It will load the
        cdf.toml file from the given path and return an instance of CDFToml. If use_singleton is True, the instance will be
        stored as a singleton and returned on subsequent calls. If there is an error loading the cdf.toml file, it will
        print an error message and exit the program."""
        # This is an entryp point for the CLI application, so we catch any errors and print them nicely
        # before exiting the program.
        try:
            return cls.load(cwd, use_singleton)
        except ToolkitError as err:
            print(f"  [bold red]ERROR ([/][red]{type(err).__name__}[/][bold red]):[/] {err}")
            raise SystemExit(1)

    @classmethod
    def load(cls, cwd: Path | None = None, use_singleton: bool = True) -> "CDFToml":
        """Loads the cdf.toml file from the given path. If use_singleton is True, the instance will be stored as a
        singleton and returned on subsequent calls."""
        global _CDF_TOML
        if use_singleton and _CDF_TOML:
            return _CDF_TOML
        cwd = cwd or Path.cwd()
        file_path = cwd / cls.file_name
        if file_path.exists():
            raw = _read_toml(file_path)

            # No required fields in the cdf section
            cdf = CLIConfig.load(raw["cdf"], cwd) if "cdf" in raw else CLIConfig(cwd)

            rules = RuleSection()
            if "rules" in raw:
                rules = RuleSection.load(raw["rules"])

            alpha_flags = {}
            if "alpha_flags" in raw:
                alpha_flags = {clean_name(k): v for k, v in raw["alpha_flags"].items()}
            if not alpha_flags and "feature_flags" in raw:
                MediumSeverityWarning(
                    "The 'feature_flags' section has been renamed to 'alpha_flags'. Please update your cdf.toml file."
                ).print_warning(console=Console(stderr=True))
                alpha_flags = {clean_name(k): v for k, v in raw["feature_flags"].items()}

            try:
                modules = ModulesConfig.load(raw["modules"], alpha_flags)
            except KeyError as e:
                raise ToolkitRequiredValueError(f"Missing required value in {cls.file_name}: {e.args}")

            plugins = {}
            if "plugins" in raw:
                plugins = {clean_name(k): v for k, v in raw["plugins"].items()}

            libraries = {}
            for k, v in raw.get("library", {}).items():
                try:
                    libraries[k] = Library.load(v)
                except Exception as e:
                    raise ToolkitTOMLFormatError(f"Invalid library configuration for '{k}': {e.args[0]}") from e

            instance = cls(
                cdf=cdf,
                modules=modules,
                alpha_flags=alpha_flags,
                plugins=plugins,
                libraries=libraries,
                is_loaded_from_file=True,
                rules=rules,
            )
            if use_singleton:
                _CDF_TOML = instance
            return instance
        else:
            return cls(
                cdf=CLIConfig(cwd),
                modules=ModulesConfig.load({"version": _version.__version__}, {}),
                is_loaded_from_file=False,
            )

    @classmethod
    def load_default(cls) -> "CDFToml":
        """Loads the bundled default cdf.toml in the toolkit `_resources` folder."""
        return cls.load_module_context(cwd=RESOURCES_PATH, use_singleton=False)

    @classmethod
    def write(cls, organization_dir: Path, env: str = "dev", version: str = _version.__version__) -> None:
        destination = Path.cwd() / CDFToml.file_name
        if destination.exists():
            print("cdf.toml file already exists. Skipping creation.")
            return
        cdf_toml_content = (RESOURCES_PATH / CDFToml.file_name).read_text(encoding="utf-8")
        cdf_toml_content = cdf_toml_content.replace("0.0.0", version)
        config_yaml_path = f"config.{env}.yaml"
        if organization_dir != Path.cwd():
            cdf_toml_content = cdf_toml_content.replace(
                "#<PLACEHOLDER>",
                f'''
default_organization_dir = "{organization_dir.name}"''',
            )
            config_yaml_path = f"{organization_dir.name}/{config_yaml_path}"
        else:
            cdf_toml_content = cdf_toml_content.replace("#<PLACEHOLDER>", "")
        cdf_toml_content = cdf_toml_content.replace("<DEFAULT_CONFIG_YAML_PLACEHOLDER>", config_yaml_path)
        destination.write_text(cdf_toml_content, encoding="utf-8")

    @classmethod
    def set_plugin(cls, plugin_name: str, enabled: bool = True, cwd: Path | None = None) -> Path:
        """Sets the given plugin to enabled/disabled in the [plugins] section of the cdf.toml file.

        The file is updated as text such that comments and formatting are preserved.

        Returns:
            The path to the updated cdf.toml file.
        """
        file_path = (cwd or Path.cwd()) / cls.file_name
        content = file_path.read_text(encoding="utf-8") if file_path.exists() else ""
        file_path.write_text(_set_toml_bool(content, "plugins", plugin_name, enabled), encoding="utf-8")
        return file_path


_TABLE_HEADER_PATTERN = re.compile(r"^\s*\[\[?\s*(?P<name>[^]]+?)\s*\]\]?\s*(#.*)?$")
_KEY_VALUE_PATTERN = re.compile(
    r"^(?P<prefix>\s*(?P<quote>[\"']?)(?P<key>[^\"'=\s#]+)(?P=quote)\s*=\s*)(?P<value>true|false)(?P<suffix>.*)$",
    re.DOTALL,
)
_COMMENTED_KEY_VALUE_PATTERN = re.compile(
    r"^\s*#\s*(?P<quote>[\"']?)(?P<key>[^\"'=\s#]+)(?P=quote)\s*=\s*(?:true|false)\s*(?P<comment>#.*)?$",
    re.DOTALL,
)


def _set_toml_bool(content: str, table: str, key: str, value: bool) -> str:
    """Sets a boolean key in a TOML table by editing the text directly. This preserves comments and formatting."""
    value_str = "true" if value else "false"
    lines = content.splitlines(keepends=True)
    table_start: int | None = None
    table_end = len(lines)
    for no, line in enumerate(lines):
        if match := _TABLE_HEADER_PATTERN.match(line):
            if table_start is not None:
                table_end = no
                break
            if match.group("name") == table:
                table_start = no

    new_line = f"{key} = {value_str}\n"
    if table_start is None:
        if content and not content.endswith("\n"):
            content += "\n"
        return f"{content}\n[{table}]\n{new_line}"

    for no in range(table_start + 1, table_end):
        if (match := _KEY_VALUE_PATTERN.match(lines[no])) and clean_name(match.group("key")) == clean_name(key):
            lines[no] = f"{match.group('prefix')}{value_str}{match.group('suffix')}"
            return "".join(lines)

    # If the key is commented out (e.g. '#data = true # The data plugin'), reuse its trailing comment.
    for no in range(table_start + 1, table_end):
        if (
            (match := _COMMENTED_KEY_VALUE_PATTERN.match(lines[no]))
            and clean_name(match.group("key")) == clean_name(key)
            and (comment := match.group("comment"))
        ):
            new_line = f"{key} = {value_str} {comment.rstrip()}\n"
            break

    header = lines[table_start]
    if not header.endswith("\n"):
        lines[table_start] = header + "\n"
    lines.insert(table_start + 1, new_line)
    return "".join(lines)


def _read_toml(file_path: Path) -> dict[str, Any]:
    # TOML files are required to be UTF-8 encoded
    content = file_path.read_text(encoding="utf-8")
    try:
        return tomllib.loads(content)
    except TOMLDecodeError as e:
        if file_path.is_relative_to(Path.cwd()):
            file_path = file_path.relative_to(Path.cwd())
        extra = ""
        with suppress(Exception):
            # If any errors is raised here, we ignore it and continue
            if result := re.search(r"\(at line (\d+), column (\d+)\)", str(e)):
                line_no = int(result.group(1))
                column_location = int(result.group(2))
                lines = content.splitlines()
                line = lines[line_no - 1]
                prefix = "\n    [blue]HINT: [/blue]"
                if column_location >= len(line):
                    extra = f"{prefix}This is near the end of the line '{line}'"
                elif column_location == 0:
                    extra = f"{prefix}This is near the beginning of the line '{line}'"
                else:
                    extra = f"{prefix}This is near the '{line[:column_location]}' in '{line[column_location:]}'"

        err = ToolkitTOMLFormatError(f"Error reading {file_path.as_posix()!r}: {e!s}{extra}")
        print(f"  [bold red]ERROR ([/][red]{type(err).__name__}[/][bold red]):[/] {err}")
        # We read the CDF.TML file from the module level, so the app has not been loaded yet.
        # Therefore, we raise SystemExit to stop the execution
        raise SystemExit(1)


_CDF_TOML: CDFToml | None = None

if __name__ == "__main__":
    from pprint import pprint

    # This is a test to quickly check that the code works.
    # also useful to check that when you change cdf.toml it is loaded correctly
    _ROOT = Path(__file__).parent.parent.parent
    pprint(CDFToml.load_module_context(_ROOT))  # noqa: T203
