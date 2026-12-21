import errno
import json
import os
import re
import shutil
import stat
import sys
import tempfile
import time
import typing
from abc import abstractmethod
from collections import UserDict, defaultdict
from collections.abc import ItemsView, KeysView, Sequence, ValuesView
from contextlib import contextmanager
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path
from typing import Any, Literal, TypeVar, overload
from zipfile import ZipFile

import yaml
from rich import print

from cognite_toolkit._cdf_tk.cdf_toml import CDFToml
from cognite_toolkit._cdf_tk.constants import ENV_VAR_PATTERN, HINT_LEAD_TEXT, MODULES, URL
from cognite_toolkit._cdf_tk.exceptions import (
    ToolkitYAMLFormatError,
)
from cognite_toolkit._cdf_tk.tk_warnings import EnvironmentVariableMissingWarning, MediumSeverityWarning
from cognite_toolkit._cdf_tk.utils.git_helpers import Git


@overload
def load_yaml_inject_variables(
    filepath: Path | str,
    environment_variables: dict[str, str | None],
    required_return_type: Literal["list"],
    original_filepath: Path | None = None,
) -> tuple[list[dict[str, Any]], EnvironmentVariableMissingWarning | None]: ...


@overload
def load_yaml_inject_variables(
    filepath: Path | str,
    environment_variables: dict[str, str | None],
    required_return_type: Literal["dict"],
    original_filepath: Path | None = None,
) -> tuple[dict[str, Any], EnvironmentVariableMissingWarning | None]: ...


@overload
def load_yaml_inject_variables(
    filepath: Path | str,
    environment_variables: dict[str, str | None],
    required_return_type: Literal["any", "list", "dict"] = "any",
    original_filepath: Path | None = None,
) -> tuple[dict[str, Any] | list[dict[str, Any]], EnvironmentVariableMissingWarning | None]: ...


def load_yaml_inject_variables(
    filepath: Path | str,
    environment_variables: dict[str, str | None],
    required_return_type: Literal["any", "list", "dict"] = "any",
    original_filepath: Path | None = None,
) -> tuple[dict[str, Any] | list[dict[str, Any]], EnvironmentVariableMissingWarning | None]:
    """Loads a YAML file and injects environment variables into it.

    Args:
        filepath (Path | str): Path to the YAML file or file content.
        environment_variables (dict[str, str | None]): Dictionary with environment variables.
        required_return_type (Literal["any", "list", "dict"], optional): The required return type. Defaults to "any".
        original_filepath (Path | None, optional): In case the filepath is a string, this is the original path.
            Used for error messages. Defaults to None.

    Returns:
        tuple[dict[str, Any] | list[dict[str, Any]], EnvironmentVariableMissingWarning | None]: The YAML content
            with the environment variables injected, and a warning if any environment variables were not replaced.

    """
    if isinstance(filepath, str):
        content = filepath
    else:
        content = safe_read(filepath)
    for key, value in environment_variables.items():
        if value is None:
            continue
        content = _inject_variable(content, f"${{{key}}}", str(value))
    warning: EnvironmentVariableMissingWarning | None = None
    if missing_variables := [match.group(1) for match in ENV_VAR_PATTERN.finditer(content)]:
        if isinstance(filepath, Path):
            source = filepath
        elif original_filepath:
            source = original_filepath
        else:
            source = Path("UNKNOWN")
        warning = EnvironmentVariableMissingWarning(source, frozenset(missing_variables))

    result = read_yaml_content(content)

    if required_return_type == "any":
        return result, warning
    elif required_return_type == "list":
        if isinstance(result, list):
            return result, warning
        raise ValueError(f"Expected a list, but got {type(result)}")
    elif required_return_type == "dict":
        if isinstance(result, dict):
            return result, warning
        raise ValueError(f"Expected a dict, but got {type(result)}")
    else:
        raise ValueError(f"Unknown required_return_type {required_return_type}")


def _inject_variable(content: str, placeholder: str, value: str) -> str:
    """Replaces the placeholder with the value in the YAML content.

    Multi-line values (e.g., PEM certificates) cannot be injected as plain text, as the newlines
    would break the YAML structure. If the placeholder is the entire scalar value, the value is
    injected as a double-quoted YAML string instead.
    """
    if placeholder not in content:
        return content
    if "\n" not in value:
        return content.replace(placeholder, value)

    # json.dumps produces a valid YAML double-quoted scalar with escaped newlines.
    quoted = json.dumps(value)
    # Matches lines where the placeholder is the entire scalar value, e.g. `key: ${VAR}`, `- ${VAR}`,
    # or `- key: ${VAR}  # comment`:
    #   prefix: indentation, zero or more list markers (`- `), and an optional mapping key (`key: `).
    #   suffix: optional trailing whitespace and comment, then end of line.
    pattern = re.compile(
        rf"^(?P<prefix>[ \t]*(?:-[ \t]+)*(?:[^#\n]*?:[ \t]+)?){re.escape(placeholder)}(?P<suffix>[ \t]*(?:#.*)?)$",
        re.MULTILINE,
    )
    content = pattern.sub(lambda m: f"{m.group('prefix')}{quoted}{m.group('suffix')}", content)
    # Any remaining occurrences are embedded inside a larger string, fallback to plain replacement.
    return content.replace(placeholder, value)


@overload
def read_yaml_file(filepath: Path, expected_output: Literal["dict"] = "dict") -> dict[str, Any]: ...


@overload
def read_yaml_file(filepath: Path, expected_output: Literal["list"]) -> list[dict[str, Any]]: ...


def read_yaml_file(
    filepath: Path, expected_output: Literal["list", "dict"] = "dict"
) -> dict[str, Any] | list[dict[str, Any]]:
    """Read a YAML file and return a dictionary

    filepath: path to the YAML file
    """
    try:
        config_data = read_yaml_content(safe_read(filepath))
    except yaml.YAMLError as e:
        print(f"  [bold red]ERROR:[/] reading {filepath}: {e}")
        return {}

    if expected_output == "list" and isinstance(config_data, dict):
        ToolkitYAMLFormatError(f"{filepath} did not contain `list` as expected")
    elif expected_output == "dict" and isinstance(config_data, list):
        ToolkitYAMLFormatError(f"{filepath} did not contain `dict` as expected")
    return config_data


_TOTAL_ELAPSED_TIME = 0.0
_HAS_HINTED = False


def keyvault_constructor(loader: yaml.Loader, node: yaml.Node) -> Any:
    """Constructor to preserve the !keyvault tag along with the value."""
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
        return f"!keyvault {value}"
    elif isinstance(node, yaml.MappingNode):
        return loader.construct_mapping(node)
    elif isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    else:
        # This should never happen as YAML only has these three node types
        # But we need this for type checking completeness
        raise ValueError(f"Unexpected node type: {type(node)}")


yaml.SafeLoader.add_constructor("!keyvault", keyvault_constructor)

# Register for the fast CSafeLoader (used directly when libyaml is available)
if hasattr(yaml, "CSafeLoader"):
    yaml.CSafeLoader.add_constructor("!keyvault", keyvault_constructor)


def read_yaml_content(content: str) -> dict[str, Any] | list[dict[str, Any]]:
    """Read a YAML string and return a dictionary

    content: string containing the YAML content
    """
    global _TOTAL_ELAPSED_TIME, _HAS_HINTED
    if yaml.__with_libyaml__:
        # CSafeLoader is faster than yaml.safe_load
        return yaml.CSafeLoader(content).get_data()

    t0 = time.perf_counter()
    result = yaml.safe_load(content)
    _TOTAL_ELAPSED_TIME += time.perf_counter() - t0
    if _TOTAL_ELAPSED_TIME > 60.0 and not _HAS_HINTED:
        _HAS_HINTED = True
        MediumSeverityWarning(
            f"YAML parsing is taking a long time.\n{HINT_LEAD_TEXT}Consider installing the `libyaml` package for faster parsing."
            f" See [link={URL.libyaml}]{URL.libyaml}[/link] for more information."
        ).print_warning()

    return result


# The PyYAML error contexts for a bracket or quote that is never closed.
_UNCLOSED_CONSTRUCT_CONTEXTS = frozenset(
    {"while parsing a flow sequence", "while parsing a flow mapping", "while scanning a quoted scalar"}
)


class YamlPosition(typing.NamedTuple):
    """A 1-based line and column in a YAML file."""

    line: int
    column: int


def yaml_positions(content: str) -> dict[tuple[str | int, ...], YamlPosition]:
    """Maps each location in the YAML content to its position (1-based line and column).

    A location is the tuple of keys and list indices leading to a value, matching the locations in
    Pydantic validation errors, for example, (0, "properties", "name"). Mapping keys point to the position
    of the key, and list items point to the position where the item starts.

    This is slower than read_yaml_content, so it should only be used when positions are needed,
    for example, when reporting validation errors.

    Args:
        content: string containing the YAML content

    Returns:
        A dictionary from location to position. Empty if the content has no YAML document.
    """
    positions: dict[tuple[str | int, ...], YamlPosition] = {}
    root = yaml.compose(content, Loader=yaml.SafeLoader)
    if root is not None:
        _collect_positions(root, (), positions)
    return positions


def _collect_positions(
    node: yaml.Node, location: tuple[str | int, ...], positions: dict[tuple[str | int, ...], YamlPosition]
) -> None:
    if isinstance(node, yaml.MappingNode):
        for key_node, value_node in node.value:
            if not isinstance(key_node, yaml.ScalarNode):
                continue
            key_location = (*location, key_node.value)
            positions[key_location] = YamlPosition(key_node.start_mark.line + 1, key_node.start_mark.column + 1)
            _collect_positions(value_node, key_location, positions)
    elif isinstance(node, yaml.SequenceNode):
        for index, item_node in enumerate(node.value):
            item_location = (*location, index)
            positions[item_location] = YamlPosition(item_node.start_mark.line + 1, item_node.start_mark.column + 1)
            _collect_positions(item_node, item_location, positions)


def find_first_match_position(content: str, pattern: re.Pattern[str]) -> YamlPosition | None:
    """Finds the position (1-based line and column) of the first match of the pattern in the content."""
    match = pattern.search(content)
    if match is None:
        return None
    start = match.start()
    line_start = content.rfind("\n", 0, start) + 1
    return YamlPosition(content.count("\n", 0, start) + 1, start - line_start + 1)


def find_variable_position(path: Path, variable: str) -> YamlPosition | None:
    """Finds the position of the first `{{ variable }}` placeholder in the file."""
    try:
        content = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    return find_first_match_position(content, re.compile(rf"\{{\{{\s*{re.escape(variable)}\s*\}}\}}"))


def yaml_error_position(yaml_error: yaml.YAMLError) -> YamlPosition | None:
    """Where to point the user for a YAML syntax error.

    For an unclosed bracket or quote, the parser only notices the problem further down, so the construct's
    start is reported instead. For other errors, e.g. bad indentation, the start of the construct can be
    far from the mistake, so the position where the parser gave up is used.
    """
    if not isinstance(yaml_error, yaml.MarkedYAMLError):
        return None
    mark = yaml_error.problem_mark
    if yaml_error.context in _UNCLOSED_CONSTRUCT_CONTEXTS and yaml_error.context_mark is not None:
        mark = yaml_error.context_mark
    if mark is None:
        return None
    return YamlPosition(mark.line + 1, mark.column + 1)


def yaml_find_position(
    content: str, text: str, *, as_key: bool = False, occurrence: int | None = None
) -> YamlPosition | None:
    """Finds the position of the scalar (mapping value or list item, or mapping key if as_key) equal to text.

    Args:
        content: string containing the YAML content
        text: the text of the scalar to find
        as_key: whether to look for a mapping key instead of a mapping value or list item. A key that occurs
            at different depths, for example, 'properties' in both a container and its indexes, is
            found at its shallowest depth.
        occurrence: the 0-based index, in document order, of the match to return, for text that is expected to
            occur multiple times. The index is counted over the whole document, so it is ambiguous when the
            document is a list of more than one item, in which case None is returned. If None, the text
            must occur exactly once.

    Returns:
        The position if there is exactly one match (at the shallowest depth for keys), or the match at the
        occurrence if given, otherwise None. Also None if the content is not valid YAML.
    """
    try:
        root = yaml.compose(content, Loader=yaml.SafeLoader)
    except yaml.YAMLError:
        return None
    if occurrence is not None and isinstance(root, yaml.SequenceNode) and len(root.value) > 1:
        return None
    matches: list[tuple[int, YamlPosition]] = []
    if root is not None:
        _collect_scalar_matches(root, text, as_key, 0, matches)
    if as_key and matches:
        shallowest = min(depth for depth, _ in matches)
        matches = [match for match in matches if match[0] == shallowest]
    if occurrence is None:
        return matches[0][1] if len(matches) == 1 else None
    return matches[occurrence][1] if 0 <= occurrence < len(matches) else None


def _collect_scalar_matches(
    node: yaml.Node, text: str, as_key: bool, depth: int, matches: list[tuple[int, YamlPosition]]
) -> None:
    if isinstance(node, yaml.ScalarNode):
        if not as_key and node.value == text:
            matches.append((depth, YamlPosition(node.start_mark.line + 1, node.start_mark.column + 1)))
    elif isinstance(node, yaml.MappingNode):
        for key_node, value_node in node.value:
            if as_key and isinstance(key_node, yaml.ScalarNode) and key_node.value == text:
                matches.append((depth, YamlPosition(key_node.start_mark.line + 1, key_node.start_mark.column + 1)))
            _collect_scalar_matches(value_node, text, as_key, depth + 1, matches)
    elif isinstance(node, yaml.SequenceNode):
        for item_node in node.value:
            _collect_scalar_matches(item_node, text, as_key, depth + 1, matches)


# Spaces are allowed, but we replace them as well
_ILLEGAL_CHARACTERS = re.compile(r"[<>:\"/\\|?*\s]")


def create_logfile_stem(log_dir: Path, base_logstem: str) -> str:
    """Create a filestem for a log file that does not conflict with existing files in the directory.

    Returns base_logstem unchanged if no files with that prefix exist yet, otherwise appends a
    "run{n}-" suffix with the next unused run number.
    """
    if not base_logstem.endswith("-"):
        base_logstem += "-"

    existing_files = list(log_dir.glob(f"{base_logstem}*"))
    if not existing_files:
        return base_logstem

    run_pattern = re.compile(re.escape(base_logstem) + r"run(\d+)-")
    max_run = 0
    for f in existing_files:
        match = run_pattern.match(f.name)
        if match:
            max_run = max(max_run, int(match.group(1)))

    next_run = max(2, max_run + 1)
    return f"{base_logstem}run{next_run}-"


def sanitize_filename(text: str) -> str:
    """Convert a string to be a valid filename by replacing illegal characters with underscores."""
    cleaned = _ILLEGAL_CHARACTERS.sub("_", text)
    if cleaned in {".", ".."}:
        # These refer to the current and parent directory, which could be used to escape the target directory.
        return "_"
    # Replace multiple underscores with a single one
    return re.sub(r"_+", "_", cleaned)


def validate_safe_path(name: str) -> None:
    """Reject path traversal sequences in user-provided identifiers."""
    if ".." in name or "/" in name or "\\" in name:
        raise ValueError(f"Invalid identifier {name!r}: must not contain path separators or '..'")


@contextmanager
def tmp_build_directory() -> typing.Generator[Path, None, None]:
    build_dir = Path(tempfile.mkdtemp(prefix="build.", suffix=".tmp", dir=Path.cwd()))
    try:
        yield build_dir
    finally:
        safe_rmtree(build_dir)


def safe_read(file: Path | str, encoding: str | None = None) -> str:
    """Falls back on explicit using utf-8 if the default .read_text()"""
    encoding = encoding or CDFToml.load_module_context().cdf.file_encoding
    if isinstance(file, str):
        return file
    try:
        return file.read_text(encoding=encoding)
    except UnicodeDecodeError:
        # If we set the encoding, we try the system default. If we tried the system default, we try utf-8.
        backup_encoding: str | None = None
        if encoding is None:
            backup_encoding = "utf-8"
        # On Windows, we may have issues as the encoding is not always utf-8
        try:
            return file.read_text(encoding=backup_encoding)
        except UnicodeDecodeError:
            raise


def safe_write(file: Path, content: str, encoding: str | None = None) -> None:
    """Falls back on explicit using utf-8 if the default .write_text()"""
    try:
        file.write_text(content, encoding=encoding)
    except UnicodeEncodeError:
        # On Windows, we may have issues as the encoding is not always utf-8
        file.write_text(content, encoding="utf-8")


def yaml_safe_dump(data: Any, sort_keys: bool = False, indent: int | None = None) -> str:
    return yaml.safe_dump(data, sort_keys=sort_keys, allow_unicode=True, indent=indent)


def quote_int_value_by_key_in_yaml(content: str, key: str) -> str:
    """Quote a value in a yaml string"""
    # This pattern will match the key if it is not already quoted
    pattern = rf"^(\s*-?\s*)?{key}:\s*(?!.*['\":])([\d_]+)$"
    replacement = rf'\1{key}: "\2"'

    return re.sub(pattern, replacement, content, flags=re.MULTILINE)


def add_top_level_comment_in_yaml(content: str, key: str, comment: str) -> str:
    """Append an inline comment to a top-level (non-indented) key's line in a yaml string"""
    pattern = rf"^{key}:.*$"
    replacement = rf"\g<0>  # {comment}"

    return re.sub(pattern, replacement, content, count=1, flags=re.MULTILINE)


def stringify_value_by_key_in_yaml(content: str, key: str) -> str:
    """Quote a value in a yaml string"""
    pattern = rf"^{key}:\s*$"
    replacement = rf"{key}: |"
    return re.sub(pattern, replacement, content, flags=re.MULTILINE)


@dataclass(frozen=True)
class YAMLComment:
    """This represents a comment in a YAML file. It can be either above or after a variable."""

    above: list[str] = field(default_factory=list)
    after: list[str] = field(default_factory=list)

    @property
    def comment(self) -> str:
        return "\n".join(self.above) + "\n" + "\n".join(self.after)


T_Key = TypeVar("T_Key")
T_Value = TypeVar("T_Value")


class YAMLWithComments(UserDict[T_Key, T_Value]):
    @staticmethod
    def _extract_comments(raw_file: str, key_prefix: tuple[str, ...] = tuple()) -> dict[tuple[str, ...], YAMLComment]:
        """Extract comments from a raw file and return a dictionary with the comments."""
        comments: dict[tuple[str, ...], YAMLComment] = defaultdict(YAMLComment)
        position: Literal["above", "after"]
        init_value: object = object()
        variable: str | None | object = init_value
        last_comments: list[str] = []
        last_variable: str | None = None
        last_leading_spaces = 0
        parent_variables: list[str] = []
        indent: int | None = None
        for line in raw_file.splitlines():
            if ":" in line:
                # Is variable definition
                leading_spaces = len(line) - len(line.lstrip())
                variable = str(line.split(":", maxsplit=1)[0].strip())
                if leading_spaces > last_leading_spaces and last_variable:
                    parent_variables.append(last_variable)
                    if indent is None:
                        # Automatically indent based on the first variable
                        indent = leading_spaces
                elif leading_spaces < last_leading_spaces and parent_variables:
                    parent_variables = parent_variables[: -((last_leading_spaces - leading_spaces) // (indent or 2))]

                if last_comments:
                    comments[(*key_prefix, *parent_variables, variable)].above.extend(last_comments)
                    last_comments.clear()

                last_variable = variable
                last_leading_spaces = leading_spaces

            if "#" in line:
                # Potentially has comment.
                before, comment = str(line).rsplit("#", maxsplit=1)
                position = "after" if ":" in before else "above"
                if position == "after" and (before.count('"') % 2 == 1 or before.count("'") % 2 == 1):
                    # The comment is inside a string
                    continue
                # This is a new comment.
                if (position == "after" or variable is None) and variable is not init_value:
                    if isinstance(variable, str) and variable:
                        key = (*key_prefix, *parent_variables, variable)
                    else:
                        key = (*key_prefix, *parent_variables)
                    if position == "after":
                        comments[key].after.append(comment.strip())
                    else:
                        comments[key].above.append(comment.strip())
                else:
                    last_comments.append(comment.strip())

        return dict(comments)

    def _dump_yaml_with_comments(self, indent_size: int = 2, newline_after_indent_reduction: bool = False) -> str:
        """Dump a config dictionary to a yaml string"""
        config = self.dump()
        dumped = yaml.dump(config, sort_keys=False, indent=indent_size, width=float("inf"))
        out_lines = []
        if comments := self._get_comment(tuple()):
            for comment in comments.above:
                out_lines.append(f"# {comment}")
        last_indent = 0
        last_variable: str | None = None
        path: tuple[str, ...] = tuple()
        for line in dumped.splitlines():
            indent = len(line) - len(line.lstrip())
            if last_indent < indent:
                if last_variable is None:
                    raise ValueError("Unexpected state of last_variable being None")
                path = (*path, last_variable)
            elif last_indent > indent:
                if newline_after_indent_reduction:
                    # Adding some extra space between modules
                    out_lines.append("")
                indent_reduction_steps = (last_indent - indent) // indent_size
                path = path[:-indent_reduction_steps]

            variable = line.split(":", maxsplit=1)[0].strip()
            if comments := self._get_comment((*path, variable)):
                for line_comment in comments.above:
                    out_lines.append(f"{' ' * indent}# {line_comment}")
                if after := comments.after:
                    line = f"{line} # {after[0]}"

            out_lines.append(line)
            last_indent = indent
            last_variable = variable
        out_lines.append("")
        return "\n".join(out_lines)

    @abstractmethod
    def dump(self) -> dict[str, Any]: ...

    @abstractmethod
    def _get_comment(self, key: tuple[str, ...]) -> YAMLComment | None: ...

    # This is to get better type hints in the IDE
    def items(self) -> ItemsView[T_Key, T_Value]:
        return super().items()

    def keys(self) -> KeysView[T_Key]:
        return super().keys()

    def values(self) -> ValuesView[T_Value]:
        return super().values()


def remove_trailing_newline(content: str) -> str:
    """Remove the trailing newline character from a string"""
    while content.endswith("\n"):
        content = content[:-1]
    return content


def _clear_readonly_and_retry(func: Any, path: str, exc: BaseException) -> None:
    # Typically on Windows, if the file is read-only, first remove the read-only attribute
    # https://stackoverflow.com/questions/1213706/what-user-do-python-scripts-run-as-in-windows
    if func in (os.rmdir, os.remove) and isinstance(exc, OSError) and exc.errno == errno.EACCES:
        os.chmod(path, stat.S_IRWXU | stat.S_IRWXG | stat.S_IRWXO)  # 0777
        func(path)
        return
    raise exc


def _handle_remove_readonly(func: Any, path: Any, exc: Any) -> None:
    """Compatibility callback for shutil.rmtree(onerror=...) on Python < 3.12."""
    _exc_type, exc_value, _exc_tb = exc
    if not isinstance(exc_value, BaseException):
        raise exc_value
    _clear_readonly_and_retry(func, path, exc_value)


def safe_rmtree(path: Path) -> None:
    try:
        if sys.version_info >= (3, 12):
            shutil.rmtree(path, onexc=_clear_readonly_and_retry)
        else:
            shutil.rmtree(path, onerror=_handle_remove_readonly)
    except PermissionError:
        if path.is_dir():
            name = "directory"
        elif path.is_file():
            name = "file"
        else:
            name = "path"
        MediumSeverityWarning(
            f"Failed to remove {name} {path.as_posix()}. You may need to remove it manually."
        ).print_warning()


@contextmanager
def create_temporary_zip(directory: Path, zipname: str) -> typing.Generator[Path, None, None]:
    """
    Create a temporary zip file from a directory.

    Args:
        directory: The directory to zip.
        zipname: The name of the zip file.

    Returns:
        A context manager that yields the path to the zip file.

    """
    with tempfile.TemporaryDirectory() as tmpdir:
        zip_path = Path(tmpdir, zipname)
        with ZipFile(zip_path, "w", strict_timestamps=False) as zf:
            for root, _, files in os.walk(directory):
                root_path = Path(root)
                arc_root = root_path.relative_to(directory)

                # Add directory entry to preserve directory structure, including empty ones.
                zf.write(root_path, arcname=str(arc_root))

                for filename in files:
                    file_path = root_path / filename
                    arcname = file_path.relative_to(directory)
                    zf.write(file_path, arcname)
        yield zip_path


def create_zip_in_memory(
    directory: Path,
    additional_files: dict[str, Path] | None = None,
) -> bytes:
    """
    Create a zip file in memory from a directory.

    Args:
        directory: The directory to zip.
        additional_files: Extra files to add at specific archive paths, as ``{arcname: path}``.

    Returns:
        The bytes of the zip file.
    """
    buffer = BytesIO()
    with ZipFile(buffer, "w", strict_timestamps=False) as zf:
        for root, dirs, files in os.walk(directory):
            root_path = Path(root)
            arc_root = root_path.relative_to(directory)

            # Add directory entry to preserve directory structure, including empty ones.
            zf.write(root_path, arcname=str(arc_root))

            for filename in files:
                file_path = root_path / filename
                arcname = file_path.relative_to(directory)
                zf.write(file_path, arcname)
        for extra_arcname, extra_file_path in (additional_files or {}).items():
            zf.write(extra_file_path, arcname=extra_arcname)
    return buffer.getvalue()


def relative_to_if_possible(path: Path, base: Path = Path.cwd()) -> Path:
    """Return the relative path if possible, otherwise return the absolute path."""
    try:
        return path.relative_to(base)
    except ValueError:
        return path


def format_insight_source_file(path: Path) -> str:
    """Format a source path for insight output, preferring cwd-relative or modules/ paths."""
    relative = relative_to_if_possible(path)
    if not relative.is_absolute():
        return relative.as_posix()
    return relative_to_modules(path)


def relative_to_modules(path: Path) -> str:
    """Return the path relative to the modules/ directory if possible, otherwise return the absolute path."""
    if MODULES in path.parts:
        module_index = path.parts.index(MODULES)
        return "/".join(path.parts[module_index:])
    return path.as_posix()


def ensure_ignored(to_ignore: Path, ignore_files: Sequence[str] = (".gitignore", ".cursorignore")) -> None:
    """Ensure that the path is included in the ignore_files.

    This is used when dumping data or other sensitive information that should not be checked into a git
    history or be accessed by agents.

    Args:
        to_ignore: The path to ignore.
        ignore_files: The type of files to write to

    """
    root = Git.get_root()
    if not root:
        return
    root = root.resolve()
    to_ignore = to_ignore.resolve()
    cwd = Path.cwd().resolve()
    if to_ignore in (root, cwd):
        return
    for ignore_file in ignore_files:
        for candidate in (cwd / ignore_file, root / ignore_file):
            if candidate.is_file() and to_ignore.is_relative_to(candidate.parent):
                ignore_line = to_ignore.relative_to(candidate.parent).as_posix()
                content = safe_read(candidate)
                existing = {line.strip().strip("/") for line in content.splitlines()}
                if ignore_line not in existing:
                    prefix = "" if not content or content.endswith("\n") else "\n"
                    with candidate.open(mode="a", encoding="utf-8") as f:
                        f.write(f"{prefix}{ignore_line}\n")
                break
        else:
            if ignore_file == ".gitignore" and to_ignore.is_relative_to(root):
                (root / ignore_file).write_text(f"{to_ignore.relative_to(root).as_posix()}\n", encoding="utf-8")
