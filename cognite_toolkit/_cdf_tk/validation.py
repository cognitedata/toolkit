from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any, Final, Literal, NamedTuple, TypeAlias, TypeVar

from pydantic import BaseModel, TypeAdapter, ValidationError
from pydantic_core import ErrorDetails

from cognite_toolkit._cdf_tk.rule_registry import ErrorRule, WarningRule
from cognite_toolkit._cdf_tk.tk_warnings import (
    WarningList,
)
from cognite_toolkit._cdf_tk.tk_warnings.fileread import ResourceFormatWarning
from cognite_toolkit._cdf_tk.utils import humanize_collection
from cognite_toolkit._cdf_tk.yaml_classes import BaseModelResource

__all__ = [
    "ValidationCode",
    "ValidationMessage",
    "humanize_validation_error",
    "humanize_validation_error_categorized",
]


T_BaseModel = TypeVar("T_BaseModel", bound=BaseModel)

ValidationCode: TypeAlias = Literal["INVALID-FIELD", "UNRECOGNIZED-FIELD", "UNRECOGNIZED-VALUE"]

INVALID_FIELD_CODE: Final = "INVALID-FIELD"
UNRECOGNIZED_FIELD_CODE: Final = "UNRECOGNIZED-FIELD"
UNRECOGNIZED_VALUE_CODE: Final = "UNRECOGNIZED-VALUE"


INVALID_FIELD = ErrorRule(
    code="INVALID-FIELD",
    resource_types=("All",),
    context="Build",
    reported_when="The YAML doesn't match the resource schema. For example, a required field is missing, or a field has the wrong type.",
)
UNRECOGNIZED_FIELD = WarningRule(
    code="UNRECOGNIZED-FIELD",
    resource_types=("All",),
    context="Build",
    reported_when="A field isn't part of the resource schema. The Cognite Toolkit deploys the field unchanged.",
)
UNRECOGNIZED_VALUE = WarningRule(
    code="UNRECOGNIZED-VALUE",
    resource_types=("All", "Group"),
    context="Build",
    reported_when="A value isn't a known option, for example, an unknown capability name in a group. The Cognite Toolkit deploys the value unchanged.",
)


class ValidationMessage(NamedTuple):
    """A human-readable validation message.

    Args:
        message: The message.
        category: Either "error" or "warning".
        loc: The location in the user input the message refers to, or None if it does not refer to exactly one.
        code: The insight code for the message.
    """

    message: str
    category: Literal["error", "warning"]
    loc: tuple[str | int, ...] | None = None
    code: ValidationCode = INVALID_FIELD_CODE


class _GroupEntry(NamedTuple):
    loc: tuple[str | int, ...]


def validate_resource_yaml_pydantic(
    data: dict[str, Any] | list[dict[str, Any]], validation_cls: type[BaseModelResource] | Any, source_file: Path
) -> WarningList:
    """Validates the resource given as a dictionary or list of dictionaries with the given pydantic model.

    Args:
        data: The data to validate.
        validation_cls: The pydantic model to validate against.
        source_file: The source file of the resource.

    Returns:
        A list of warnings.

    """
    warning_list: WarningList = WarningList()
    validation_type: Any = validation_cls
    try:
        if isinstance(data, dict):
            if isinstance(validation_cls, type) and issubclass(validation_cls, BaseModel):
                validation_cls.model_validate(data, strict=True)
            else:
                TypeAdapter(validation_cls).validate_python(data, strict=True)
        elif isinstance(data, list):
            # Build `list[validation_cls]` as a value expression (via an ``Any``-typed alias of ``list``)
            # so type checkers don't try to interpret the subscript as a type expression.
            list_factory: Any = list
            validation_type = list_factory[validation_cls]
            TypeAdapter(validation_type).validate_python(data, strict=True)
        else:
            raise ValueError(f"Expected a dictionary or list of dictionaries, got {type(data)}.")
    except ValidationError as e:
        printable_errors = tuple(humanize_validation_error(e, validation_type))
        if printable_errors:
            warning_list.append(ResourceFormatWarning(source_file, printable_errors))
    return warning_list


def instantiate_class(
    data: dict[str, Any], validation_cls: type[T_BaseModel], source_file: Path, strict: bool = False
) -> T_BaseModel | ResourceFormatWarning:
    """Instantiates a class from a dictionary using the given pydantic model.

    Args:
        data: The data to instantiate the class from.
        validation_cls: The pydantic model to use for instantiation.
        source_file: The source file of the resource.
        strict: Whether to enforce types strictly.

    Returns:
        The instantiated class or a ResourceFormatWarning if validation failed.
    """
    try:
        return validation_cls.model_validate(data, strict=strict)
    except ValidationError as e:
        return ResourceFormatWarning(source_file, tuple(humanize_validation_error(e, validation_cls)))


def humanize_validation_error(error: ValidationError, validation_type: Any = None) -> list[str]:
    """Converts a ValidationError to a human-readable format.

    This overwrites the default error messages from Pydantic to be better suited for Toolkit users.

    Multiple missing fields at the same location are grouped into a single "missing required fields" message,
    and likewise for multiple unknown fields, instead of repeating the location for each individual field.

    Args:
        error: The ValidationError to convert.
        validation_type: The type (pydantic model, annotated union, TypeAdapter, ...) that was used for the
            validation that raised the error. If given, discriminated union tags are removed from the error
            locations, such that the locations match the paths in the user input.

    Returns:
        A list of human-readable error messages.
    """
    return [item.message for item in humanize_validation_error_categorized(error, validation_type)]


def humanize_validation_error_categorized(
    error: ValidationError, validation_type: Any = None, for_insights: bool = False
) -> list[ValidationMessage]:
    """Same as ``humanize_validation_error``, but also classifies each message as "error" or "warning".

    Unrecognized fields and invalid enum/literal values are classified as "warning" since they do not
    prevent the resource from being built or deployed. Everything else is classified as "error".

    Args:
        error: The ValidationError to convert.
        validation_type: The type (pydantic model, annotated union, TypeAdapter, ...) that was used for the
            validation that raised the error. If given, discriminated union tags are removed from the error
            locations, such that the locations match the paths in the user input.
        for_insights: Whether the messages are shown under a heading derived from the message's code, e.g. in the build
            insights. Each unrecognized field then gets its own message, and the messages for unrecognized fields and
            values do not repeat the title.

    Returns:
        A list of validation messages, where the category is either "error" or "warning".
    """

    # Ordered list of either a message entry, or a group entry referring into `field_groups_by_loc`.
    ordered_entries: list[ValidationMessage | _GroupEntry] = []
    field_groups_by_loc: dict[tuple[str | int, ...], dict[str, list[str | int]]] = {}
    item: ErrorDetails
    core_schema = _get_core_schema(validation_type) if validation_type is not None else None

    for item in error.errors(include_input=True, include_url=False):
        loc = item["loc"]
        if core_schema is not None:
            loc = _remove_discriminator_tags(loc, core_schema)
        error_type = item["type"]
        code: ValidationCode = INVALID_FIELD_CODE
        category: Literal["error", "warning"] = "error"
        is_metadata_string_value_error = error_type == "string_type" and len(loc) >= 2 and loc[-2] == "metadata"
        # A nested object field left empty in YAML (e.g. "view:" with nothing indented under it) is
        # reported by Pydantic as "model_type" with a None input. The field is present but empty, which
        # is often caused by its properties being under-indented so they end up as siblings instead.
        is_empty_nested_object = error_type == "model_type" and item["input"] is None
        if len(loc) > 1 and (error_type in {"missing", "extra_forbidden"} or is_empty_nested_object):
            group_loc = loc[:-1]
            group = field_groups_by_loc.setdefault(group_loc, {"missing": [], "unknown": [], "empty": []})
            if _GroupEntry(group_loc) not in ordered_entries:
                ordered_entries.append(_GroupEntry(group_loc))
            if error_type == "extra_forbidden":
                key = "unknown"
            elif is_empty_nested_object:
                key = "empty"
            else:
                key = "missing"
            group[key].append(loc[-1])
            continue
        if error_type == "missing":
            msg = f"Missing required field: {loc[-1]!r}"
        elif error_type == "extra_forbidden":
            if for_insights:
                msg = f"{loc[-1]!r} is not a known field for this resource"
            else:
                msg = f"Unrecognized field: {loc[-1]!r}"
            category = "warning"
            code = UNRECOGNIZED_FIELD_CODE
        elif error_type == "value_error":
            msg = str(item["ctx"]["error"])
        elif error_type == "literal_error":
            expected = item.get("ctx", {}).get("expected", item["msg"].removeprefix("Input should be "))
            prefix = "Expected one of" if " or " in expected else "Expected"
            if for_insights:
                where = f" for {as_json_path(loc)}" if loc else ""
                msg = f"{item['input']!r} is not a known value{where}. {prefix} {expected}."
            else:
                msg = f"{prefix} {expected}. Got {item['input']!r}."
            category = "warning"
            code = UNRECOGNIZED_VALUE_CODE
        elif error_type == "list_type":
            msg = f"{item['msg']}. Got {item['input']!r}."
        elif is_metadata_string_value_error:
            # We skip metadata string errors. There are multiple reasons for this
            # 1. We often allow non-string metadata values, and parse them to string later. For example, in
            #     ExtractionPipelines.
            # 2. The user often set metadata values to int/bool/float by mistake, but the server accepts these values and
            #     converts them to string. Thus, these are not really errors.
            # 3. The metadata errors flood the output and obscure more important errors, and we see example of
            #     users ignoring all errors because of this (error fatigue).
            continue
        elif error_type == "string_type":
            msg = f"{item['msg']}. Got {item['input']!r} of type {type(item['input']).__name__}. Hint: Use double quotes to force string."
        elif error_type == "model_type":
            model_name = item["ctx"].get("class_name", "unknown")
            msg = f"Input should be a valid {model_name} object. Got {item['input']!r} of type {type(item['input']).__name__}."
        elif error_type in {
            "int_type",
            "bool_type",
            "datetime_type",
            "decimal_type",
            "float_type",
            "time_type",
            "timedelta_type",
            "dict_type",
        }:
            msg = f"{item['msg']}. Got {item['input']!r} of type {type(item['input']).__name__}."
        elif error_type == "union_tag_not_found" and "ctx" in item and "discriminator" in item["ctx"]:
            # This is when we use a discriminator field to determine the type in a union. For the user, this means they
            # are missing a required field.
            msg = f"Missing required field: {item['ctx']['discriminator']}"
        else:
            # Default to the Pydantic error message
            msg = item["msg"]

        message_loc = loc
        if error_type.endswith("dict_type") and len(loc) > 1:
            # If this is a dict_type error for a JSON field, the location will be:
            #  dict[str,json-or-python[json=any,python=tagged-union[list[...],dict[str,...],str,bool,int,float,none]]]
            #  This is hard to read, so we simplify it to just the field name.
            loc = tuple(["dict" if isinstance(x, str) and "json-or-python" in x else x for x in loc])

        if (
            len(loc) >= 1
            and error_type not in {"extra_forbidden", "missing"}
            and not (for_insights and error_type == "literal_error")
        ):
            # Note: "missing"/"extra_forbidden" errors are handled above and never reach here.
            if error_type == "literal_error":
                # "Unrecognized value" always reads as "for a field", regardless of path depth.
                prefix, connector = "Unrecognized value", "for"
            else:
                prefix = "Invalid value"
                # A single top-level field name (e.g. "name") reads awkwardly with "at"; use "for" instead.
                # Nested or indexed paths (e.g. "settings.template.name", "actions[1]") still read fine with "at".
                connector = "for" if len(loc) == 1 and isinstance(loc[0], str) else "at"
            msg = f"{prefix} {connector} {as_json_path(loc)}: {msg}"
        ordered_entries.append(ValidationMessage(msg, category, message_loc, code))

    errors: list[ValidationMessage] = []
    for entry in ordered_entries:
        if isinstance(entry, ValidationMessage):
            errors.append(entry)
            continue
        group = field_groups_by_loc[entry.loc]
        path = as_json_path(entry.loc)
        if missing := group["missing"]:
            field_word = "field" if len(missing) == 1 else "fields"
            message = f"Missing required {field_word} in {path}: {_quote_names(missing)}"
            # The missing field is not in the user input, so a single one is located at the object missing it.
            errors.append(ValidationMessage(message, "error", entry.loc if len(missing) == 1 else None))
        if empty := group["empty"]:
            field_word = "field" if len(empty) == 1 else "fields"
            message = (
                f"Empty {field_word} in {path}: {_quote_names(empty)}. "
                "Hint: Check that its properties are properly indented underneath it."
            )
            errors.append(ValidationMessage(message, "error", (*entry.loc, empty[0]) if len(empty) == 1 else None))
        if (unknown := group["unknown"]) and for_insights:
            for name in unknown:
                message = f"{name!r} in '{path}' is not a known field for this resource"
                errors.append(ValidationMessage(message, "warning", (*entry.loc, name), UNRECOGNIZED_FIELD_CODE))
        elif unknown:
            field_word = "field" if len(unknown) == 1 else "fields"
            message = f"Unrecognized {field_word} in {path}: {_quote_names(unknown)}. "
            errors.append(
                ValidationMessage(
                    message,
                    "warning",
                    (*entry.loc, unknown[0]) if len(unknown) == 1 else None,
                    UNRECOGNIZED_FIELD_CODE,
                )
            )
    return errors


def _quote_names(names: list[str | int]) -> str:
    return humanize_collection([f"{name!r}" for name in names])


def _get_core_schema(validation_type: Any) -> Mapping[str, Any] | None:
    """Returns the pydantic core schema of the given type, or None if it cannot be determined."""
    if isinstance(validation_type, TypeAdapter):
        return validation_type.core_schema
    try:
        return _get_core_schema_cached(validation_type)
    except TypeError:
        # Unhashable type, cannot be cached.
        return _create_core_schema(validation_type)


@lru_cache(maxsize=256)
def _get_core_schema_cached(validation_type: Any) -> Mapping[str, Any] | None:
    return _create_core_schema(validation_type)


def _create_core_schema(validation_type: Any) -> Mapping[str, Any] | None:
    try:
        return TypeAdapter(validation_type).core_schema
    except Exception:
        return None


def _find_field(fields: Mapping[str, Any], key: str | int) -> Mapping[str, Any] | None:
    """Finds the field in a (model/typed-dict) fields schema matching the location key (alias or name)."""
    if not isinstance(key, str):
        return None
    for name, field in fields.items():
        alias = field.get("validation_alias")
        if key == alias or key == name:
            return field
        if isinstance(alias, list) and any(isinstance(path, list) and key in path for path in alias):
            return field
    return None


def _remove_discriminator_tags(loc: tuple[str | int, ...], schema: Mapping[str, Any]) -> tuple[str | int, ...]:
    """Removes the tags of discriminated (tagged) unions from an error location.

    Pydantic includes the tag of the selected union member in the error location, for example,
    ('external', 'capabilities', 0, 'scope'). The tag is not part of the user input, so we walk the
    core schema alongside the location and drop the location elements that correspond to union tags.

    If the schema cannot be followed (e.g., plain validators, non-discriminated unions, unknown fields),
    the remaining location is kept as is.
    """
    definitions: dict[str, Mapping[str, Any]] = {}
    output: list[str | int] = []
    current: Mapping[str, Any] = schema
    index = 0
    # Guard against infinite loops, e.g., self-referencing definitions that do not consume the location.
    for _ in range(1000):
        if index >= len(loc):
            break
        key = loc[index]
        schema_type = current.get("type")
        if schema_type == "definitions":
            for definition in current.get("definitions", []):
                if ref := definition.get("ref"):
                    definitions[ref] = definition
            current = current["schema"]
        elif schema_type == "definition-ref":
            if (definition := definitions.get(current.get("schema_ref", ""))) is None:
                break
            current = definition
        elif schema_type == "tagged-union":
            choice = current.get("choices", {}).get(key)
            if not isinstance(choice, Mapping):
                break
            # The tag is not part of the user input, so we skip it.
            index += 1
            current = choice
        elif schema_type in {"model-fields", "typed-dict-fields"}:
            if (field := _find_field(current.get("fields", {}), key)) is None:
                break
            output.append(key)
            index += 1
            current = field["schema"]
        elif schema_type in {"list", "set", "frozenset", "generator"}:
            if not isinstance(key, int) or "items_schema" not in current:
                break
            output.append(key)
            index += 1
            current = current["items_schema"]
        elif schema_type == "dict":
            if "values_schema" not in current:
                break
            output.append(key)
            index += 1
            current = current["values_schema"]
        elif schema_type == "json-or-python":
            current = current["python_schema"]
        elif schema_type == "lax-or-strict":
            current = current["lax_schema"]
        elif schema_type != "function-plain" and isinstance(current.get("schema"), Mapping):
            # For example, model, nullable, default, function-before/after/wrap
            current = current["schema"]
        else:
            break
    output.extend(loc[index:])
    return tuple(output)


def as_json_path(loc: tuple[str | int, ...]) -> str:
    """Converts a location tuple to a JSON path.

    Args:
        loc: The location tuple to convert.

    Returns:
        A JSON path string.
    """
    if not loc:
        return ""
    # +1 to convert from 0-based to 1-based indexing
    prefix = ""
    if isinstance(loc[0], int):
        prefix = "item "

    suffix = ".".join([str(x) if isinstance(x, str) else f"[{x + 1}]" for x in loc]).replace(".[", "[")
    return f"{prefix}{suffix}"
