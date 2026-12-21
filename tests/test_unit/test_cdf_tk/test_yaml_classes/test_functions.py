from collections.abc import Iterable
from pathlib import Path

import pytest
from pydantic import TypeAdapter

from cognite_toolkit._cdf_tk.tk_warnings.fileread import ResourceFormatWarning
from cognite_toolkit._cdf_tk.validation import validate_resource_yaml_pydantic
from cognite_toolkit._cdf_tk.yaml_classes import FunctionsYAML
from cognite_toolkit._cdf_tk.yaml_classes.functions import ClassicFunctionsYAML, DMFunctionsYAML
from tests.test_unit.utils import find_resources


def invalid_function_test_cases() -> Iterable:
    yield pytest.param(
        {"name": "my_function", "space": "some_space"},
        {"Missing required field: 'externalId'"},
        id="Missing externalId",
    )
    yield pytest.param(
        {
            "externalId": "my_function",
            "name": "my_function",
            "space": "some_space",
            "secrets": {f"secret-name{i}": f"super_secret{i}" for i in range(31)},
        },
        {
            "Invalid value for secrets: Dictionary should have at most 30 items after validation, not 31",
        },
        id="Too many secrets",
    )
    yield pytest.param(
        {"externalId": "my_function", "name": "my_function", "dataSetExternalId": "ds", "space": "some_space"},
        {"Only one of dataSetExternalId or space can be set, to store the function code."},
        id="Both dataSetExternalId and space",
    )
    yield pytest.param(
        {"externalId": "my_function", "name": "my_function"},
        {"Either dataSetExternalId or space must be set, to store the function code."},
        id="Missing dataSetExternalId and space",
    )
    yield pytest.param(
        {
            "externalId": "my_function",
            "name": "my_function",
            "space": "some_space",
            "secrets": {"invalid secret name": "value", "ANOTHER-INVALID": "value", "token": "value"},
        },
        {
            "Invalid value at secrets.ANOTHER-INVALID[key]: String should match pattern '^[a-z0-9-]+$'",
            "Invalid value at secrets.invalid secret name[key]: String should have at most 15 characters",
            "Invalid value at secrets.token[key]: 'token' is a reserved secret name. "
            "Reserved names are: extraIndexUrls, indexUrl and token.",
        },
        id="Invalid secret name",
    )
    yield pytest.param(
        {
            "externalId": "my_function",
            "name": "my_function",
            "space": "some_space",
            "envVars": {"invalid env var name": "value", "ANOTHER-INVALID": "value"},
        },
        {
            "Invalid value at envVars.ANOTHER-INVALID[key]: String should match pattern '^[a-zA-Z0-9_]+$'",
            "Invalid value at envVars.invalid env var name[key]: String should match pattern '^[a-zA-Z0-9_]+$'",
        },
        id="Invalid env var name",
    )


class TestFunctionsYAML:
    @pytest.mark.parametrize("data", list(find_resources("function")))
    def test_load_valid_function(self, data: dict[str, object]) -> None:
        loaded = TypeAdapter(FunctionsYAML).validate_python(data)

        assert loaded.model_dump(exclude_unset=True, by_alias=True) == data

    @pytest.mark.parametrize(
        "extra, expected_cls",
        [
            pytest.param({"dataSetExternalId": "ds"}, ClassicFunctionsYAML, id="classic"),
            pytest.param({"space": "some_space"}, DMFunctionsYAML, id="dm"),
        ],
    )
    def test_function_type_discrimination(self, extra: dict[str, str], expected_cls: type) -> None:
        loaded = TypeAdapter(FunctionsYAML).validate_python({"externalId": "fn", "name": "fn", **extra})

        assert type(loaded) is expected_cls

    @pytest.mark.parametrize("data, expected_errors", list(invalid_function_test_cases()))
    def test_invalid_function_error_messages(self, data: dict | list, expected_errors: set[str]) -> None:
        """Test the validate_resource_yaml function for GroupYAML."""
        warning_list = validate_resource_yaml_pydantic(data, FunctionsYAML, Path("some_file.yaml"))
        assert len(warning_list) == 1
        format_warning = warning_list[0]
        assert isinstance(format_warning, ResourceFormatWarning)

        assert set(format_warning.errors) == expected_errors
