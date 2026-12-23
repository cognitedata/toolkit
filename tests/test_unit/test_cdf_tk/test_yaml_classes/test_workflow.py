from collections.abc import Iterable
from pathlib import Path

import pytest

from cognite_toolkit._cdf_tk.data_classes._insights import Recommendation
from cognite_toolkit._cdf_tk.feature_flags import FeatureFlag, Flags
from cognite_toolkit._cdf_tk.resource_ios import WorkflowIO
from cognite_toolkit._cdf_tk.tk_warnings.fileread import ResourceFormatWarning
from cognite_toolkit._cdf_tk.validation import validate_resource_yaml_pydantic
from cognite_toolkit._cdf_tk.yaml_classes.workflow import WorkflowYAML
from tests.test_unit.utils import find_resources


def invalid_workflow_test_cases() -> Iterable:
    yield pytest.param(
        {"name": "MyWorkflow"},
        {"Missing required field: 'externalId'", "Unrecognized field: 'name'"},
        id="Missing required field: externalId",
    )
    yield pytest.param(
        {"externalId": "MyWorkflow", "description": "way too long" * 500},
        {"Invalid value for description: String should have at most 500 characters"},
        id="Too long description",
    )


class TestWorkflowYAML:
    @pytest.mark.parametrize("data", list(find_resources("Workflow")))
    def test_load_valid_workflow_file(self, data: dict[str, object]) -> None:
        loaded = WorkflowYAML.model_validate(data)

        assert loaded.model_dump(exclude_unset=True, by_alias=True) == data

    @pytest.mark.parametrize("data, expected_errors", list(invalid_workflow_test_cases()))
    def test_invalid_asset_error_messages(self, data: dict | list, expected_errors: set[str]) -> None:
        warning_list = validate_resource_yaml_pydantic(data, WorkflowYAML, Path("some_file.yaml"))
        assert len(warning_list) == 1
        format_warning = warning_list[0]
        assert isinstance(format_warning, ResourceFormatWarning)

        assert set(format_warning.errors) == expected_errors

    def test_is_data_aware_requires_alpha_flag(self, monkeypatch: pytest.MonkeyPatch) -> None:
        data = {"externalId": "wf", "isDataAware": True}
        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda _flag: False)
        warning_list = validate_resource_yaml_pydantic(data, WorkflowYAML, Path("some_file.yaml"))
        assert len(warning_list) == 1
        assert set(warning_list[0].errors) == {
            "isDataAware requires the data_aware_workflows alpha flag to be enabled in cdf.toml [alpha_flags]."
        }

        data_false = {"externalId": "wf", "isDataAware": False}
        assert validate_resource_yaml_pydantic(data_false, WorkflowYAML, Path("some_file.yaml")) == []

        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda flag: flag is Flags.DATA_AWARE_WORKFLOWS)
        assert validate_resource_yaml_pydantic(data, WorkflowYAML, Path("some_file.yaml")) == []

    def test_missing_data_set_recommendation(self) -> None:
        source = Path("workflow.yaml")
        resource_type = WorkflowIO.as_resource_type()
        assert (
            WorkflowYAML.model_validate({"externalId": "wf", "dataSetExternalId": "ds"}).extra_insights(
                source, resource_type
            )
            == []
        )

        insights = WorkflowYAML.model_validate({"externalId": "wf"}).extra_insights(source, resource_type)

        assert [(type(i), i.code, i.message) for i in insights] == [
            (Recommendation, "UNGOVERNED-RESOURCE", "Workflow 'wf' is not assigned to a data set.")
        ]
