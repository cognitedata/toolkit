import json
import shutil
from io import StringIO
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import respx
from rich.console import Console

from cognite_toolkit._cdf_tk.client._toolkit_client import ToolkitClient
from cognite_toolkit._cdf_tk.client.config import ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.identifiers import ViewId, ViewNoVersionId
from cognite_toolkit._cdf_tk.commands import BuildV2Command
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildLineage, BuildParameters
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._build import BuiltModule, BuiltResource
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._module import (
    AmbiguousSelection,
    FailedReadYAMLFile,
    MisplacedModule,
    ModuleDirectory,
    ModuleId,
    ModuleScanResult,
    NonExistingModuleName,
    SuccessfulReadYAMLFile,
)
from cognite_toolkit._cdf_tk.constants import MODULES
from cognite_toolkit._cdf_tk.data_classes import CommandDisplay, OutputFormat
from cognite_toolkit._cdf_tk.data_classes._insights import BuildWarning, InsightList
from cognite_toolkit._cdf_tk.data_classes._types import RelativeDirPath
from cognite_toolkit._cdf_tk.exceptions import ToolkitError, ToolkitValueError
from cognite_toolkit._cdf_tk.feature_flags import FeatureFlag, Flags
from cognite_toolkit._cdf_tk.resource_ios import AgentIO, FileMetadataIO, SearchConfigIO, SpaceIO
from cognite_toolkit._cdf_tk.resource_ios._base_ios import ResourceIO, ResourceType
from cognite_toolkit._cdf_tk.resource_ios._datamodel import DataModelIO, ViewIO
from cognite_toolkit._cdf_tk.resource_ios._workflow import WorkflowIO
from cognite_toolkit._cdf_tk.rules._base import ValidationInput
from cognite_toolkit._cdf_tk.rules._dependencies import DependencyRuleSet
from cognite_toolkit._cdf_tk.utils.file import format_insight_source_file
from cognite_toolkit._cdf_tk.utils.git_helpers import Git
from tests.test_unit.utils import MockQuestionary

BASE_URL = "http://neat.cognitedata.com"


@pytest.fixture()
def tlk_client(toolkit_config: ToolkitClientConfig) -> ToolkitClient:
    return ToolkitClient(config=toolkit_config)


@pytest.fixture()
def empty_cdf(
    toolkit_config: ToolkitClientConfig, project_statistics_response: dict, respx_mock: respx.MockRouter
) -> respx.MockRouter:
    config = toolkit_config
    empty_response: dict[str, Any] = {
        "items": [],
        "nextCursor": None,
    }
    for endpoint in [
        "/models/spaces/byids",
        "/models/containers/byids",
        "/models/views/byids",
        "/models/datamodels/byids",
    ]:
        respx_mock.post(
            config.create_api_url(endpoint),
        ).respond(
            status_code=200,
            json=empty_response,
        )

    for endpoint, response in [
        ("/models/containers", empty_response),
        ("/models/views", empty_response),
        ("/models/datamodels", empty_response),
        ("/models/spaces", empty_response),
        ("/models/statistics", project_statistics_response),
    ]:
        respx_mock.get(
            config.create_api_url(endpoint),
        ).respond(
            status_code=200,
            json=response,
        )
    return respx_mock


WORKFLOW_YAML = """externalId: my_workflow"""

SPACE_YAML = """space: my_space
name: My Space
"""

DM_YAML = """space: my_space
externalId: MyModel
version: v1
views:
- type: view
  space: my_space
  externalId: View1
  version: v1
"""

VIEW_YAML = """space: my_space
externalId: View1
version: v1
properties:
  name:
    container:
      type: container
      space: cdm
      externalId: CogniteDescribable
    containerPropertyIdentifier: name
"""

FILEMETADATA_YAML = """externalId: my_file
name: the_filename
$FILEPATH: text_file.txt
mimeType: text/plain
"""


def create_resource_file(organization_dir: Path, crud: type[ResourceIO], resource_yaml: str) -> Path:
    resource_file = organization_dir / MODULES / "my_module" / crud.folder_name / f"my_space.{crud.kind}.yaml"
    resource_file.parent.mkdir(parents=True, exist_ok=True)
    resource_file.write_text(resource_yaml)
    return resource_file


@pytest.mark.usefixtures("empty_cdf")
class TestBuildCommand:
    def test_end_to_end(self, tmp_path: Path, tlk_client: ToolkitClient) -> None:
        cmd = BuildV2Command()

        # Set up a simple organization with modules folder.
        org = tmp_path / "org"

        space_file = create_resource_file(org, SpaceIO, SPACE_YAML)
        dm_file = create_resource_file(org, DataModelIO, DM_YAML)
        view_file = create_resource_file(org, ViewIO, VIEW_YAML)
        _ = create_resource_file(org, WorkflowIO, WORKFLOW_YAML)

        build_dir = tmp_path / "build"
        parameters = BuildParameters(organization_dir=org, build_dir=build_dir, user_selected_modules=[f"{MODULES}/"])

        _ = cmd.build(parameters, client=tlk_client)

        built_space = list(build_dir.rglob(f"*.{SpaceIO.kind}.yaml"))
        assert len(built_space) == 1
        assert built_space[0].read_text() == space_file.read_text()

        built_dm = list(build_dir.rglob(f"*.{DataModelIO.kind}.yaml"))
        assert len(built_dm) == 1
        assert built_dm[0].read_text() == dm_file.read_text()

        built_view = list(build_dir.rglob(f"*.{ViewIO.kind}.yaml"))
        assert len(built_view) == 1
        assert built_view[0].read_text() == view_file.read_text()

        lineage_file = list(build_dir.rglob("lineage.yaml"))
        insights_file = list(build_dir.rglob("insights.csv"))

        assert len(lineage_file) == 1
        assert len(insights_file) == 1

    def test_end_to_end_invalid_space_emits_syntax_error(self, tmp_path: Path, tlk_client: ToolkitClient) -> None:
        cmd = BuildV2Command()

        # Set up a simple organization with modules folder.
        org = tmp_path / "org"
        resource_file = org / "modules" / "my_module" / SpaceIO.folder_name / f"my_space.{SpaceIO.kind}.yaml"
        resource_file.parent.mkdir(parents=True)
        space_yaml = """space: my#space
name: My Space
"""
        resource_file.write_text(space_yaml)
        build_dir = tmp_path / "build"
        parameters = BuildParameters(organization_dir=org, build_dir=build_dir, user_selected_modules=[f"{MODULES}/"])

        folder = cmd.build(parameters, client=tlk_client)

        my_module = next(m for m in folder.built_modules if m.module_id.name == "my_module")
        assert {
            "resource_count": len(my_module.resources),
            "syntax_errors": len(my_module.syntax_errors_by_source),
            "insight_codes": {i.code for i in folder.module_insights},
        } == {
            "resource_count": 1,
            "syntax_errors": 1,
            "insight_codes": {"INVALID-FIELD"},
        }

        syntax_insight = next(i for i in folder.module_insights if i.code == "INVALID-FIELD")
        assert syntax_insight.source_file == resource_file

        insights_csv = (build_dir / "insights.csv").read_text()
        assert format_insight_source_file(resource_file) in insights_csv

    def test_build_filemetadata_with_content(self, tmp_path: Path) -> None:
        cmd = BuildV2Command()

        # Set up a simple organization with modules folder.
        org = tmp_path / "org"

        file_metadata = create_resource_file(org, FileMetadataIO, FILEMETADATA_YAML)
        source_txt = file_metadata.parent / "text_file.txt"
        expected_content = "this is a text file"
        source_txt.write_text(expected_content)
        build_dir = tmp_path / "build"
        parameters = BuildParameters(organization_dir=org, build_dir=build_dir, user_selected_modules=[f"{MODULES}/"])
        _ = cmd.build(parameters, client=None)

        files = list((build_dir / FileMetadataIO.folder_name).iterdir())
        assert len(files) == 2
        file_by_suffix = dict((file.suffix, file) for file in files)
        assert set(file_by_suffix.keys()) == {".txt", ".yaml"}
        assert file_by_suffix[".txt"].read_text() == expected_content

    def test_sidecar_yaml_file_is_not_reported_as_ignored(self, tmp_path: Path) -> None:
        cmd = BuildV2Command()
        org = tmp_path / "org"
        agent_file = create_resource_file(
            org,
            AgentIO,
            "externalId: my_agent\nname: My Agent\ntoolFiles:\n  - tools.yaml\n",
        )
        (agent_file.parent / "tools.yaml").write_text(
            "type: askDocument\nname: Ask Document\ndescription: Ask questions about documents in CDF.\n"
        )
        unrelated_file = agent_file.parent / "unrelated.yaml"
        unrelated_file.write_text("externalId: other_agent\nname: Other Agent\n")
        parameters = BuildParameters(
            organization_dir=org, build_dir=tmp_path / "build", user_selected_modules=[f"{MODULES}/"]
        )

        folder = cmd.build(parameters, client=None)

        my_module = next(m for m in folder.built_modules if m.module_id.name == "my_module")
        assert [ignored.filepath for ignored in my_module.ignored_files] == [unrelated_file]
        missing_suffix = [i.source_file for i in folder.module_insights if i.code == "MISSING-FILE-SUFFIX"]
        assert missing_suffix == [unrelated_file]

    @pytest.mark.parametrize("output_format", [OutputFormat.json, OutputFormat.json_compact, OutputFormat.json_pretty])
    def test_build_json_output(
        self, tmp_path: Path, output_format: OutputFormat, capsys: pytest.CaptureFixture[str]
    ) -> None:
        org = tmp_path / "org"
        create_resource_file(org, SpaceIO, "space: my#space\nname: My Space\n")
        parameters = BuildParameters(
            organization_dir=org, build_dir=tmp_path / "build", user_selected_modules=[f"{MODULES}/"]
        )

        BuildV2Command().build(parameters, client=None, display=CommandDisplay(output_format=output_format))

        stdout = capsys.readouterr().out
        summary = json.loads(stdout)
        assert {
            "recommendation": summary["recommendation"],
            "module_count": summary["moduleCount"],
            "resource_count": summary["resourceCount"],
            "insight_codes": {insight["code"] for insight in summary["insights"]},
            "has_camel_case_insight_keys": all("insightType" in insight for insight in summary["insights"]),
            "is_single_line": stdout.count("\n") == 1,
        } == {
            "recommendation": "do-not-deploy",
            "module_count": 1,
            "resource_count": 1,
            "insight_codes": {"INVALID-FIELD"},
            "has_camel_case_insight_keys": True,
            "is_single_line": output_format is OutputFormat.json_compact,
        }


class TestMultiConfigBuild:
    @pytest.mark.parametrize(
        "config_a, config_b, expected_error_fragment",
        [
            pytest.param(
                """environment:
  project: dev-project
  validation-type: dev
  selected:
  - modules/
""",
                """environment:
  name: dev
  project: prod-project
  validation-type: dev
  selected:
  - modules/
""",
                "different CDF projects",
                id="Different CDF Projects",
            ),
            pytest.param(
                """environment:
  project: dev-project
  validation-type: prod
  selected:
  - modules/
""",
                """environment:
  name: dev
  project: dev-project
  validation-type: dev
  selected:
  - modules/
""",
                "different validation types",
                id="Different Validation Types",
            ),
        ],
    )
    def test_invalid_config_yaml_raises(
        self, config_a: str, config_b: str, expected_error_fragment, tmp_path: Path
    ) -> None:
        config_a_path = tmp_path / "config_a.yaml"
        config_b_path = tmp_path / "config_b.yaml"
        config_a_path.write_text(config_a)
        config_b_path.write_text(config_b)

        _ = create_resource_file(tmp_path, SpaceIO, SPACE_YAML)

        parameters = BuildParameters(
            organization_dir=tmp_path,
            build_dir=Path("build"),
            config_yamls=[config_a_path, config_b_path],
        )

        with pytest.raises(ToolkitValueError) as exc_info:
            BuildV2Command._read_file_system(
                parameters.organization_dir, parameters.config_yamls, parameters.user_selected_modules
            )

        assert expected_error_fragment in str(exc_info.value)

    @staticmethod
    def _create_config(variables: str) -> str:
        return f"""environment:
  name: dev
  project: dev-project
  validation-type: dev
  selected:
  - modules/
variables:
{variables}
"""

    def test_build_multiple_configs(self, tmp_path: Path, toolkit_client_cheap: ToolkitClient) -> None:
        config_a_path = tmp_path / "config.siteA.yaml"
        config_b_path = tmp_path / "config.siteB.yaml"

        config_a_path.write_text(self._create_config("  site: siteA"))
        config_b_path.write_text(self._create_config("  site: siteB"))

        _ = create_resource_file(
            tmp_path,
            SpaceIO,
            """space: {{ site }}
name: {{ site }} Space
""",
        )
        build_dir = tmp_path / "build"

        parameters = BuildParameters(
            organization_dir=tmp_path,
            build_dir=build_dir,
            config_yamls=[config_a_path, config_b_path],
        )

        _ = BuildV2Command().build(parameters, client=None)

        built_spaces = list(build_dir.rglob(f"*.{SpaceIO.kind}.yaml"))
        assert len(built_spaces) == 2
        spaces = SpaceIO(toolkit_client_cheap).load_resource_files(built_spaces)
        assert sorted(s.space for s in spaces) == ["siteA", "siteB"]


class TestDependencyValidationSearchConfig:
    @staticmethod
    def _minimal_module(tmp_path: Path) -> tuple[BuiltModule, Path, Path]:
        mod_path = tmp_path / "modules" / "my"
        mod_path.mkdir(parents=True)
        source_file = mod_path / "1-x.SearchConfig.yaml"
        source_file.touch()
        build_file = mod_path / "1-x-out.SearchConfig.yaml"
        build_file.touch()
        module = BuiltModule(
            module_id=ModuleId(id=Path("modules/my"), path=mod_path.resolve()),
            resources=[],
            yaml_line_count=2,
        )
        return module, source_file, build_file

    def test_search_config_dependency_satisfied_by_local_view(self, tmp_path: Path) -> None:
        module, source_file, build_file = self._minimal_module(tmp_path)
        view_ref = ViewNoVersionId(space="my_space", external_id="View1")
        module.resources.append(
            BuiltResource(
                identifier=ViewId(space="my_space", external_id="View1", version="v1"),
                source_hash="h-view",
                type=ResourceType(resource_folder=ViewIO.folder_name, kind=ViewIO.kind),
                source_path=source_file.resolve(),
                build_path=build_file.resolve(),
                crud_cls=ViewIO,
                dependencies=set(),
                has_syntax_error=False,
                module_id=module.module_id,
            )
        )
        module.resources.append(
            BuiltResource(
                identifier=view_ref,
                source_hash="h",
                type=ResourceType(
                    resource_folder=SearchConfigIO.folder_name,
                    kind=SearchConfigIO.kind,
                ),
                source_path=source_file.resolve(),
                build_path=build_file.resolve(),
                crud_cls=SearchConfigIO,
                dependencies={(ViewIO, view_ref)},
                has_syntax_error=False,
                module_id=module.module_id,
            )
        )
        result = list(DependencyRuleSet().validate(ValidationInput(resources=module.resources)))
        assert len(result) == 0


class TestValidateBuildParameters:
    @pytest.mark.parametrize(
        "paths, parameters, user_args, expected_error",
        [
            pytest.param(
                [],
                BuildParameters(organization_dir=Path("non_existent_org")),
                ["cdf", "build", "-o", "non_existent_org"],
                "Organization directory 'non_existent_org' not found",
                id="Organization directory does not exist",
            ),
            pytest.param(
                [f"org/{MODULES}/config.dev.yaml"],  # Note: logic below handles suffix -> file, else dir.
                # This path looks like file. But expected struct is org/modules/ AND org/config.yaml.
                # Actually Config file is at org/config.name.yaml.
                # I should just specify list of paths to create.
                # If I put "org/modules/" it has no suffix so created as dir.
                BuildParameters(organization_dir=Path("org"), config_yamls=[Path("org/config.dev.yaml")]),
                ["cdf", "build", "-o", "org"],
                "org/config.dev.yaml' not found",
                id="Config YAML file not found",
            ),
            pytest.param(
                ["org/"],
                BuildParameters(organization_dir=Path("org")),
                ["cdf", "build", "-o", "org"],
                "Could not find the modules directory",
                id="Modules directory not found",
            ),
            # Suggestion case
            pytest.param(
                ["org/", f"actual_org/{MODULES}/"],
                BuildParameters(organization_dir=Path("org")),
                ["cdf", "build", "-o", "org"],
                "Could not find the modules directory",
                id="Modules directory not found with suggestion",
            ),
            pytest.param(
                [f"org/{MODULES}/"],
                BuildParameters(organization_dir=Path("org")),
                ["cdf", "build", "-o", "org"],
                None,
                id="Success with no config",
            ),
            pytest.param(
                [f"org/{MODULES}/", "org/config.dev.yaml"],
                BuildParameters(organization_dir=Path("org"), config_yamls=[Path("org/config.dev.yaml")]),
                ["cdf", "build", "-o", "org"],
                None,
                id="Success with config",
            ),
        ],
    )
    def test_validate_build_parameters(
        self,
        paths: list[str],
        parameters: BuildParameters,
        user_args: list[str],
        expected_error: str | None,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.chdir(tmp_path)
        # Set up the organization directory and config file if needed
        for path_str in paths:
            path = Path(path_str)
            if path.suffix:  # If the path has a suffix, it's a file
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
            else:
                path.mkdir(parents=True, exist_ok=True)

        console = MagicMock(spec=Console)
        if expected_error:
            with pytest.raises(ToolkitError) as exc_info:
                BuildV2Command.validate_build_parameters(parameters, console, user_args)

            assert expected_error in str(exc_info.value).replace("\\", "/")  # Normalize paths for windows
        else:
            BuildV2Command.validate_build_parameters(parameters, console, user_args)


class TestReadFileSystem:
    def test_happy_path(self, tmp_path: Path) -> None:
        config_yaml = tmp_path / "config.dev.yaml"
        config_yaml.write_text("""environment:
  name: dev
  project: my-project
  validation-type: dev
  selected:
  - modules/ignore_selection
""")
        resource_file = create_resource_file(tmp_path, SpaceIO, SPACE_YAML)

        parameters = BuildParameters(
            organization_dir=tmp_path,
            build_dir=Path("build"),
            config_yamls=[config_yaml],
            user_selected_modules=["module1", "module2"],
        )
        build_files = BuildV2Command._read_file_system(
            parameters.organization_dir, parameters.config_yamls, parameters.user_selected_modules
        )
        assert build_files.model_dump() == {
            "yaml_files": [resource_file.relative_to(tmp_path)],
            # Since user_selected_modules are provided, they should be used instead of config selected modules.
            "user_selected_modules": {"module1", "module2"},
            "validation_type": "dev",
            "cdf_project": "my-project",
            "deploy_branch": None,
            "deploy_protection": None,
            "organization_dir": tmp_path.resolve(),
            "config_files": [
                {
                    "selected_modules": {"module1", "module2"},
                    "variables": {},
                    "path": config_yaml.resolve(),
                    "variable_sources": {},
                }
            ],
        }

    def test_invalid_config_yaml(self, tmp_path: Path) -> None:
        config_yaml = tmp_path / "config.dev.yaml"
        config_yaml.write_text("""environment:
    name: dev
    project: my-project
    validation-type: invalid_type
    selected:
    - modules/
""")
        _ = create_resource_file(tmp_path, SpaceIO, SPACE_YAML)
        parameters = BuildParameters(organization_dir=tmp_path, build_dir=Path("build"), config_yamls=[config_yaml])
        with pytest.raises(ToolkitValueError) as exc_info:
            BuildV2Command._read_file_system(
                parameters.organization_dir, parameters.config_yamls, parameters.user_selected_modules
            )

        assert (
            "Unrecognized value for environment.validation-type: Expected one of 'dev' or 'prod'. Got 'invalid_type'."
            in str(exc_info.value)
        )

    @pytest.mark.parametrize(
        "paths, user_selection, organization_dir, selection, errors",
        [
            pytest.param(
                ["modules/module1"],
                ["modules/"],
                Path("tests/data/complete_org"),
                {Path("modules")},
                [],
                id="Current working directory parent of organization_dir",
            ),
            pytest.param(
                ["modules/module1", "modules/module2"],
                ["modules/"],
                Path("."),
                {Path("modules")},
                [],
                id="User selects module paths",
            ),
            pytest.param(
                ["modules/module1"],
                ["non_existent/module"],
                Path("."),
                set(),
                ["Selected module path 'non_existent/module' does not exist under the organization directory"],
                id="Path does not exist",
            ),
            pytest.param(
                ["modules/module1"],
                ["modules/module1", "non_existent/path"],
                Path("."),
                {Path("modules/module1")},
                ["Selected module path 'non_existent/path' does not exist under the organization directory"],
                id="Mix of valid and non-existent paths",
            ),
            pytest.param(
                ["modules/module1", "modules/module2"],
                ["../../other_org/modules/module3"],
                Path("."),
                set(),
                [
                    "Selected module path '../../other_org/modules/module3' does not exist under the organization directory"
                ],
                id="Attack path outside of organization directory",
            ),
        ],
    )
    def test_parsing_user_selected_modules(
        self,
        paths: list[str],
        user_selection: list[str],
        organization_dir: Path,
        selection: set[RelativeDirPath | str],
        errors: list[str],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.chdir(tmp_path)

        organization_path = tmp_path / organization_dir
        for path in paths:
            (organization_path / Path(path)).mkdir(parents=True, exist_ok=True)

        actual_selection, actual_errors = BuildV2Command.parse_user_selection(user_selection, organization_path)

        assert actual_errors == errors
        assert actual_selection == selection


class TestDisplayModuleSourcesOutput:
    @staticmethod
    def _console() -> tuple[Console, StringIO]:
        output = StringIO()
        return Console(file=output, force_terminal=False, width=120), output

    def test_non_verbose_non_existing_module_prints_summary_and_raises(self, tmp_path: Path) -> None:
        console, output = self._console()
        build_source = ModuleScanResult(
            module_dir=tmp_path,
            modules=[],
            non_existing_module_names=[NonExistingModuleName(name="missing_module", closest_matches=[])],
        )

        with pytest.raises(ToolkitValueError, match="non existing modules"):
            BuildV2Command()._display_module_sources(
                build_source,
                console,
                verbose=False,
                selection_source="cli-arg",
                config_file_name="",
            )

        rendered = output.getvalue()
        assert "user-selected module names did not match any module directory" in rendered
        assert "Use -v or --verbose to see details" in rendered
        assert "Non-Existing Module Names" not in rendered

    def test_verbose_ambiguous_module_prints_details_and_raises(self, tmp_path: Path) -> None:
        console, output = self._console()
        build_source = ModuleScanResult(
            module_dir=tmp_path,
            modules=[],
            ambiguous_selection=[
                AmbiguousSelection(
                    name="shared_module",
                    module_paths=[Path("modules/team_a/shared_module"), Path("modules/team_b/shared_module")],
                    is_selected=True,
                )
            ],
        )

        with pytest.raises(ToolkitValueError, match="ambiguous selected"):
            BuildV2Command()._display_module_sources(
                build_source,
                console,
                verbose=True,
                selection_source="cli-arg",
                config_file_name="",
            )

        rendered = output.getvalue()
        assert "user-selected modules had an ambiguous match" in rendered
        assert "Ambiguous Module Selections" in rendered
        assert "modules/team_a/shared_module" in rendered
        assert "modules/team_b/shared_module" in rendered

    def test_verbose_misplaced_module_prints_warning_details_without_raising(self, tmp_path: Path) -> None:
        console, output = self._console()
        build_source = ModuleScanResult(
            module_dir=tmp_path,
            modules=[],
            misplaced_modules=[
                MisplacedModule(id=Path("modules/parent/child"), parent_modules=[Path("modules/parent")])
            ],
        )

        BuildV2Command()._display_module_sources(
            build_source,
            console,
            verbose=True,
            selection_source="cli-arg",
            config_file_name="",
        )

        rendered = output.getvalue()
        assert "located directly under" in rendered
        assert "misplaced modules" in rendered
        assert "Misplaced Modules" in rendered
        assert "modules/parent/child" in rendered
        assert "modules/parent" in rendered


class TestDisplayInsightsOutput:
    @staticmethod
    def _console() -> tuple[Console, StringIO]:
        output = StringIO()
        return Console(file=output, force_terminal=False, width=120), output

    def test_displays_source_file_in_panel(self, tmp_path: Path) -> None:
        console, output = self._console()
        source_file = tmp_path / "modules/my_module/data_modeling/my_space.Space.yaml"

        insights = InsightList(
            [
                BuildWarning(
                    code="UNRECOGNIZED-FIELD",
                    message="Unrecognized field: 'Name'",
                    fix="Make sure the resource YAML content is valid and follows the expected structure.",
                    source_file=source_file,
                )
            ]
        )

        BuildV2Command().display_insights(insights, tmp_path / "build" / "insights.csv", console, verbose=False)

        rendered = output.getvalue()
        assert "! Unrecognized field  [UNRECOGNIZED-FIELD]" in rendered
        assert "╰─ modules/my_module/data_modeling/my_space.Space.yaml" in rendered
        assert "Unrecognized field: 'Name'" in rendered

    def test_groups_insights_with_same_message(self, tmp_path: Path) -> None:
        console, output = self._console()
        insights = InsightList(
            [
                BuildWarning(
                    code="UNRECOGNIZED-FIELD",
                    message="Unrecognized field: 'Name'",
                    source_file=tmp_path / f"modules/my_module/my_space_{no}.Space.yaml",
                )
                for no in range(5)
            ]
        )

        BuildV2Command().display_insights(insights, tmp_path / "build" / "insights.csv", console, verbose=False)

        rendered = output.getvalue()
        assert rendered.count("[UNRECOGNIZED-FIELD]") == 1
        assert "Unrecognized field  [UNRECOGNIZED-FIELD]  (5)" in rendered
        assert "+ 2 more files" in rendered
        assert "more insights not shown" not in rendered

    def test_displays_regex_pattern_without_rich_markup_corruption(self, tmp_path: Path) -> None:
        console, output = self._console()
        pattern = "^[a-z]([a-z0-9_-]{0,98}[a-z0-9])?$"
        yaml_file = tmp_path / "modules/quality/data_products/Quality.DataProduct.yaml"
        insights = InsightList(
            [
                BuildWarning(
                    code="UNRECOGNIZED-VALUE",
                    message=f"In field externalId string should match pattern '{pattern}'",
                    fix="Make sure the resource YAML content is valid and follows the expected structure.",
                    source_file=yaml_file,
                )
            ]
        )

        BuildV2Command().display_insights(insights, tmp_path / "build" / "insights.csv", console, verbose=False)

        rendered = output.getvalue()
        assert pattern in rendered
        assert "^({0,98})?$" not in rendered


def _read_resource_outcome(result: FailedReadYAMLFile | SuccessfulReadYAMLFile) -> dict[str, Any]:
    if isinstance(result, FailedReadYAMLFile):
        return {
            "outcome": "failed",
            "code": result.code,
            "resource_count": None,
            "has_syntax_warning": None,
        }
    return {
        "outcome": "success",
        "code": None,
        "resource_count": len(result.resources),
        "has_syntax_warning": bool(result.syntax_warnings),
    }


class TestReadResourceFile:
    @pytest.mark.parametrize(
        "filename, content, crud_class, expected_code",
        [
            pytest.param(
                "nonexistent.Space.yaml",
                None,
                SpaceIO,
                "UNREADABLE-FILE",
                id="file_read_error",
            ),
            pytest.param(
                "resource.Space.yaml",
                "key: [unclosed",
                SpaceIO,
                "INVALID-FILE-CONTENT",
                id="yaml_parse_error",
            ),
        ],
    )
    def test_read_resource_file_failed(
        self,
        filename: str,
        content: str | None,
        crud_class: type[ResourceIO],
        expected_code: str,
        tmp_path: Path,
    ) -> None:
        cmd = BuildV2Command()
        resource_file = tmp_path / filename
        if content is not None:
            resource_file.write_text(content)

        result = cmd._read_resource_file(resource_file, crud_class, [])
        assert isinstance(result, FailedReadYAMLFile)
        assert result.code == expected_code

    @pytest.mark.parametrize(
        "content, expected_position",
        [
            pytest.param(
                "space: my_space\nname: [unclosed\ndescription: text\n",
                (2, 7),
                id="unclosed bracket points at the bracket",
            ),
            pytest.param(
                'space: my_space\nname: "unclosed\ndescription: text\n',
                (2, 7),
                id="unclosed quote points at the quote",
            ),
            pytest.param(
                "space: my_space\nname:\n  first: 1\n second: 2\n",
                (4, 2),
                id="bad indentation points where the parser gave up",
            ),
        ],
    )
    def test_read_resource_file_yaml_parse_error_has_position(
        self, content: str, expected_position: tuple[int, int], tmp_path: Path
    ) -> None:
        resource_file = tmp_path / "resource.Space.yaml"
        resource_file.write_text(content)

        result = BuildV2Command()._read_resource_file(resource_file, SpaceIO, [])

        assert isinstance(result, FailedReadYAMLFile)
        assert (result.line, result.column) == expected_position

    @pytest.mark.parametrize(
        "filename, content, crud_class, expected_resource_count, has_syntax_error, has_syntax_warning",
        [
            pytest.param(
                "resource.Space.yaml",
                "space: my_space\nname: My Space\n",
                SpaceIO,
                1,
                False,
                False,
                id="successful_single_resource",
            ),
            pytest.param(
                "resource.Space.yaml",
                'space: ""\n',
                SpaceIO,
                1,
                True,
                False,
                id="model_validation_error_yields_syntax_error",
            ),
            pytest.param(
                "resource.Space.yaml",
                "space: my_space\nextra_field: value\n",
                SpaceIO,
                1,
                False,
                True,
                id="extra_fields_produces_syntax_warning",
            ),
            pytest.param(
                "resource.Space.yaml",
                "- space: space_one\n- space: space_two\n",
                SpaceIO,
                2,
                False,
                False,
                id="multiple_resources_in_list",
            ),
        ],
    )
    def test_read_resource_file_success(
        self,
        filename: str,
        content: str | None,
        crud_class: type[ResourceIO],
        expected_resource_count: int,
        has_syntax_error: bool,
        has_syntax_warning: bool,
        tmp_path: Path,
    ) -> None:
        cmd = BuildV2Command()
        resource_file = tmp_path / filename
        if content is not None:
            resource_file.write_text(content)

        result = cmd._read_resource_file(resource_file, crud_class, [])
        assert isinstance(result, SuccessfulReadYAMLFile)
        assert len(result.resources) == expected_resource_count
        assert has_syntax_error == bool(result.syntax_errors)
        assert has_syntax_warning == bool(result.syntax_warnings)


class TestFindUnresolvedVariables:
    @pytest.mark.parametrize(
        "content, expected",
        [
            pytest.param(
                """space: '{{ instanceSpace }}'
name: 'Instance space'
description: This space contains data
""",
                ["instanceSpace"],
                id="Single unresolved variable",
            ),
            pytest.param(
                """externalId: '{{ directRelationJob }}'
config:
  state:
    rawDatabase: {{ rawStateDatabase}}
    rawTable: {{ rawStateTable }}
  data:
    annotationSpace: '{{annotationSpace}}'
    directRelationMappings:
      - startNodeView:
          space: {{schemaSpace }}
          externalId: CogniteFile
          version: v1
          directRelationProperty: assets
""",
                ["directRelationJob", "rawStateDatabase", "rawStateTable", "annotationSpace", "schemaSpace"],
                id="Multiple unresolved variables",
            ),
            pytest.param(
                """name: daily-8am-utc
cronExpression: 0 8 * * *
description: 'Run every day at 8am UTC cdf-auth: a353e490'
functionExternalId: fn_first_function
""",
                [],
                id="No unresolved variables",
            ),
            pytest.param(
                """space: '{{ space }}'
views:
  - space: '{{ space }}'
    version: '{{ dm_version }}'
""",
                ["space", "dm_version"],
                id="Duplicate unresolved variables are deduplicated",
            ),
        ],
    )
    def test_find_unresolved_variables(self, content: str, expected: list[str]) -> None:
        assert BuildV2Command._find_unresolved_variables(content) == expected

    @pytest.mark.parametrize(
        "content, expected",
        [
            pytest.param(
                "space: my_space\nname: My Space\n",
                set(),
                id="No ignore rules",
            ),
            pytest.param(
                "# rules: ignore[AUTH-001, AUTH-002]\nspace: my_space\nname: My Space\n",
                {"AUTH-001", "AUTH-002"},
                id="Two ignores rules",
            ),
            pytest.param(
                "#rules:ignore[AUTH-001,AUTH-002]\nspace: my_space\nname: My Space\n",
                {"AUTH-001", "AUTH-002"},
                id="Two ignores rules with no spaces",
            ),
            pytest.param(
                "# rule: ignore[AUTH-001]\nspace: my_space\nname: My Space\n",
                {"AUTH-001"},
                id="Single ignore rule line",
            ),
        ],
    )
    def test_get_ignore_rules_codes(self, content: str, expected: set[str]) -> None:
        actual = BuildV2Command._get_ignore_rule_codes(content)
        assert actual == expected


@pytest.mark.usefixtures("empty_cdf")
class TestTmpBuild:
    def test_tmp_build_writes_cache_and_skips_unchanged_modules(
        self, tmp_path: Path, tlk_client: ToolkitClient
    ) -> None:
        cmd = BuildV2Command()
        org = tmp_path / "org"
        create_resource_file(org, SpaceIO, SPACE_YAML)
        cache_path = org / "build_cache.yaml"

        first_lineage = cmd.tmp_build(org, client=tlk_client)
        assert cache_path.exists()
        assert first_lineage.module_lineage[0].module_hash

        second_lineage = cmd.tmp_build(org, client=tlk_client)
        assert second_lineage.module_lineage[0].module_hash == first_lineage.module_lineage[0].module_hash
        assert (
            BuildLineage.from_yaml_file(cache_path).module_lineage[0].module_hash
            == first_lineage.module_lineage[0].module_hash
        )

    def test_tmp_build_rebuilds_changed_module(self, tmp_path: Path, tlk_client: ToolkitClient) -> None:
        cmd = BuildV2Command()
        org = tmp_path / "org"
        space_file = create_resource_file(org, SpaceIO, SPACE_YAML)

        first_lineage = cmd.tmp_build(org, client=tlk_client)
        first_hash = first_lineage.module_lineage[0].module_hash

        space_file.write_text(SPACE_YAML + "description: Updated\n")
        second_lineage = cmd.tmp_build(org, client=tlk_client)
        assert second_lineage.module_lineage[0].module_hash != first_hash

    def test_tmp_build_uses_config_specific_cache_file(self, tmp_path: Path, tlk_client: ToolkitClient) -> None:
        cmd = BuildV2Command()
        org = tmp_path / "org"
        org.mkdir()
        config_yaml = org / "config.dev.yaml"
        config_yaml.write_text(
            """environment:
  name: dev
  project: my-project
  validation-type: dev
  selected:
  - modules/
"""
        )
        create_resource_file(org, SpaceIO, SPACE_YAML)

        cache_path = org / "build_cache.dev.yaml"
        _ = cmd.tmp_build(org, config_yaml=config_yaml, client=tlk_client)
        assert cache_path.exists()
        assert not (org / "build_cache.yaml").exists()

    def test_tmp_build_invalidates_cache_when_config_changes(self, tmp_path: Path, tlk_client: ToolkitClient) -> None:
        cmd = BuildV2Command()
        org = tmp_path / "org"
        org.mkdir()
        config_yaml = org / "config.dev.yaml"
        config_yaml.write_text(
            """environment:
  name: dev
  project: my-project
  validation-type: dev
  selected:
  - modules/
"""
        )
        create_resource_file(org, SpaceIO, SPACE_YAML)

        first_lineage = cmd.tmp_build(org, config_yaml=config_yaml, client=tlk_client)
        assert first_lineage.config_hash

        config_yaml.write_text(
            """environment:
  name: dev
  project: other-project
  validation-type: dev
  selected:
  - modules/
"""
        )
        second_lineage = cmd.tmp_build(org, config_yaml=config_yaml, client=tlk_client)
        assert second_lineage.config_hash != first_lineage.config_hash
        assert second_lineage.config_hash == BuildLineage.from_yaml_file(org / "build_cache.dev.yaml").config_hash

    def test_tmp_build_removes_deleted_module_from_cache(self, tmp_path: Path, tlk_client: ToolkitClient) -> None:
        cmd = BuildV2Command()
        org = tmp_path / "org"

        # Create two modules.
        module_a_file = org / MODULES / "module_a" / SpaceIO.folder_name / f"a.{SpaceIO.kind}.yaml"
        module_a_file.parent.mkdir(parents=True, exist_ok=True)
        module_a_file.write_text("space: space_a\nname: Space A\n")

        module_b_dir = org / MODULES / "module_b"
        module_b_file = module_b_dir / SpaceIO.folder_name / f"b.{SpaceIO.kind}.yaml"
        module_b_file.parent.mkdir(parents=True, exist_ok=True)
        module_b_file.write_text("space: space_b\nname: Space B\n")

        cache_path = org / "build_cache.yaml"

        first_lineage = cmd.tmp_build(org, client=tlk_client)
        cached_module_names = {item.module_path.name for item in first_lineage.module_lineage}
        assert cached_module_names == {"module_a", "module_b"}

        # Delete module_b entirely and rebuild. module_a is unchanged, so
        # needs_rebuild will be empty but a deletion has occurred.
        shutil.rmtree(module_b_dir)

        second_lineage = cmd.tmp_build(org, client=tlk_client)

        remaining_names = {item.module_path.name for item in second_lineage.module_lineage}
        assert remaining_names == {"module_a"}

        # The cache file on disk must be updated to reflect the deletion.
        cached_on_disk = BuildLineage.from_yaml_file(cache_path)
        assert {item.module_path.name for item in cached_on_disk.module_lineage} == {"module_a"}

    def test_tmp_build_cache_preserves_variables_for_load_resource_dict(
        self, tmp_path: Path, tlk_client: ToolkitClient
    ) -> None:
        cmd = BuildV2Command()
        org = tmp_path / "org"
        org.mkdir()
        config_yaml = org / "config.dev.yaml"
        config_yaml.write_text(
            """environment:
  name: dev
  project: my-project
  validation-type: dev
  selected:
  - modules/
variables:
  modules:
    my_module:
      space_name: substituted_space
"""
        )
        create_resource_file(org, SpaceIO, "space: {{ space_name }}\nname: Space\n")

        first_lineage = cmd.tmp_build(org, config_yaml=config_yaml, client=tlk_client)
        first_spaces = first_lineage.get_resource_of_type(SpaceIO.as_resource_type())
        assert first_spaces[0].load_resource_dict(org, {}) == {"space": "substituted_space", "name": "Space"}

        second_lineage = cmd.tmp_build(org, config_yaml=config_yaml, client=tlk_client)
        second_spaces = second_lineage.get_resource_of_type(SpaceIO.as_resource_type())
        assert second_spaces[0].variables
        assert second_spaces[0].load_resource_dict(org, {}) == {"space": "substituted_space", "name": "Space"}


class TestSelectModule:
    @staticmethod
    def _make_module(org: Path, name: str) -> ModuleDirectory:
        module_dir = org / MODULES / name
        module_dir.mkdir(parents=True, exist_ok=True)
        return ModuleDirectory(id=Path(MODULES) / name, path=module_dir)

    @staticmethod
    def _org(tmp_path: Path) -> Path:
        org = tmp_path / "org"
        (org / MODULES).mkdir(parents=True, exist_ok=True)
        return org

    @pytest.mark.parametrize(
        "selected_module, allow_creation, answers_template, expected",
        [
            pytest.param(
                "existing_module",
                False,
                [],
                "return_first",
                id="explicit_selection_returns_first_module",
            ),
            pytest.param(
                None,
                False,
                ["__MODULE__"],
                "return_selected",
                id="interactive_returns_selected_module",
            ),
            pytest.param(
                None,
                True,
                ["__MODULE__"],
                "return_selected",
                id="interactive_with_allow_creation_returns_selected_module",
            ),
        ],
    )
    def test_select_module_returns_existing_module(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        selected_module: str | None,
        allow_creation: bool,
        answers_template: list[Any],
        expected: str,
    ) -> None:
        org = self._org(tmp_path)
        module = self._make_module(org, "existing_module")
        scan = ModuleScanResult(module_dir=org / MODULES, modules=[module])

        answers = [module if a == "__MODULE__" else a for a in answers_template]

        with MockQuestionary(BuildV2Command.__module__, answers):
            result = BuildV2Command.select_module(
                organization_dir=org,
                selected_module=selected_module,
                module_scan_result=scan,
                allow_creation=allow_creation,
            )

        assert result is module
        if expected == "return_first":
            assert result.name == "existing_module"

    def test_select_module_creates_new_module_interactively(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        org = self._org(tmp_path)
        scan = ModuleScanResult(module_dir=org / MODULES, modules=[])

        with MockQuestionary(BuildV2Command.__module__, ["NEW", "created_module"]):
            result = BuildV2Command.select_module(
                organization_dir=org,
                selected_module=None,
                operation="testing",
                module_scan_result=scan,
                allow_creation=True,
            )

        assert isinstance(result, ModuleDirectory)
        assert (org / MODULES / "created_module").exists()
        assert result.path == org / MODULES / "created_module"
        assert result.id == Path(MODULES) / "created_module"

    @pytest.mark.parametrize(
        "scan_kwargs, selected_module, allow_creation, answers, match",
        [
            pytest.param(
                {
                    "modules": [],
                    "non_existing_module_names": [
                        NonExistingModuleName(name="missing_module", closest_matches=["existing_module"])
                    ],
                },
                "missing_module",
                False,
                [],
                "Module 'missing_module' does not exist",
                id="non_existing_module_raises",
            ),
            pytest.param(
                {"modules": []},
                None,
                True,
                ["NEW", ""],
                "No module path provided.",
                id="empty_new_module_path_raises",
            ),
        ],
    )
    def test_select_module_raises(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        scan_kwargs: dict[str, Any],
        selected_module: str | None,
        allow_creation: bool,
        answers: list[Any],
        match: str,
    ) -> None:
        org = self._org(tmp_path)
        scan = ModuleScanResult(module_dir=org / MODULES, **scan_kwargs)

        with MockQuestionary(BuildV2Command.__module__, answers):
            with pytest.raises(ToolkitValueError, match=match):
                BuildV2Command.select_module(
                    organization_dir=org,
                    selected_module=selected_module,
                    module_scan_result=scan,
                    allow_creation=allow_creation,
                )


_GIT_SPACE_FILE = f"org/{MODULES}/my_module/{SpaceIO.folder_name}/my_space.{SpaceIO.kind}.yaml"


class TestParseGitDiffSelection:
    @pytest.mark.parametrize(
        "current_branch, changed_files, uncommitted_files, expected_selected, expected_uncommitted",
        [
            pytest.param(
                "feature-branch",
                [_GIT_SPACE_FILE],
                [],
                {Path(MODULES) / "my_module"},
                [],
                id="feature_branch_changed_module_file",
            ),
            pytest.param(
                "main",
                [_GIT_SPACE_FILE],
                [],
                {Path(MODULES) / "my_module"},
                [],
                id="default_branch_uses_last_commit",
            ),
            pytest.param(
                "feature-branch",
                [
                    "README.md",
                    "org/other/some_file.yaml",
                    f"org/{MODULES}/my_module/README.md",
                    f"org/{MODULES}/not_a_module/notes.md",
                ],
                [],
                set(),
                [],
                id="irrelevant_changes_no_uncommitted",
            ),
            pytest.param(
                "feature-branch",
                [f"org/{MODULES}/my_module/{SpaceIO.folder_name}/notes.md"],
                [],
                {Path(MODULES) / "my_module"},
                [],
                id="non_yaml_sidecar_file_selects_module",
            ),
            pytest.param(
                "feature-branch",
                [f"org/{MODULES}/my_module/functions/my_fn/auth/token.py"],
                [],
                {Path(MODULES) / "my_module"},
                [],
                id="code_bundle_subdir_named_like_resource_folder_selects_module",
            ),
            pytest.param(
                "feature-branch",
                [f"org/{MODULES}/my_module/transformations/my_transformation.sql"],
                [],
                {Path(MODULES) / "my_module"},
                [],
                id="sql_file_selects_module",
            ),
            pytest.param(
                "feature-branch",
                [],
                [_GIT_SPACE_FILE, "README.md"],
                set(),
                [_GIT_SPACE_FILE],
                id="no_committed_changes_with_uncommitted_module_file",
            ),
            pytest.param(
                "main",
                [],
                [_GIT_SPACE_FILE],
                set(),
                [_GIT_SPACE_FILE],
                id="default_branch_no_last_commit_changes_with_uncommitted",
            ),
        ],
    )
    def test_parse_git_diff_selection(
        self,
        current_branch: str,
        changed_files: list[str],
        uncommitted_files: list[str],
        expected_selected: set[RelativeDirPath | str],
        expected_uncommitted: list[str],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Git returns paths relative to the repository root, which are resolved against the CWD.
        monkeypatch.chdir(tmp_path)
        org = tmp_path / "org"
        filepath = tmp_path / _GIT_SPACE_FILE
        filepath.parent.mkdir(parents=True, exist_ok=True)
        filepath.write_text(SPACE_YAML)

        git = MagicMock(spec=Git)
        git.is_git_repo.return_value = True
        git.get_root.return_value = tmp_path
        git.get_default_branch.return_value = "main"
        git.get_current_branch.return_value = current_branch
        git.get_changed_files.return_value = changed_files
        git.get_changed_files_last_commit.return_value = changed_files
        git.get_uncommitted_changes.return_value = uncommitted_files

        actual_selected, actual_uncommitted = BuildV2Command.parse_git_diff_selection(org, git)

        assert actual_selected == expected_selected
        assert actual_uncommitted == [(tmp_path / file).resolve() for file in expected_uncommitted]
        if current_branch == "main":
            git.get_changed_files_last_commit.assert_called_once()
            git.get_changed_files.assert_not_called()
        else:
            git.get_changed_files.assert_called_once_with("main", current_branch)
            git.get_changed_files_last_commit.assert_not_called()
        if expected_selected:
            git.get_uncommitted_changes.assert_not_called()
        else:
            git.get_uncommitted_changes.assert_called_once()

    def test_parse_git_diff_selection_streamlit_app_files_from_organization_dir(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        org = tmp_path / "org"
        streamlit_dir = org / MODULES / "my_module" / "streamlit"
        app_dir = streamlit_dir / "my_app"
        (app_dir / "pages").mkdir(parents=True)
        (streamlit_dir / "my_app.Streamlit.yaml").write_text("externalId: my_app\nname: My App\n")
        (app_dir / "main.py").write_text("import streamlit as st\n")
        (app_dir / "requirements.txt").write_text("streamlit\n")
        (app_dir / "pages" / "upload.py").write_text("import streamlit as st\n")
        # The organization directory is a subdirectory of the repository root, while git returns
        # paths relative to the repository root.
        monkeypatch.chdir(org)

        git = MagicMock(spec=Git)
        git.is_git_repo.return_value = True
        git.get_root.return_value = tmp_path
        git.get_default_branch.return_value = "main"
        git.get_current_branch.return_value = "feature-branch"
        git.get_changed_files.return_value = [
            f"org/{MODULES}/my_module/streamlit/my_app/main.py",
            f"org/{MODULES}/my_module/streamlit/my_app/pages/upload.py",
        ]

        actual_selected, _ = BuildV2Command.parse_git_diff_selection(Path("."), git)

        assert actual_selected == {Path(MODULES) / "my_module"}

    def test_parse_git_diff_selection_not_git_repo(self, tmp_path: Path) -> None:
        git = MagicMock(spec=Git)
        git.is_git_repo.return_value = False

        with pytest.raises(ToolkitValueError, match="not a Git repository"):
            BuildV2Command.parse_git_diff_selection(tmp_path / "org", git)

        git.get_default_branch.assert_not_called()

    @pytest.mark.parametrize(
        "config_selected, expected",
        [
            pytest.param({"module_a"}, {Path(MODULES) / "module_a"}, id="by_module_name"),
            pytest.param({Path(MODULES) / "module_a"}, {Path(MODULES) / "module_a"}, id="by_module_path"),
            pytest.param(
                {Path(MODULES) / "group"},
                {Path(MODULES) / "group" / "module_b"},
                id="by_parent_path",
            ),
            pytest.param({Path(MODULES)}, {Path(MODULES) / "module_a", Path(MODULES) / "group" / "module_b"}, id="all"),
            pytest.param({"module_c"}, set(), id="no_overlap"),
        ],
    )
    def test_restrict_git_diff_selection(
        self, config_selected: set[RelativeDirPath | str], expected: set[RelativeDirPath | str]
    ) -> None:
        git_diff_selected: set[RelativeDirPath | str] = {
            Path(MODULES) / "module_a",
            Path(MODULES) / "group" / "module_b",
        }

        assert BuildV2Command._restrict_git_diff_selection(git_diff_selected, config_selected) == expected

    def test_git_diff_selection_requires_selected(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda flag: flag is Flags.GIT_DIFF_SELECT)
        config_path = tmp_path / "config.dev.yaml"
        config_path.write_text("environment:\n  name: dev\n  project: dev-project\n  selection-type: git-diff\n")

        with pytest.raises(ToolkitValueError, match="No `selected` modules set"):
            BuildV2Command._read_file_system(tmp_path, [config_path], None)
