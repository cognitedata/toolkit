import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import typer
import yaml
from _pytest.monkeypatch import MonkeyPatch
from pydantic import BaseModel, Field
from questionary import Choice

from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.commands import BuildV2Command, ResourcesCommand
from cognite_toolkit._cdf_tk.constants import MODULES
from cognite_toolkit._cdf_tk.exceptions import ToolkitValueError
from cognite_toolkit._cdf_tk.resource_ios import SpaceIO, ViewIO
from cognite_toolkit._cdf_tk.yaml_classes import ToolkitResource
from tests.test_unit.utils import MockQuestionary


class _StubResource(ToolkitResource):
    external_id: str = Field(description="The external ID.")
    name: str = Field(description="The name.")
    runtime: str = Field(default="py311", description="Runtime version.")
    tags: list[str] = Field(default_factory=list, description="Tags.")
    metadata: dict[str, str] | None = Field(default=None, description="Metadata.")
    description: str | None = Field(default=None, description="Optional description.")

    def as_id(self) -> ExternalId:
        return ExternalId(external_id=self.external_id)


class _StubCRUD(MagicMock):
    yaml_cls = _StubResource

    @classmethod
    def doc_url(cls) -> str:
        return "https://example.com/api"


class _OptionalItem(BaseModel):
    label: str | None = Field(default=None, description="Label.")


class _StubListResource(BaseModel):
    items: list[_OptionalItem] = Field(description="Items.")


class _StubListCRUD(_StubCRUD):
    yaml_cls = _StubListResource


def _make_org_module(tmp_path: Path, name: str = "test_module") -> tuple[Path, Path]:
    """Create an organization with a module that `BuildV2Command.select_module` can discover.

    Modules are found by scanning YAML resource files, so an empty directory is not enough.
    """
    organization_dir = tmp_path / "my_org"
    module_dir = organization_dir / MODULES / name
    seed = module_dir / SpaceIO.folder_name / f"seed.{SpaceIO.kind}.yaml"
    seed.parent.mkdir(parents=True, exist_ok=True)
    seed.write_text("space: seed\nname: seed\n")
    return organization_dir, module_dir


def _select_existing_module(choices: list[Choice]) -> object:
    return next(choice.value for choice in choices if choice.value != "NEW")


class TestResourcesCreateCommand:
    def test_create_success(self, tmp_path: Path) -> None:
        """Test create method with multiple kinds."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir, modules_dir = _make_org_module(tmp_path)

        cmd.create(
            organization_dir=organization_dir,
            module_name="test_module",
            kind=["Space", "Container"],
            prefix="my",
            verbose=False,
        )
        assert (modules_dir / "data_modeling" / "my.Space.yaml").exists()
        assert (modules_dir / "data_modeling" / "containers" / "my.Container.yaml").exists()

    def test_create_fuzzy_match_fails_gracefully(self, tmp_path: Path) -> None:
        """Test create method with fuzzy matching for kind suggests and exits."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir, _ = _make_org_module(tmp_path)

        with pytest.raises(typer.Exit):
            cmd.create(
                organization_dir=organization_dir,
                module_name="test_module",
                kind=["Spce"],
                verbose=False,
            )

    def test_create_unknown_kind_no_match(self, tmp_path: Path) -> None:
        """Test create method with unknown kind and no close match."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir, _ = _make_org_module(tmp_path)

        with pytest.raises(typer.Exit):
            cmd.create(
                organization_dir=organization_dir,
                module_name="test_module",
                kind=["RocketShip"],
                verbose=False,
            )

    def test_create_module_not_found_raises(self, tmp_path: Path) -> None:
        """Named modules that select_module cannot discover raise ToolkitValueError."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir = tmp_path / "my_org"
        (organization_dir / MODULES).mkdir(parents=True)

        with pytest.raises(ToolkitValueError, match="does not exist"):
            cmd.create(
                organization_dir=organization_dir,
                module_name="non_existent",
                kind=["Space"],
                verbose=False,
            )

    def test_create_interactive_module_selection(self, tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
        """Test interactive module selection via BuildV2Command.select_module."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir, modules_dir = _make_org_module(tmp_path, "existing_module")

        with MockQuestionary(BuildV2Command.__module__, [_select_existing_module]):
            cmd.create(
                organization_dir=organization_dir,
                module_name=None,
                kind=["Space"],
                verbose=False,
            )
        assert (modules_dir / "data_modeling" / "my_Space.Space.yaml").exists()

    def test_create_interactive_new_module(self, tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
        """Test interactive selection -> Create new module."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir = tmp_path / "my_org"
        (organization_dir / MODULES).mkdir(parents=True)

        with MockQuestionary(BuildV2Command.__module__, ["NEW", "created_module"]):
            cmd.create(
                organization_dir=organization_dir,
                module_name=None,
                kind=["Space"],
                verbose=False,
            )

        new_module_path = organization_dir / MODULES / "created_module"
        assert (new_module_path / "data_modeling" / "my_Space.Space.yaml").exists()

    def test_create_interactive_kind_selection(self, tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
        """Test interactive kind selection when kind is not provided."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir, modules_dir = _make_org_module(tmp_path)

        def return_space_crud(*args: object) -> type[SpaceIO]:
            return SpaceIO

        with MockQuestionary(ResourcesCommand.__module__, [return_space_crud]):
            cmd.create(
                organization_dir=organization_dir,
                module_name="test_module",
                kind=None,
                verbose=False,
            )
        assert (modules_dir / "data_modeling" / "my_Space.Space.yaml").exists()

    def test_yaml_content_ordering_and_comments(self) -> None:
        """Required fields first, then optional with value. Null fields are commented out."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        content = cmd._get_resource_yaml_content(_StubCRUD)  # type: ignore[arg-type]

        lines = content.splitlines()
        yaml_lines = [line for line in lines if not line.startswith("#") and line.strip()]
        parsed = yaml.safe_load("\n".join(line.split("  #")[0] for line in yaml_lines))

        # Required fields use placeholder strings; null-default fields are excluded
        assert parsed == {
            "externalId": "<externalId>",
            "name": "<name>",
            "runtime": "py311",
            "tags": [],
        }

        # Every active field's first YAML line has an inline comment
        first_lines = [line for line in lines if not line.startswith("#") and line.strip() and not line.startswith(" ")]
        missing_inline_comments = [line for line in first_lines if "  #" not in line]
        assert not missing_inline_comments, f"Missing inline comment on lines: {missing_inline_comments}"

        # Null-default fields appear as commented-out hints
        commented_fields = [line for line in lines if line.startswith("# ") and ":  #" in line]
        commented_names = [line.lstrip("# ").split(":")[0] for line in commented_fields]
        assert "description" in commented_names
        assert "metadata" in commented_names

    def test_yaml_content_expands_nested_models(self) -> None:
        """Model fields become example blocks, and discriminated unions name their alternatives."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        content = cmd._get_resource_yaml_content(ViewIO)

        assert "#   - space: <space>" in content
        assert "connectionType: primary_property  # Allowed values: primary_property, single_edge_connection" in content
        assert yaml.safe_load(content)["externalId"] == "<externalId>"

    def test_yaml_content_required_list_of_optional_models(self) -> None:
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        content = cmd._get_resource_yaml_content(_StubListCRUD)  # type: ignore[arg-type]

        assert yaml.safe_load(content)["items"] == [{}]

    def test_schema_prints_json_schema(self, capsys: pytest.CaptureFixture[str]) -> None:
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)

        cmd.schema("View")

        schema = json.loads(capsys.readouterr().out)
        assert schema["$comment"].startswith("File (relative to the module): data_modeling/views/<name>.View.yaml")
        assert "externalId" in schema["required"]
        assert '"title"' not in json.dumps(schema)

    def test_schema_variant_selection(self, capsys: pytest.CaptureFixture[str]) -> None:
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)

        cmd.schema("WorkflowVersion", variants=["transformation"])

        definitions = json.loads(capsys.readouterr().out)["$defs"]
        assert "TransformationTask" in definitions
        assert "FunctionTask" not in definitions

    def test_schema_unknown_variant_raises(self) -> None:
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)

        with pytest.raises(ToolkitValueError, match=r"Available variants:.*transformation"):
            cmd.schema("WorkflowVersion", variants=["not_a_variant"])

    def test_schema_several_variants_of_same_union(self, capsys: pytest.CaptureFixture[str]) -> None:
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)

        cmd.schema("Container", variants=["float32", "text"])

        output = capsys.readouterr().out
        assert '"mapping":{"float32":' in output
        assert '"text":' in output
        assert '"int64"' not in output

    def test_create_interactive_kind_selection_abort(self, tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
        """Test interactive kind selection when kind is not provided and user aborts."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir, _ = _make_org_module(tmp_path)

        with pytest.raises(typer.Exit), MockQuestionary(ResourcesCommand.__module__, [None]):
            cmd.create(
                organization_dir=organization_dir,
                module_name="test_module",
                kind=None,
                verbose=False,
            )

    def test_create_with_qualified_name(self, tmp_path: Path) -> None:
        """Test that qualified names like 'functions.Schedule' resolve correctly."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir, modules_dir = _make_org_module(tmp_path)

        cmd.create(
            organization_dir=organization_dir,
            module_name="test_module",
            kind=["functions.Schedule"],
            prefix="my",
            verbose=False,
        )
        assert (modules_dir / "functions" / "my.Schedule.yaml").exists()

    def test_create_ambiguous_kind_exits(self, tmp_path: Path) -> None:
        """Test that ambiguous kind names like 'Schedule' exit with a helpful message."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)
        organization_dir, _ = _make_org_module(tmp_path)

        with pytest.raises(typer.Exit):
            cmd.create(
                organization_dir=organization_dir,
                module_name="test_module",
                kind=["Schedule"],
                verbose=False,
            )

    def test_interactive_choices_are_qualified(self, tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
        """Test that interactive selection shows folder_name.kind format."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)

        def capture_and_select(choices) -> type[SpaceIO]:
            titles = [c.title for c in choices]
            assert all("." in t for t in titles), f"Expected qualified names, got: {titles}"
            return SpaceIO

        organization_dir, _ = _make_org_module(tmp_path)

        with MockQuestionary(ResourcesCommand.__module__, [capture_and_select]):
            cmd.create(
                organization_dir=organization_dir,
                module_name="test_module",
                kind=None,
                verbose=False,
            )

    def test_interactive_choices_are_deduplicated(self, tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
        """Test that interactive selection contains no duplicate entries."""
        cmd = ResourcesCommand(print_warning=False, skip_tracking=True, silent=True)

        def capture_and_select(choices: list[Choice]) -> type[SpaceIO]:
            titles = [c.title for c in choices]
            assert len(titles) == len(set(titles)), f"Duplicate choices found: {titles}"
            return SpaceIO

        organization_dir, _ = _make_org_module(tmp_path)

        with MockQuestionary(ResourcesCommand.__module__, [capture_and_select]):
            cmd.create(
                organization_dir=organization_dir,
                module_name="test_module",
                kind=None,
                verbose=False,
            )
