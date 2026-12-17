from collections.abc import Mapping
from datetime import datetime
from typing import Any, Literal, TypeVar
from unittest.mock import MagicMock

import pytest
from cognite.client.data_classes import (
    UserProfile,
    UserProfileList,
)
from questionary import Choice

from cognite_toolkit._cdf_tk.client.cdf_client.responses import PagedResponse
from cognite_toolkit._cdf_tk.client.identifiers import NodeId, RawTableId
from cognite_toolkit._cdf_tk.client.resource_classes.apm_config_v1 import APMConfigResponse
from cognite_toolkit._cdf_tk.client.resource_classes.asset import AssetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.canvas import IndustrialCanvasResponse
from cognite_toolkit._cdf_tk.client.resource_classes.chart import ChartResponse
from cognite_toolkit._cdf_tk.client.resource_classes.charts_data import ChartData
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    ConstraintOrIndexState,
    ContainerId,
    DataModelResponse,
    InstanceAggregateResponse,
    InstanceAggregateResult,
    InstanceAggregateValue,
    NodeResponse,
    SpaceResponse,
    TextProperty,
    ViewCorePropertyResponse,
    ViewId,
    ViewResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.dataset import DataSetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.documents import (
    DocumentResponse,
    DocumentSearchHit,
    DocumentSourceFile,
    DocumentUniqueBucket,
)
from cognite_toolkit._cdf_tk.client.resource_classes.raw import RAWDatabaseResponse, RAWTableResponse
from cognite_toolkit._cdf_tk.client.resource_classes.resource_view_mapping import ResourceViewMappingResponse
from cognite_toolkit._cdf_tk.client.resource_classes.statistics import SpaceStatisticsResponse
from cognite_toolkit._cdf_tk.client.resource_classes.three_d import ThreeDModelClassicResponse
from cognite_toolkit._cdf_tk.client.testing import monkeypatch_toolkit_client
from cognite_toolkit._cdf_tk.commands._migrate.image_360_mappings import LEGACY_IMAGE360_COLLECTION_SOURCE_VIEW
from cognite_toolkit._cdf_tk.exceptions import ToolkitMissingResourceError, ToolkitValueError
from cognite_toolkit._cdf_tk.utils.aggregators import AssetCentricAggregator
from cognite_toolkit._cdf_tk.utils.interactive_select import (
    APMConfigInteractiveSelect,
    AssetCentricDestinationSelect,
    AssetInteractiveSelect,
    DataModelingSelect,
    DocumentsInteractiveSelect,
    EventInteractiveSelect,
    FileMetadataInteractiveSelect,
    Image360CollectionInteractiveSelect,
    InteractiveCanvasSelect,
    InteractiveChartSelect,
    RawTableInteractiveSelect,
    ResourceViewMappingInteractiveSelect,
    SelectedDocuments,
    ThreeDInteractiveSelect,
    TimeSeriesInteractiveSelect,
    ViewSelectFilter,
)
from tests.test_unit.utils import MockQuestionary

T = TypeVar("T")


def _assert_value_type(choice: Choice, expected_type: type[T]) -> T:
    """Returns the value of the choice, asserting it is of the expected type."""
    value = choice.value
    assert isinstance(value, expected_type), f"Expected {expected_type.__name__}, got {type(value).__name__}"
    return value


def _space_stats(
    space: str,
    containers: int,
    views: int,
    data_models: int,
    edges: int,
    soft_deleted_edges: int,
    nodes: int,
    soft_deleted_nodes: int,
    records_only_containers: int = 0,
) -> SpaceStatisticsResponse:
    return SpaceStatisticsResponse(
        space=space,
        containers=containers,
        views=views,
        data_models=data_models,
        edges=edges,
        soft_deleted_edges=soft_deleted_edges,
        nodes=nodes,
        soft_deleted_nodes=soft_deleted_nodes,
        records_only_containers=records_only_containers,
    )


class TestInteractiveSelect:
    def test_interactive_select_assets(self, monkeypatch) -> None:
        def select_hierarchy(choices: list[Choice]) -> str:
            assert len(choices) == 2
            return _assert_value_type(choices[1], str)

        def select_data_set(choices: list[Choice]) -> list[str]:
            assert len(choices) == 3 + 1  # +1 for "All Data Sets" option
            return [_assert_value_type(choices[3], str)]

        answers = ["Hierarchy", select_hierarchy, select_data_set]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(AssetInteractiveSelect.__module__, answers),
        ):
            selector = AssetInteractiveSelect(client, "test_operation")
            client.assets.list.return_value = [
                AssetResponse(id=1, created_time=0, last_updated_time=0, root_id=1, name="Root1", external_id="Root1"),
                AssetResponse(id=2, created_time=0, last_updated_time=0, root_id=2, name="Root2", external_id="Root2"),
            ]
            aggregator = MagicMock(spec=AssetCentricAggregator)
            aggregator.count.return_value = 1000
            aggregator.used_data_sets.return_value = ["dataset1", "dataset2", "dataset3"]
            selector._aggregator = aggregator
            client.datasets.retrieve.return_value = [
                DataSetResponse(id=1, external_id="dataset1", created_time=0, last_updated_time=0),
                DataSetResponse(id=2, external_id="dataset2", created_time=0, last_updated_time=0),
                DataSetResponse(id=3, external_id="dataset3", created_time=0, last_updated_time=0),
            ]

            selected_hierarchy, selected_dataset = selector.select_hierarchies_and_data_sets()

        assert selected_hierarchy == ["Root2"]
        assert selected_dataset == ["dataset3"]

    def test_interactive_select_filemetadata(self, monkeypatch) -> None:
        def select_data_set(choices: list[Choice]) -> str:
            assert len(choices) == 3
            return _assert_value_type(choices[2], str)

        def select_hierarchy(choices: list[Choice]) -> list[str]:
            assert len(choices) == 2 + 1  # +1 for "All Hierarchies" option
            return [_assert_value_type(choices[2], str)]

        answers = ["Data Set", select_data_set, select_hierarchy]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(FileMetadataInteractiveSelect.__module__, answers),
        ):
            client.datasets.list.return_value = [
                DataSetResponse(id=1, external_id="dataset1", name="Dataset 1", created_time=0, last_updated_time=0),
                DataSetResponse(id=2, external_id="dataset2", name="Dataset 2", created_time=0, last_updated_time=0),
                DataSetResponse(id=3, external_id="dataset3", name="Dataset 3", created_time=0, last_updated_time=0),
            ]
            client.assets.list.return_value = [
                AssetResponse(id=1, created_time=0, last_updated_time=0, root_id=1, name="Root 1", external_id="Root1"),
                AssetResponse(id=2, created_time=0, last_updated_time=0, root_id=2, name="Root 2", external_id="Root2"),
            ]
            client.filemetadata.count.return_value = 100
            selector = FileMetadataInteractiveSelect(client, "test_operation")
            selected_hierarchy, selected_dataset = selector.select_hierarchies_and_data_sets()

        assert selected_hierarchy == ["Root2"]
        assert selected_dataset == ["dataset3"]

    def test_interactive_select_filemetadata_empty_cdf(self, monkeypatch) -> None:
        def select_data_set(choices: list[Choice]) -> None:
            assert len(choices) == 0
            return None

        def select_hierarchy(choices: list[Choice]) -> list[str]:
            assert len(choices) == 0
            return []

        answers = ["Data Set", select_data_set, select_hierarchy]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(FileMetadataInteractiveSelect.__module__, answers),
        ):
            client.datasets.list.return_value = []
            client.assets.list.return_value = []
            client.filemetadata.count.return_value = 100
            selector = FileMetadataInteractiveSelect(client, "test_operation")
            with pytest.raises(ToolkitValueError) as exc_info:
                _ = selector.select_hierarchies_and_data_sets()

        assert str(exc_info.value) == "No data Set available to select."

    def test_interactive_select_timeseries(self, monkeypatch) -> None:
        def select_data_set(choices: list[Choice]) -> str:
            assert len(choices) == 3
            return _assert_value_type(choices[2], str)

        def select_hierarchy(choices: list[Choice]) -> list[str]:
            assert len(choices) == 2 + 1  # +1 for "All Hierarchies" option
            return [_assert_value_type(choices[2], str)]

        answers = ["Data Set", select_data_set, select_hierarchy]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(TimeSeriesInteractiveSelect.__module__, answers),
        ):
            client.datasets.list.return_value = [
                DataSetResponse(id=1, external_id="dataset1", name="Dataset 1", created_time=0, last_updated_time=0),
                DataSetResponse(id=2, external_id="dataset2", name="Dataset 2", created_time=0, last_updated_time=0),
                DataSetResponse(id=3, external_id="dataset3", name="Dataset 3", created_time=0, last_updated_time=0),
            ]
            client.assets.list.return_value = [
                AssetResponse(id=1, created_time=0, last_updated_time=0, root_id=1, name="Root 1", external_id="Root1"),
                AssetResponse(id=2, created_time=0, last_updated_time=0, root_id=2, name="Root 2", external_id="Root2"),
            ]
            client.timeseries.count.return_value = 100
            selector = TimeSeriesInteractiveSelect(client, "test_operation")
            selected_hierarchy, selected_dataset = selector.select_hierarchies_and_data_sets()

        assert selected_hierarchy == ["Root2"]
        assert selected_dataset == ["dataset3"]

    def test_interactive_select_events(self, monkeypatch) -> None:
        def select_data_set(choices: list[Choice]) -> str:
            assert len(choices) == 3
            return _assert_value_type(choices[2], str)

        def select_hierarchy(choices: list[Choice]) -> list[str]:
            assert len(choices) == 2 + 1  # +1 for "All Hierarchies" option
            return [_assert_value_type(choices[2], str)]

        answers = ["Data Set", select_data_set, select_hierarchy]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(EventInteractiveSelect.__module__, answers),
        ):
            client.datasets.list.return_value = [
                DataSetResponse(id=1, external_id="dataset1", name="Dataset 1", created_time=0, last_updated_time=0),
                DataSetResponse(id=2, external_id="dataset2", name="Dataset 2", created_time=0, last_updated_time=0),
                DataSetResponse(id=3, external_id="dataset3", name="Dataset 3", created_time=0, last_updated_time=0),
            ]
            client.assets.list.return_value = [
                AssetResponse(id=1, created_time=0, last_updated_time=0, root_id=1, name="Root 1", external_id="Root1"),
                AssetResponse(id=2, created_time=0, last_updated_time=0, root_id=2, name="Root 2", external_id="Root2"),
            ]
            client.events.count.return_value = 100
            selector = EventInteractiveSelect(client, "test_operation")
            selected_hierarchy, selected_dataset = selector.select_hierarchies_and_data_sets()

        assert selected_hierarchy == ["Root2"]
        assert selected_dataset == ["dataset3"]

    def test_asset_centric_destination_select(self, monkeypatch) -> None:
        def select_destination(choices: list[Choice]) -> str:
            assert len(choices) == len(AssetCentricDestinationSelect.valid_destinations)
            return _assert_value_type(choices[2], str)

        answers = [select_destination]
        with MockQuestionary(AssetCentricDestinationSelect.__module__, answers):
            selected = AssetCentricDestinationSelect.select()

        assert selected == AssetCentricDestinationSelect.valid_destinations[2]

    def test_asset_centric_destination_invalid_destination(self) -> None:
        with pytest.raises(ValueError) as exc_info:
            AssetCentricDestinationSelect.validate("invalid_destination")

        assert "Invalid destination type: 'invalid_destination'." in str(exc_info.value)

    def test_select_data_set(self, monkeypatch):
        def select_data_set(choices) -> str:
            assert len(choices) == 2
            selection = choices[1].value
            assert isinstance(selection, str)
            return selection

        answers = [select_data_set]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(AssetInteractiveSelect.__module__, answers),
        ):
            selector = AssetInteractiveSelect(client, "test")
            aggregator = MagicMock(spec=AssetCentricAggregator)
            aggregator.count.return_value = 1000
            selector._aggregator = aggregator

            client.datasets.list.return_value = [
                DataSetResponse(id=1, external_id="ds1", name="DataSet 1", created_time=0, last_updated_time=0),
                DataSetResponse(id=2, external_id="ds2", name="DataSet 2", created_time=0, last_updated_time=0),
            ]
            result = selector.select_data_set()
        assert result == "ds2"

    def test_select_data_sets_allow_empty(self, monkeypatch) -> None:
        def select_data_sets(choices) -> str | None:
            assert len(choices) == 2 + 1  # +1 for "All Data Sets" option
            assert choices[0].title.startswith("All")
            return choices[0].value

        answers = [select_data_sets]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(AssetInteractiveSelect.__module__, answers),
        ):
            selector = AssetInteractiveSelect(client, "test")
            aggregator = MagicMock(spec=AssetCentricAggregator)
            aggregator.count.return_value = 1000
            selector._aggregator = aggregator

            client.datasets.list.return_value = [
                DataSetResponse(id=1, external_id="ds1", name="DataSet 1", created_time=0, last_updated_time=0),
                DataSetResponse(id=2, external_id="ds2", name="DataSet 2", created_time=0, last_updated_time=0),
            ]

            result = selector.select_data_set(allow_empty=True)
        assert result is None

    def test_select_data_sets(self, monkeypatch):
        def select_data_sets(choices) -> str:
            assert len(choices) == 2
            selection = choices[0].value
            assert isinstance(selection, str)
            return selection

        answers = [select_data_sets]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(AssetInteractiveSelect.__module__, answers),
        ):
            selector = AssetInteractiveSelect(client, "test")
            aggregator = MagicMock(spec=AssetCentricAggregator)
            aggregator.count.return_value = 1000
            selector._aggregator = aggregator

            client.datasets.list.return_value = [
                DataSetResponse(id=1, external_id="ds1", name="DataSet 1", created_time=0, last_updated_time=0),
                DataSetResponse(id=2, external_id="ds2", name="DataSet 2", created_time=0, last_updated_time=0),
            ]

            result = selector.select_data_sets()
        assert result == "ds1"

    def test_select_hierarchy(self, monkeypatch):
        def select_hierarchy(choices) -> str:
            assert len(choices) == 2
            selection = choices[0].value
            assert isinstance(selection, str)
            return selection

        answers = [select_hierarchy]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(AssetInteractiveSelect.__module__, answers),
        ):
            selector = AssetInteractiveSelect(client, "test")
            aggregator = MagicMock(spec=AssetCentricAggregator)
            aggregator.count.return_value = 1000
            selector._aggregator = aggregator

            client.assets.list.return_value = [
                AssetResponse(id=1, created_time=0, last_updated_time=0, root_id=1, name="root1", external_id="root1"),
                AssetResponse(id=2, created_time=0, last_updated_time=0, root_id=2, name="root2", external_id="root2"),
            ]

            result = selector.select_hierarchy()
        assert result == "root1"

    def test_select_hierarchy_allow_empty(self, monkeypatch) -> None:
        def select_hierarchy(choices) -> str | None:
            assert len(choices) == 2 + 1
            # +1 for "All Hierarchies" option
            assert choices[0].title.startswith("All")
            return choices[0].value

        answers = [select_hierarchy]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(AssetInteractiveSelect.__module__, answers),
        ):
            selector = AssetInteractiveSelect(client, "test")
            aggregator = MagicMock(spec=AssetCentricAggregator)
            aggregator.count.return_value = 1000
            selector._aggregator = aggregator

            client.assets.list.return_value = [
                AssetResponse(id=1, created_time=0, last_updated_time=0, root_id=1, name="root1", external_id="root1"),
                AssetResponse(id=2, created_time=0, last_updated_time=0, root_id=2, name="root2", external_id="root2"),
            ]

            result = selector.select_hierarchy(allow_empty=True)
        assert result is None

    def test_select_hierarchies(self, monkeypatch):
        def select_hierarchies(choices) -> list[str]:
            assert len(choices) == 2
            return [choices[1].value]

        answers = [select_hierarchies]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(AssetInteractiveSelect.__module__, answers),
        ):
            selector = AssetInteractiveSelect(client, "test")
            aggregator = MagicMock(spec=AssetCentricAggregator)
            aggregator.count.return_value = 1000
            selector._aggregator = aggregator
            client.assets.list.return_value = [
                AssetResponse(id=1, created_time=0, last_updated_time=0, root_id=1, name="root1", external_id="root1"),
                AssetResponse(id=2, created_time=0, last_updated_time=0, root_id=2, name="root2", external_id="root2"),
            ]
            result = selector.select_hierarchies()
        assert result == ["root2"]


class TestRawTableSelect:
    def test_interactive_select_raw_table(self, monkeypatch) -> None:
        def select_database(choices: list[Choice]) -> str:
            assert len(choices) == 3
            return _assert_value_type(choices[2], str)

        def select_tables(choices: list[Choice]) -> list[RawTableId]:
            assert len(choices) == 23
            return [_assert_value_type(choices[i], RawTableId) for i in range(0, 24, 2)]

        answers = [select_database, select_tables]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(RawTableInteractiveSelect.__module__, answers),
        ):
            client.raw.databases.list.return_value = [
                RAWDatabaseResponse(name=f"Database{i}", created_time=1) for i in range(1, 4)
            ]
            client.raw.tables.list.return_value = [
                RAWTableResponse(name=f"Table{i:02d}", created_time=1, db_name="Database3") for i in range(1, 24)
            ]
            selected = RawTableInteractiveSelect(client, "test_operation").select_tables()

        assert selected == [RawTableId(db_name="Database3", name=f"Table{i:02d}") for i in range(1, 24, 2)]


class TestInteractiveCanvasSelect:
    @pytest.mark.parametrize(
        "selected_cdf, answers, expected_selected, expected_options",
        [
            pytest.param({}, ["All Canvases"], [], None, id="No canvases in CDF"),
            pytest.param(
                {"Public1", "Public2", "Private1", "Private2"},
                ["All Canvases"],
                ["Public1", "Public2", "Private1", "Private2"],
                None,
                id="All canvases selected",
            ),
            pytest.param(
                {"Public1", "Public2"},
                ["All public Canvases"],
                ["Public1", "Public2"],
                None,
                id="All public canvases selected",
            ),
            pytest.param(
                {"Public1", "Public2"},
                ["Selected public Canvases", {"Public1"}],
                ["Public1"],
                2,
                id="Selected public canvases",
            ),
            pytest.param(
                {"Public1", "Public2", "Private1", "Private2"},
                ["All by given user", "Marge Simpson (marge)"],
                ["Public2", "Private1"],
                None,
                id="All by given user",
            ),
            pytest.param(
                {"Public1", "Public2", "Private1", "Private2"},
                ["Selected by given user", "Marge Simpson (marge)", {"Public2"}],
                ["Public2"],
                2,
                id="Selected by given user",
            ),
        ],
    )
    def test_interactive_selection(
        self,
        selected_cdf: set[str],
        answers: list,
        expected_selected: list[str],
        expected_options: int | None,
        monkeypatch,
    ) -> None:
        updated_at = datetime.now()
        cdf_canvases = [
            IndustrialCanvasResponse(
                external_id=external_id,
                name=name,
                visibility=visibility,
                created_by=created_by,
                version=1,
                last_updated_time=1,
                created_time=1,
                updated_by="Irrelevant",
                updated_at=updated_at,
            )
            for external_id, name, visibility, created_by in [
                ("Public1", "Canvas 1", "public", "homer"),
                ("Public2", "Canvas 2", "public", "marge"),
                ("Private1", "Private 1", "private", "marge"),
                ("Private2", "Private 2", "private", "homer"),
            ]
        ]
        first_answer_by_choice_title = {c.title: c.value for c in InteractiveCanvasSelect.opening_choices}
        assert len(answers) >= 1, "At least one answer is required to select a canvas"
        assert answers[0] in first_answer_by_choice_title, "Bug in test data. First answer must be a choice title"
        if "user" in answers[0] and len(answers) >= 2:
            user_title = answers[1]

            def select_user(choices: list[Choice]) -> list[IndustrialCanvasResponse]:
                assert len(choices) == 2
                user_choice = next((c for c in choices if c.title == user_title), None)
                assert user_choice is not None, f"Bug in test data. User choice '{user_title}' not found in choices"
                return _assert_value_type(user_choice, list)

            answers[1] = select_user
        answers[0] = first_answer_by_choice_title[answers[0]]

        if expected_options is not None:
            # Last question is which canvases to select.
            last_selection = answers[-1]

            def select_canvases(choices: list[Choice]) -> list[str]:
                assert len(choices) == expected_options, (
                    f"Expected {expected_options} choices, but got {len(choices)} choices: {choices}"
                )
                return [_assert_value_type(choice, str) for choice in choices if choice.value in last_selection]

            answers[-1] = select_canvases

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(InteractiveCanvasSelect.__module__, answers),
        ):
            client.canvas.list.return_value = [canvas for canvas in cdf_canvases if canvas.external_id in selected_cdf]
            client.user_profiles.list.return_value = UserProfileList(
                [
                    UserProfile(user_identifier="homer", display_name="Homer Simpson", last_updated_time=1),
                    UserProfile(user_identifier="marge", display_name="Marge Simpson", last_updated_time=1),
                ]
            )
            selector = InteractiveCanvasSelect(client)
            selected_external_ids = selector.select_external_ids()

        assert selected_external_ids == expected_selected


class TestInteractiveChartSelect:
    @pytest.mark.parametrize(
        "selected_cdf, answers, expected_selected, expected_options",
        [
            pytest.param([], ["All public Charts"], [], None, id="No charts in CDF"),
            pytest.param(
                ["homer1", "homer2", "marge1", "marge2"],
                ["All public Charts"],
                ["homer1", "homer2", "marge1", "marge2"],
                None,
                id="All public charts selected",
            ),
            pytest.param(
                ["homer1", "homer2", "marge1", "marge2"],
                ["Selected public Charts", {"homer1"}],
                ["homer1"],
                4,
                id="Selected public charts",
            ),
            pytest.param(
                ["homer1", "homer2", "marge1", "marge2"],
                ["All owned by given user", "Marge Simpson (marge)"],
                ["marge1", "marge2"],
                None,
                id="All by given user",
            ),
            pytest.param(
                ["homer1", "homer2", "marge1", "marge2"],
                ["Selected owned by given user", "Marge Simpson (marge)", {"marge2"}],
                ["marge2"],
                2,
                id="Selected by given user",
            ),
        ],
    )
    def test_interactive_selection(
        self,
        selected_cdf: list[str],
        answers: list,
        expected_selected: list[str],
        expected_options: int | None,
        monkeypatch,
    ) -> None:
        # Use real Chart and ChartData objects instead of DummyChart
        cdf_charts = [
            ChartResponse(
                external_id=external_id,
                data=ChartData(
                    name=name, version=1, date_from="2025-01-01T00:00:00.000Z", date_to="2025-12-31T23:59:59.999Z"
                ),
                owner_id=owner_id,
                created_time=1,
                last_updated_time=1,
                visibility="PUBLIC",
            )
            for external_id, name, owner_id in [
                ("homer1", "Homer 1", "homer"),
                ("homer2", "Homer 2", "homer"),
                ("marge1", "Marge 1", "marge"),
                ("marge2", "Marge 2", "marge"),
            ]
        ]
        # Map answer titles to opening_choices values
        first_answer_by_choice_title = {c.title: c.value for c in InteractiveChartSelect.opening_choices}
        assert len(answers) >= 1, "At least one answer is required to select a chart"
        assert answers[0] in first_answer_by_choice_title, "Bug in test data. First answer must be a choice title"

        if "user" in answers[0] and len(answers) >= 2:
            user_title = answers[1]

            def select_user(choices: list[Choice]) -> list[ChartResponse]:
                assert len(choices) == 2
                user_choice = next((c for c in choices if c.title == user_title), None)
                assert user_choice is not None, f"Bug in test data. User choice '{user_title}' not found in choices"
                return _assert_value_type(user_choice, list)

            answers[1] = select_user
        answers[0] = first_answer_by_choice_title[answers[0]]
        if expected_options is not None:
            last_selection = answers[-1]

            def select_charts(choices: list[Choice]) -> list[str]:
                assert len(choices) == expected_options, (
                    f"Expected {expected_options} choices, but got {len(choices)} choices: {choices}"
                )
                return [_assert_value_type(choice, str) for choice in choices if choice.value in last_selection]

            answers[-1] = select_charts
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(InteractiveChartSelect.__module__, answers),
        ):
            # Only include charts whose external_id is in selected_cdf
            client.token.verify_acls.return_value = []
            client.charts.list.return_value = [chart for chart in cdf_charts if chart.external_id in selected_cdf]
            client.user_profiles.list.return_value = UserProfileList(
                [
                    UserProfile(user_identifier="homer", display_name="Homer Simpson", last_updated_time=1),
                    UserProfile(user_identifier="marge", display_name="Marge Simpson", last_updated_time=1),
                ]
            )
            selector = InteractiveChartSelect(client)
            selected_external_ids = selector.select_external_ids()
        assert selected_external_ids == expected_selected


def _instance_count(value: float) -> InstanceAggregateResponse:
    return InstanceAggregateResponse(
        items=[
            InstanceAggregateResult(
                instance_type="node",
                aggregates=[InstanceAggregateValue(aggregate="count", property="externalId", value=value)],
            )
        ]
    )


class TestDataModelingInteractiveSelect:
    DEFAULT_SPACE_ARGS: Mapping = dict(
        description="Test Space",
        name="Test Space",
        created_time=1,
        last_updated_time=1,
        is_global=False,
    )
    DEFAULT_VIEW_ARGS: Mapping = dict(
        properties={},
        last_updated_time=1,
        created_time=1,
        description=None,
        name=None,
        filter=None,
        implements=None,
        writable=True,
        queryable=True,
        used_for="node",
        is_global=False,
        mapped_containers=[],
    )

    @pytest.mark.parametrize(
        "multiselect, space, expected",
        [
            pytest.param(False, None, "view2", id="Single view, select space"),
            pytest.param(True, None, {"view1", "view3"}, id="Multiple views, select space"),
            pytest.param(False, "space1", "view3", id="Single view, given space"),
            pytest.param(True, "space1", {"view4"}, id="Multiple views, given space"),
        ],
    )
    def test_select_view(
        self, multiselect: bool, space: str | None, expected: str | set[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        assert (multiselect and isinstance(expected, set)) or (not multiselect and isinstance(expected, str)), (
            "Test data error: expected type does not match multiselect mode"
        )
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
        ]
        views = [
            ViewResponse(space="space1", external_id="view1", version="1", **self.DEFAULT_VIEW_ARGS),
            ViewResponse(space="space1", external_id="view2", version="1", **self.DEFAULT_VIEW_ARGS),
            ViewResponse(space="space1", external_id="view3", version="1", **self.DEFAULT_VIEW_ARGS),
            ViewResponse(space="space1", external_id="view4", version="1", **self.DEFAULT_VIEW_ARGS),
        ]
        space_stats = [_space_stats(space.space, 0, 1, 0, 0, 0, 0, 0) for space in spaces]
        answers: list[Any] = []
        if space is None:
            answers.append(spaces[0])
        if multiselect:
            answers.append([view for view in views if view.external_id in expected])
        else:
            answers.append(next(view for view in views if view.external_id == expected))

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            if space is None:
                client.spaces.list.return_value = spaces
            client.views.list.return_value = views
            client.statistics.spaces.list.return_value = space_stats

            selector = DataModelingSelect(client, "test_operation")
            selected_view = selector.select_view(multiselect=multiselect, filter=ViewSelectFilter(schema_space=space))
        if multiselect:
            assert isinstance(selected_view, list)
            assert {view.external_id for view in selected_view} == expected
        else:
            assert isinstance(selected_view, ViewResponse)
            assert selected_view.external_id == expected

    def test_select_view_mapped_container(self, monkeypatch: pytest.MonkeyPatch) -> None:
        space = SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS)
        mapped_container = ContainerId(space="space1", external_id="container1")
        default_view_args = dict(self.DEFAULT_VIEW_ARGS)
        default_view_args["properties"] = {
            "name": ViewCorePropertyResponse(
                container=mapped_container,
                container_property_identifier="name",
                type=TextProperty(),
                nullable=True,
                immutable=False,
                auto_increment=False,
                constraint_state=ConstraintOrIndexState(),
            )
        }
        default_view_args["mapped_containers"] = [mapped_container]
        views = [
            ViewResponse(space="space1", external_id="view1", version="1", **self.DEFAULT_VIEW_ARGS),
            ViewResponse(space="space1", external_id="view2", version="1", **default_view_args),
        ]
        space_stats = [_space_stats(space.space, 0, 1, 0, 0, 0, 0, 0)]

        def select_view(choices: list[Choice]) -> ViewResponse:
            assert len(choices) == 1, "Expected one view to be filtered out."
            return _assert_value_type(choices[0], ViewResponse)

        answers = [space, select_view]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            client.spaces.list.return_value = [space]
            client.statistics.spaces.list.return_value = space_stats
            client.views.list.return_value = views
            selector = DataModelingSelect(client, "test_operation")
            selected_view = selector.select_view(filter=ViewSelectFilter(mapped_container=mapped_container))

        assert selected_view.external_id == "view2"

    def test_select_no_schema_space_found(self, monkeypatch) -> None:
        space = SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS)
        space_stats = [_space_stats(space.space, 0, 0, 0, 0, 0, 0, 0)]
        answers = [space]  # Direct string answer
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            client.spaces.list.return_value = [space]
            client.statistics.spaces.list.return_value = space_stats
            client.views.list.return_value = []
            selector = DataModelingSelect(client, "test_operation")
            with pytest.raises(ToolkitMissingResourceError) as exc_info:
                selector.select_view()
            assert str(exc_info.value) == "No spaces with schema (containers, views, or data models) found."

    @pytest.mark.parametrize(
        "answer, view_used_for, expected_choice_count",
        [
            pytest.param("node", "all", 2, id="View used for all selecting node"),
            pytest.param("edge", None, 2, id="Selecting instance type without view"),
            pytest.param("node", "node", 1, id="Node-only view still prompts"),
            pytest.param("edge", "edge", 1, id="Edge-only view still prompts"),
        ],
    )
    def test_select_instance_type(
        self,
        answer: str,
        view_used_for: Literal["node", "edge", "all"] | None,
        expected_choice_count: int,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def select_type(choices: list[Choice]) -> str:
            assert len(choices) == expected_choice_count
            return answer

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, [select_type]),
        ):
            selector = DataModelingSelect(client, "test_operation")
            instance_type = selector.select_instance_type(view_used_for)

        assert instance_type == answer

    def test_select_single_schema_space(self, monkeypatch) -> None:
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
        ]
        stats = [_space_stats(space.space, 0, 1, 0, 0, 0, 0, 0) for space in spaces]
        answers = [spaces[1]]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            client.spaces.list.return_value = spaces
            client.statistics.spaces.list.return_value = stats
            selector = DataModelingSelect(client, "test_operation")
            selected_space = selector.select_schema_space(include_global=True)

        assert selected_space.space == "space2"

    def test_select_instance_spaces_one_space_with_instances(self, monkeypatch) -> None:
        def mock_aggregate(view_id: ViewId, **kwargs: object) -> InstanceAggregateResponse:
            filter_ = kwargs["filter"]
            space = filter_["equals"]["value"] if isinstance(filter_, dict) else None
            return _instance_count(5 if space == "space1" else 0)

        def select_space(choices: list[Choice]) -> list[str]:
            assert len(choices) == 1
            return [_assert_value_type(choices[0], str)]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, [select_space]),
        ):
            client.spaces.list.return_value = [
                SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
                SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
            ]
            client.instances.aggregate.side_effect = mock_aggregate
            client.statistics.retrieve.return_value = MagicMock(concurrent_read_limit=2)

            selector = DataModelingSelect(client, "test_operation")
            selected_spaces = selector.select_instance_space(
                True, ViewId(space="space1", external_id="view1", version="1"), "node"
            )

        assert selected_spaces == ["space1"]

    def test_select_instance_spaces_multiple_spaces(self, monkeypatch) -> None:
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space3", **self.DEFAULT_SPACE_ARGS),
        ]

        def select_space(choices: list[Choice]) -> list[str]:
            assert len(choices) == 3
            return [_assert_value_type(choices[0], str), _assert_value_type(choices[2], str)]

        answers = [select_space]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            client.spaces.list.return_value = spaces
            client.instances.aggregate.return_value = _instance_count(5)
            client.statistics.retrieve.return_value = MagicMock(concurrent_read_limit=6)

            selector = DataModelingSelect(client, "test_operation")
            selected_spaces = selector.select_instance_space(
                True, ViewId(space="space1", external_id="view1", version="1"), "node"
            )

        assert selected_spaces == ["space1", "space3"]

    def test_select_instance_spaces_no_instances(self, monkeypatch) -> None:
        with monkeypatch_toolkit_client() as client:
            client.spaces.list.return_value = [
                SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
                SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
            ]
            client.instances.aggregate.return_value = _instance_count(0)
            client.statistics.retrieve.return_value = MagicMock(concurrent_read_limit=2)

            selector = DataModelingSelect(client, "test_operation")
            with pytest.raises(ToolkitMissingResourceError) as exc_info:
                selector.select_instance_space(True, ViewId(space="space1", external_id="view1", version="1"), "node")

            assert "No instances found in any space for the view" in str(exc_info.value)
            assert "with instance type 'node'" in str(exc_info.value)

    def test_select_space_type(self, monkeypatch) -> None:
        answers = ["schema"]  # Direct string answer
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            selector = DataModelingSelect(client, "test_operation")
            space_type = selector.select_space_type()

        assert space_type == "schema"

    def test_select_empty_spaces(self, monkeypatch) -> None:
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space3", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space4", **self.DEFAULT_SPACE_ARGS),
        ]

        # Set up space statistics to make spaces 1 and 3 empty
        space_stats = [
            _space_stats("space1", 0, 0, 0, 0, 0, 0, 0),  # Empty space
            _space_stats("space2", 5, 2, 1, 0, 0, 0, 0),  # Non-empty space
            _space_stats("space3", 0, 0, 0, 0, 0, 0, 0),  # Empty space
            _space_stats("space4", 0, 0, 0, 0, 0, 0, 0, records_only_containers=1),  # Only records container
        ]

        def select_spaces(choices: list[Choice]) -> list[str]:
            assert len(choices) == 2  # Only the empty spaces should be presented
            return [_assert_value_type(choices[1], str)]  # Select space3

        answers = [select_spaces]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            client.spaces.list.return_value = spaces
            client.statistics.spaces.list.return_value = space_stats

            selector = DataModelingSelect(client, "test_operation")
            selected_spaces = selector.select_empty_spaces()

        assert selected_spaces == ["space3"]

    def test_select_empty_spaces_single_space(self, monkeypatch) -> None:
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
        ]

        # Only space1 is empty
        space_stats = [
            _space_stats("space1", 0, 0, 0, 0, 0, 0, 0),  # Empty space
            _space_stats("space2", 5, 2, 1, 0, 0, 0, 0),  # Non-empty space
        ]

        def select_space(choices: list[Choice]) -> list[str]:
            assert len(choices) == 1
            return [_assert_value_type(choices[0], str)]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, [select_space]),
        ):
            client.spaces.list.return_value = spaces
            client.statistics.spaces.list.return_value = space_stats

            selector = DataModelingSelect(client, "test_operation")
            selected_spaces = selector.select_empty_spaces()

        assert selected_spaces == ["space1"]

    def test_select_empty_spaces_no_spaces(self, monkeypatch) -> None:
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
        ]

        # No empty spaces
        space_stats = [
            _space_stats("space1", 5, 0, 0, 0, 0, 0, 0),
            _space_stats("space2", 0, 2, 1, 0, 0, 0, 0),
        ]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, []),
        ):
            client.spaces.list.return_value = spaces
            client.statistics.spaces.list.return_value = space_stats

            selector = DataModelingSelect(client, "test_operation")
            with pytest.raises(ToolkitMissingResourceError) as exc_info:
                selector.select_empty_spaces()

            assert str(exc_info.value) == "No empty spaces found."

    def test_select_instance_spaces(self, monkeypatch) -> None:
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space3", **self.DEFAULT_SPACE_ARGS),
        ]

        # Set up space statistics with different instance counts
        space_stats = [
            _space_stats("space1", 0, 0, 0, 0, 0, 10, 0),  # 10 nodes
            _space_stats("space2", 0, 0, 0, 0, 0, 0, 0),  # No instances
            _space_stats("space3", 0, 0, 0, 5, 0, 5, 0),  # 5 nodes, 5 edges
        ]

        def select_spaces(choices: list[Choice]) -> list[str]:
            assert len(choices) == 2  # Only spaces with instances should be presented
            return [_assert_value_type(choices[1], str)]  # Select space3

        answers = [select_spaces]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            client.spaces.list.return_value = spaces
            client.statistics.spaces.list.return_value = space_stats

            selector = DataModelingSelect(client, "test_operation")
            selected_spaces = selector.select_instance_space()

        assert selected_spaces == ["space3"]

    def test_select_instance_spaces_without_view_or_instance_type_single_space(self, monkeypatch) -> None:
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
        ]

        # Only space1 has instances
        space_stats = [
            _space_stats("space1", 0, 0, 0, 5, 0, 2, 0),  # Has instances
            _space_stats("space2", 0, 0, 0, 0, 0, 0, 0),  # No instances
        ]

        def select_space(choices: list[Choice]) -> list[str]:
            assert len(choices) == 1
            return [_assert_value_type(choices[0], str)]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, [select_space]),
        ):
            client.spaces.list.return_value = spaces
            client.statistics.spaces.list.return_value = space_stats

            selector = DataModelingSelect(client, "test_operation")
            selected_spaces = selector.select_instance_space()

        assert selected_spaces == ["space1"]

    def test_select_instance_spaces_without_view_or_instance_type_no_instances(self, monkeypatch) -> None:
        spaces = [
            SpaceResponse(space="space1", **self.DEFAULT_SPACE_ARGS),
            SpaceResponse(space="space2", **self.DEFAULT_SPACE_ARGS),
        ]

        # No spaces have instances
        space_stats = [
            _space_stats("space1", 0, 0, 1, 0, 0, 0, 0),  # Only has containers
            _space_stats("space2", 0, 2, 0, 0, 0, 0, 0),  # Only has views
        ]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, []),
        ):
            client.spaces.list.return_value = spaces
            client.statistics.spaces.list.return_value = space_stats

            selector = DataModelingSelect(client, "test_operation")
            with pytest.raises(ToolkitMissingResourceError) as exc_info:
                selector.select_instance_space()

            assert "No instances found in any space" in str(exc_info.value)

    def test_select_data_model(self, monkeypatch: pytest.MonkeyPatch) -> None:
        data_models = [
            DataModelResponse(
                space="space1",
                external_id="model1",
                version="1",
                name="Model One",
                created_time=1,
                last_updated_time=1,
                is_global=False,
            ),
            DataModelResponse(
                space="space1",
                external_id="model2",
                version="2",
                name="Model Two",
                created_time=1,
                last_updated_time=1,
                is_global=False,
            ),
        ]
        answers = [data_models[1]]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, answers),
        ):
            client.data_models.list.return_value = data_models

            selector = DataModelingSelect(client, "test_operation")
            selected_model = selector.select_data_model()

        assert selected_model.external_id == "model2"
        assert selected_model.version == "2"

    def test_select_data_model_no_models_found(self, monkeypatch: pytest.MonkeyPatch) -> None:
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataModelingSelect.__module__, []),
        ):
            client.data_models.list.return_value = []

            selector = DataModelingSelect(client, "test_operation")
            with pytest.raises(ToolkitMissingResourceError) as exc_info:
                selector.select_data_model()

            assert "No data models found" in str(exc_info.value)


class TestResourceViewMappingInteractiveSelect:
    def test_interactive_select_resource_view_mapping(self, monkeypatch) -> None:
        def select_resource_view_mapping(choices: list[Choice]) -> ResourceViewMappingResponse:
            assert len(choices) == 2
            selection = _assert_value_type(choices[1], ResourceViewMappingResponse)
            return selection

        answers = [select_resource_view_mapping]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(ResourceViewMappingInteractiveSelect.__module__, answers),
        ):
            selector = ResourceViewMappingInteractiveSelect(client, "test_operation")
            client.migration.resource_view_mapping.list.return_value = [
                ResourceViewMappingResponse(
                    external_id="mapping1",
                    resource_type="asset",
                    view_id=ViewId(space="space1", external_id="view1", version="1"),
                    property_mapping={},
                    last_updated_time=1,
                    created_time=0,
                    version=1,
                ),
                ResourceViewMappingResponse(
                    external_id="mapping2",
                    resource_type="asset",
                    view_id=ViewId(space="space2", external_id="view2", version="1"),
                    property_mapping={},
                    last_updated_time=1,
                    created_time=0,
                    version=1,
                ),
            ]

            result = selector.select_resource_view_mapping("asset")
        assert result.external_id == "mapping2"


class TestThreeDInteractiveSelect:
    def test_interactive_select_3d_models(self, monkeypatch) -> None:
        def select_3d_models(choices: list[Choice]) -> list[ThreeDModelClassicResponse]:
            assert len(choices) == 2
            return [_assert_value_type(choices[1], ThreeDModelClassicResponse)]

        answers = ["dm", None, select_3d_models]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(ThreeDInteractiveSelect.__module__, answers),
        ):
            selector = ThreeDInteractiveSelect(client, "test_operation")
            client.three_d.models_classic.list.return_value = [
                ThreeDModelClassicResponse(
                    name=f"Model {i}", id=i, created_time=1, space="default" if i % 2 == 0 else None
                )
                for i in range(3)
            ]

            result = selector.select_three_d_models()
        assert len(result) == 1
        assert result[0].name == "Model 2"

    def test_select_both_published_and_unpublished(self) -> None:
        def select_both(choices: list[Choice]) -> Any:
            return next(c for c in choices if c.title == "Both published and unpublished models").value

        answers = ["classic", select_both, lambda choices: [choices[0].value]]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(ThreeDInteractiveSelect.__module__, answers),
        ):
            client.three_d.models_classic.list.return_value = [
                ThreeDModelClassicResponse(name="CAD", id=1, created_time=1)
            ]
            ThreeDInteractiveSelect(client, "migrate").select_three_d_models()

        assert client.three_d.models_classic.list.call_args.kwargs["published"] is None


class TestImage360CollectionInteractiveSelect:
    def test_select_collections(self, monkeypatch) -> None:
        def select(choices: list[Choice]) -> list[Any]:
            assert len(choices) == 2
            return [choices[0].value]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(Image360CollectionInteractiveSelect.__module__, [select]),
        ):
            client.instances.list.return_value = [
                NodeResponse(
                    space="my_space",
                    external_id=f"collection_{i}",
                    created_time=1,
                    last_updated_time=1,
                    version=1,
                    properties={LEGACY_IMAGE360_COLLECTION_SOURCE_VIEW: {"label": f"Collection {i}"}},
                )
                for i in range(2)
            ]
            result = Image360CollectionInteractiveSelect(client, "migrate").select_collections()

        assert result == [NodeId(space="my_space", external_id="collection_0")]


class TestAPMConfigInteractiveSelect:
    def test_interactive_select_apm_configs(self, monkeypatch) -> None:
        def select_apm_configs(choices: list[Choice]) -> list[APMConfigResponse]:
            assert len(choices) == 3
            return [_assert_value_type(choices[1], APMConfigResponse)]

        answers = [select_apm_configs]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(APMConfigInteractiveSelect.__module__, answers),
        ):
            selector = APMConfigInteractiveSelect(client, "test_operation")
            client.infield.apm_config.list.return_value = [
                APMConfigResponse(
                    external_id=f"config_{i}",
                    name=f"Config {i}",
                    space="APM_Config",
                    version=1,
                    last_updated_time=1,
                    created_time=1,
                )
                for i in range(3)
            ]

            result = selector.select_apm_configs()
        assert len(result) == 1
        assert result[0].external_id == "config_1"

    def test_interactive_select_single_apm_config(self, monkeypatch) -> None:
        def select_apm_config(choices: list[Choice]) -> APMConfigResponse:
            assert len(choices) == 2
            return _assert_value_type(choices[0], APMConfigResponse)

        answers = [select_apm_config]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(APMConfigInteractiveSelect.__module__, answers),
        ):
            selector = APMConfigInteractiveSelect(client, "test_operation")
            client.infield.apm_config.list.return_value = [
                APMConfigResponse(
                    external_id=f"config_{i}",
                    name=f"Config {i}",
                    space="APM_Config",
                    version=1,
                    last_updated_time=1,
                    created_time=1,
                )
                for i in range(2)
            ]

            result = selector.select_apm_config()
        assert result.external_id == "config_0"

    def test_interactive_select_apm_configs_no_configs(self, monkeypatch) -> None:
        with monkeypatch_toolkit_client() as client:
            selector = APMConfigInteractiveSelect(client, "test_operation")
            client.infield.apm_config.list.return_value = []

            with pytest.raises(ToolkitMissingResourceError) as exc_info:
                selector.select_apm_configs()

            assert str(exc_info.value) == "No APM configs found."

    def test_interactive_select_apm_config_no_configs(self, monkeypatch) -> None:
        with monkeypatch_toolkit_client() as client:
            selector = APMConfigInteractiveSelect(client, "test_operation")
            client.infield.apm_config.list.return_value = []

            with pytest.raises(ToolkitMissingResourceError) as exc_info:
                selector.select_apm_config()

            assert str(exc_info.value) == "No APM configs found."

    def test_interactive_select_apm_configs_with_no_name(self, monkeypatch) -> None:
        def select_apm_configs(choices: list[Choice]) -> list[APMConfigResponse]:
            # Check that configs without names are displayed correctly
            assert len(choices) == 2
            assert choices[0].title == "(config_0)"  # No name
            assert choices[1].title == "Config 1 (config_1)"  # Has name
            return [_assert_value_type(choices[0], APMConfigResponse)]

        answers = [select_apm_configs]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(APMConfigInteractiveSelect.__module__, answers),
        ):
            selector = APMConfigInteractiveSelect(client, "test_operation")
            client.infield.apm_config.list.return_value = [
                APMConfigResponse(
                    external_id="config_0",
                    name=None,  # No name
                    space="APM_Config",
                    version=1,
                    last_updated_time=1,
                    created_time=1,
                ),
                APMConfigResponse(
                    external_id="config_1",
                    name="Config 1",
                    space="APM_Config",
                    version=1,
                    last_updated_time=1,
                    created_time=1,
                ),
            ]

            result = selector.select_apm_configs()
        assert len(result) == 1
        assert result[0].external_id == "config_0"


class TestDocumentsInteractiveSelect:
    @staticmethod
    def _sample_documents() -> list[DocumentResponse]:
        return [
            DocumentResponse(
                id=1,
                created_time=0,
                mime_type="application/pdf",
                source_file=DocumentSourceFile(name="one.pdf"),
            ),
            DocumentResponse(
                id=2,
                created_time=0,
                mime_type="text/plain",
                source_file=DocumentSourceFile(name="two.txt"),
            ),
        ]

    def test_select_documents_finished(self, monkeypatch) -> None:
        docs = self._sample_documents()
        answers = ["finished"]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DocumentsInteractiveSelect.__module__, answers),
        ):
            client.documents.unique.return_value = []
            client.documents.count.return_value = 3
            client.documents.list.return_value = docs

            selector = DocumentsInteractiveSelect(client)
            result = selector.select_documents()

        client.documents.list.assert_called_once_with(filter=None, limit=100)
        assert isinstance(result, SelectedDocuments)
        assert result.documents == docs

    def test_select_documents_abort(self, monkeypatch) -> None:
        answers = ["abort"]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DocumentsInteractiveSelect.__module__, answers),
        ):
            client.documents.unique.return_value = []
            client.documents.count.return_value = 1
            selector = DocumentsInteractiveSelect(client)

            with pytest.raises(ToolkitValueError, match=r"Aborted document selection."):
                _ = selector.select_documents()

    def test_select_documents_by_name(self, monkeypatch) -> None:
        docs = self._sample_documents()

        def pick_documents(choices: list[Choice]) -> list[DocumentResponse]:
            assert len(choices) == 2
            return [_assert_value_type(choices[0], DocumentResponse)]

        answers = ["name", pick_documents]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DocumentsInteractiveSelect.__module__, answers),
        ):
            client.documents.unique.return_value = []
            client.documents.count.return_value = 2
            client.documents.list.return_value = docs

            selector = DocumentsInteractiveSelect(client)
            result = selector.select_documents()

        client.documents.list.assert_called_once_with(filter=None, limit=100)
        assert isinstance(result, SelectedDocuments)
        assert result.documents == [docs[0]]

    def test_select_documents_filter_single_bucket_then_finished(self, monkeypatch) -> None:
        docs = self._sample_documents()

        def pick_mime_type(choices: list[Choice]) -> tuple[str, ...]:
            mime_choice = next(c for c in choices if c.value == ("mimeType",))
            return _assert_value_type(mime_choice, tuple)

        def pick_value(choices: list[Choice]) -> list[str]:
            assert len(choices) == 1
            return [_assert_value_type(choices[0], str)]

        answers = ["filter-document-properties", pick_mime_type, pick_value, "finished"]

        def unique_side_effect(
            property: tuple[str, ...] | tuple[str, str] | tuple[str, str, str],
            **_: Any,
        ) -> list[DocumentUniqueBucket]:
            if property == ("sourceFile", "metadata"):
                return []
            if property == ("mimeType",):
                return [DocumentUniqueBucket(count=4, values=["application/pdf"])]
            raise AssertionError(f"unexpected unique property: {property!r}")

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DocumentsInteractiveSelect.__module__, answers),
        ):
            client.documents.unique.side_effect = unique_side_effect
            client.documents.count.return_value = 10
            client.documents.list.return_value = docs

            selector = DocumentsInteractiveSelect(client)
            result = selector.select_documents()

        expected_filter = {
            "and": [{"in": {"property": ["mimeType"], "values": ["application/pdf"]}}],
        }
        client.documents.list.assert_called_once_with(filter=expected_filter, limit=100)
        assert isinstance(result, SelectedDocuments)
        assert result.documents == docs

    def test_select_documents_is_cognite_file_applies_exists_filter(self, monkeypatch) -> None:
        docs = self._sample_documents()
        answers = ["is-cognite-file", "finished"]
        cognite_file_filter = {
            "and": [{"exists": {"property": ["instanceId", "space"]}}],
        }
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DocumentsInteractiveSelect.__module__, answers),
        ):
            client.documents.unique.return_value = []
            client.documents.count.return_value = 5
            client.documents.list.return_value = docs

            selector = DocumentsInteractiveSelect(client)
            result = selector.select_documents()

        assert client.documents.count.call_args_list[0].kwargs.get("filter") is None
        assert client.documents.count.call_args_list[-1].kwargs.get("filter") == cognite_file_filter
        client.documents.list.assert_called_once_with(filter=cognite_file_filter, limit=100)
        assert selector.status.is_cognite_file is True
        assert result.documents == docs

    def test_select_documents_is_cognite_file_reverts_when_zero(self, monkeypatch) -> None:
        answers = ["is-cognite-file", "abort"]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DocumentsInteractiveSelect.__module__, answers),
        ):
            client.documents.unique.return_value = []
            client.documents.count.side_effect = [3520, 0, 3520]

            selector = DocumentsInteractiveSelect(client)
            with pytest.raises(ToolkitValueError, match=r"Aborted document selection."):
                selector.select_documents()

        assert selector.status.is_cognite_file is False

    def test_select_documents_search_then_finished(self, monkeypatch) -> None:
        docs = self._sample_documents()
        answers = ["search", "turbine", "finished"]
        search_page = PagedResponse[DocumentSearchHit](
            items=[DocumentSearchHit(item=d) for d in docs],
        )
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DocumentsInteractiveSelect.__module__, answers),
        ):
            client.documents.unique.return_value = []
            client.documents.count.return_value = 2
            client.documents.search.return_value = search_page

            selector = DocumentsInteractiveSelect(client)
            result = selector.select_documents()

        client.documents.search.assert_called_once_with(query="turbine", filter=None, limit=100)
        client.documents.list.assert_not_called()
        assert isinstance(result, SelectedDocuments)
        assert result.documents == docs
