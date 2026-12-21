import io
import json
import zipfile
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from _pytest.monkeypatch import MonkeyPatch
from cognite.client import data_modeling as dm
from cognite.client.data_classes.data_modeling.statistics import SpaceStatistics
from rich.console import Console

from cognite_toolkit._cdf_tk.client.identifiers import ExternalId, WorkflowVersionId
from cognite_toolkit._cdf_tk.client.request_classes.filters import WorkflowFilter
from cognite_toolkit._cdf_tk.client.resource_classes.agent import AgentResponse, AskDocument
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    DataModelResponse,
    SpaceResponse,
    ViewId,
    ViewNoVersionId,
)
from cognite_toolkit._cdf_tk.client.resource_classes.dataset import DataSetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.externaldata import (
    OneLakeCredentialsRead,
    OneLakeExternalDataSourceResponse,
    OneLakeLocationDescription,
    OneLakeSettingsRead,
)
from cognite_toolkit._cdf_tk.client.resource_classes.extraction_pipeline import ExtractionPipelineResponse
from cognite_toolkit._cdf_tk.client.resource_classes.filemetadata import DownloadResponse, FileMetadataResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function import FunctionResponse, FunctionsActivation
from cognite_toolkit._cdf_tk.client.resource_classes.group import GroupResponse
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_destination import (
    HostedExtractorDestinationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_job import (
    CustomFormat,
    HostedExtractorJobResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_mapping import (
    HostedExtractorMappingResponse,
    JSONInput,
    Mapping,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_source import MQTTSourceResponse
from cognite_toolkit._cdf_tk.client.resource_classes.location_filter import LocationFilterResponse
from cognite_toolkit._cdf_tk.client.resource_classes.resource_view_mapping import ResourceViewMappingResponse
from cognite_toolkit._cdf_tk.client.resource_classes.sap_writeback import (
    SAPEndpointResponse,
    SAPInstanceResponse,
    SchemaMappingResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.search_config import SearchConfigResponse
from cognite_toolkit._cdf_tk.client.resource_classes.streamlit_ import StreamlitResponse
from cognite_toolkit._cdf_tk.client.resource_classes.transformation import TransformationResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow import WorkflowResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_version import (
    WorkflowDefinition,
    WorkflowVersionResponse,
)
from cognite_toolkit._cdf_tk.client.testing import ToolkitClientMock, monkeypatch_toolkit_client
from cognite_toolkit._cdf_tk.commands.dump_resource import (
    AgentFinder,
    DataModelFinder,
    DataSetFinder,
    DumpResourceCommand,
    ExtractionPipelineFinder,
    FunctionFinder,
    GroupFinder,
    HostedExtractorFinder,
    LocationFilterFinder,
    ResourceViewMappingFinder,
    SAPWritebackFinder,
    SearchConfigFinder,
    SpaceFinder,
    StreamlitFinder,
    TransformationFinder,
    WorkflowFinder,
)
from cognite_toolkit._cdf_tk.resource_ios import (
    AgentIO,
    DataSetsIO,
    ExternalDataSourceIO,
    ExtractionPipelineIO,
    FunctionIO,
    GroupAllScopedIO,
    HostedExtractorDestinationIO,
    HostedExtractorJobIO,
    HostedExtractorMappingIO,
    HostedExtractorSourceIO,
    LocationFilterIO,
    ResourceViewMappingIO,
    SAPEndpointIO,
    SAPInstanceIO,
    SchemaMappingIO,
    SearchConfigIO,
    SpaceIO,
    StreamlitIO,
    TransformationIO,
)
from cognite_toolkit._cdf_tk.utils import read_yaml_file
from tests.test_unit.approval_client import ApprovalToolkitClient
from tests.test_unit.utils import MockQuestionary


def _onelake_transformation_and_source() -> tuple[TransformationResponse, OneLakeExternalDataSourceResponse]:
    transformation = TransformationResponse(
        id=1,
        external_id="transformationA",
        name="OneLake transformation",
        ignore_null_fields=True,
        created_time=1,
        last_updated_time=1,
        query="select * from ext_onelake('fabric-prod', 'assets')",
        is_public=True,
        conflict_mode="upsert",
        destination={"type": "assets"},
        owner="test",
        owner_is_current_user=True,
        has_source_oidc_credentials=False,
        has_destination_oidc_credentials=False,
    )
    external_source = OneLakeExternalDataSourceResponse(
        external_id="fabric-prod",
        created_time=1,
        last_updated_time=1,
        settings=OneLakeSettingsRead(
            credentials=OneLakeCredentialsRead(client_id="id", tenant_id="tenant"),
            location_description=OneLakeLocationDescription(
                workspace_id="workspace-guid",
                container_id="lakehouse-guid",
            ),
        ),
    )
    return transformation, external_source


@pytest.fixture()
def three_transformations() -> list[TransformationResponse]:
    return [
        TransformationResponse(
            id=1,
            external_id="transformationA",
            name="My First Transformation",
            ignore_null_fields=True,
            created_time=1,
            last_updated_time=1,
            query="",
            is_public=True,
            conflict_mode="upsert",
            destination={"type": "assets"},
            owner="test",
            owner_is_current_user=True,
            has_source_oidc_credentials=False,
            has_destination_oidc_credentials=False,
        ),
        TransformationResponse(
            id=2,
            external_id="transformationB",
            name="My Second Transformation",
            ignore_null_fields=True,
            created_time=1,
            last_updated_time=1,
            query="",
            is_public=True,
            conflict_mode="upsert",
            destination={"type": "assets"},
            owner="test",
            owner_is_current_user=True,
            has_source_oidc_credentials=False,
            has_destination_oidc_credentials=False,
        ),
        TransformationResponse(
            id=3,
            external_id="transformationC",
            name="My Third Transformation",
            ignore_null_fields=True,
            created_time=1,
            last_updated_time=1,
            query="",
            is_public=True,
            conflict_mode="upsert",
            destination={"type": "assets"},
            owner="test",
            owner_is_current_user=True,
            has_source_oidc_credentials=False,
            has_destination_oidc_credentials=False,
        ),
    ]


class TestTransformationFinder:
    def test_select_transformations(
        self, three_transformations: list[TransformationResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_transformations(choices) -> list[str]:
            assert len(choices) == len(three_transformations)
            return [choices[1].value, choices[2].value]

        answers = [select_transformations]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(TransformationFinder.__module__, answers),
        ):
            client.transformations.list.return_value = three_transformations
            finder = TransformationFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("transformationB", "transformationC")


class TestDumpTransformations:
    def test_dump_transformations(self, three_transformations: list[TransformationResponse], tmp_path: Path) -> None:
        with monkeypatch_toolkit_client() as client:
            client.transformations.retrieve.return_value = three_transformations[1:]
            client.transformations.schedules.retrieve.return_value = []

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                TransformationFinder(client, ("transformationB", "transformationC")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = TransformationIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 2
        items = [read_yaml_file(filepath) for filepath in filepaths]
        assert items == [loader.dump_resource(t) for t in three_transformations[1:]]

    def test_dump_transformations_with_ext_onelake_sources(self) -> None:
        transformation, external_source = _onelake_transformation_and_source()
        with monkeypatch_toolkit_client() as client:
            finder = TransformationFinder(client, ("transformationA",))
            client.transformations.retrieve.return_value = [transformation]
            client.transformations.schedules.retrieve.return_value = []
            client.transformations.external_data_sources.retrieve.return_value = [external_source]

            batches = list(finder)

        _, external_data_list, loader, _ = batches[2]
        assert isinstance(loader, ExternalDataSourceIO)
        assert external_data_list == [external_source]


@pytest.fixture()
def three_workflows() -> list[WorkflowResponse]:
    return [
        WorkflowResponse(external_id="workflowA", created_time=1, last_updated_time=1),
        WorkflowResponse(external_id="workflowB", created_time=1, last_updated_time=1),
        WorkflowResponse(external_id="workflowC", created_time=1, last_updated_time=1),
    ]


def _workflow_version(workflow_external_id: str, version: str) -> WorkflowVersionResponse:
    return WorkflowVersionResponse(
        workflow_external_id=workflow_external_id,
        version=version,
        workflow_definition=WorkflowDefinition(tasks=[]),
        created_time=1,
        last_updated_time=1,
    )


def _iterate_versions_by_filter(
    versions: list[WorkflowVersionResponse],
) -> Callable[..., list[list[WorkflowVersionResponse]]]:
    def iterate(filter: WorkflowFilter, limit: int | None = None) -> list[list[WorkflowVersionResponse]]:
        workflow_ids = {item.external_id for item in filter.workflow_filters or []}
        return [[version for version in versions if version.workflow_external_id in workflow_ids]]

    return iterate


class TestWorkflowFinder:
    def test_select_workflows(self, three_workflows: list[WorkflowResponse], monkeypatch: MonkeyPatch) -> None:
        def select_workflows(choices) -> list[str]:
            assert len(choices) == len(three_workflows)
            return [choices[1].value, choices[2].value]

        answers = [select_workflows]
        versions = [
            _workflow_version("workflowA", "v1"),
            _workflow_version("workflowB", "v1"),
            _workflow_version("workflowC", "v1"),
        ]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(WorkflowFinder.__module__, answers),
        ):
            client.workflows.list.return_value = three_workflows
            client.workflows.versions.iterate.side_effect = _iterate_versions_by_filter(versions)
            finder = WorkflowFinder(client, None)
            selected = finder._interactive_select()

        assert selected == (
            WorkflowVersionId(workflow_external_id="workflowB", version="v1"),
            WorkflowVersionId(workflow_external_id="workflowC", version="v1"),
        )

    def test_select_workflow_multiple_versions(
        self, three_workflows: list[WorkflowResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_workflows(choices) -> list[str]:
            return [choices[0].value]

        def select_versions(choices) -> list[WorkflowVersionId]:
            assert len(choices) == 2
            return [choices[1].value]

        answers = [select_workflows, select_versions]
        versions = [_workflow_version("workflowA", "v1"), _workflow_version("workflowA", "v2")]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(WorkflowFinder.__module__, answers),
        ):
            client.workflows.list.return_value = three_workflows
            client.workflows.versions.iterate.side_effect = _iterate_versions_by_filter(versions)
            finder = WorkflowFinder(client, None)
            selected = finder._interactive_select()

        assert selected == (WorkflowVersionId(workflow_external_id="workflowA", version="v2"),)


def _data_model(space: str, external_id: str, name: str | None = None) -> DataModelResponse:
    return DataModelResponse(
        space=space,
        external_id=external_id,
        version="v1",
        is_global=False,
        last_updated_time=1,
        created_time=1,
        description=None,
        name=name,
        views=[],
    )


class TestDataModelFinder:
    def test_select_multiple_data_models(self, monkeypatch: MonkeyPatch) -> None:
        models = [
            _data_model("my_space", "first_model", name="First"),
            _data_model("other_space", "second_model"),
        ]
        captured: dict[str, object] = {}

        def checkbox(*_args: object, **kwargs: object) -> MagicMock:
            captured.update(kwargs)
            question = MagicMock()
            question.unsafe_ask.return_value = [model.as_id() for model in models]
            return question

        monkeypatch.setattr(f"{DataModelFinder.__module__}.questionary.checkbox", checkbox)
        with monkeypatch_toolkit_client() as client:
            client.data_models.list.return_value = models
            finder = DataModelFinder(client, None)
            result = finder._interactive_select()

        validate = captured["validate"]
        choices = captured["choices"]
        assert isinstance(choices, list)
        assert callable(validate)
        assert {
            "use_search_filter": captured["use_search_filter"],
            "titles": [choice.title for choice in choices],
            "empty": validate([]),
            "selected": validate([models[0].as_id()]),
            "result": result,
        } == {
            "use_search_filter": True,
            "titles": ["First (my_space:first_model/v1)", "other_space:second_model/v1"],
            "empty": "You must select at least one data model.",
            "selected": True,
            "result": tuple(model.as_id() for model in models),
        }

    def test_dump_multiple_data_models(self, tmp_path: Path) -> None:
        models = [_data_model("my_space", "first_model"), _data_model("other_space", "second_model")]
        spaces = [
            SpaceResponse(space=model.space, is_global=False, last_updated_time=1, created_time=1) for model in models
        ]
        with monkeypatch_toolkit_client() as client:
            client.data_models.retrieve.return_value = models
            client.views.retrieve.return_value = []
            client.containers.retrieve.return_value = []
            client.spaces.retrieve.return_value = spaces
            DumpResourceCommand(silent=True).dump_to_yamls(
                DataModelFinder(client, tuple(model.as_id() for model in models)),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )

        dumped = sorted(path.name for path in tmp_path.glob("**/*.DataModel.yaml"))
        assert dumped == ["my_space.first_model.v1.DataModel.yaml", "other_space.second_model.v1.DataModel.yaml"]


@pytest.fixture()
def three_location_filters() -> list[LocationFilterResponse]:
    return [
        LocationFilterResponse(id=1, external_id="filterA", name="Filter A", created_time=1, last_updated_time=1),
        LocationFilterResponse(id=2, external_id="filterB", name="Filter B", created_time=1, last_updated_time=1),
        LocationFilterResponse(id=3, external_id="filterC", name="Filter C", created_time=1, last_updated_time=1),
    ]


class TestLocationFilterFinder:
    def test_select_location_filter(
        self, three_location_filters: list[LocationFilterResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_filters(choices) -> list[str]:
            assert len(choices) == len(three_location_filters)
            return [choices[1].value, choices[2].value]

        answers = [select_filters]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(LocationFilterFinder.__module__, answers),
        ):
            client.location_filters.list.return_value = three_location_filters
            finder = LocationFilterFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("filterB", "filterC")


class TestDumpLocationFilter:
    def test_dump_location_filter(self, three_location_filters: list[LocationFilterResponse], tmp_path: Path) -> None:
        with monkeypatch_toolkit_client() as client:
            client.location_filters.list.return_value = three_location_filters
            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                LocationFilterFinder(client, ("filterB", "filterC")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = LocationFilterIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 2
        items = [item for filepath in filepaths for item in loader.load_resource_file(filepath)]
        assert items == [f.as_request_resource().dump() for f in three_location_filters[1:]]


@pytest.fixture()
def three_agents() -> list[AgentResponse]:
    return [
        AgentResponse(
            external_id=f"agent{character}",
            name=f"Agent {character}",
            description=f"This is Agent {character}",
            model="gpt-3.5-turbo",
            tools=[
                AskDocument(
                    name=f"tool{character}",
                    description=f"This is tool {character}",
                )
            ],
            labels=["published"],
            created_time=1,
            last_updated_time=1,
            owner_id="test",
            runtime_version="1.0",
        )
        for character in ["A", "B", "C"]
    ]


class TestDumpAgents:
    def test_dump_agents(self, three_agents: list[AgentResponse], tmp_path: Path) -> None:
        with monkeypatch_toolkit_client() as client:
            client.agents.retrieve.return_value = three_agents[1:2]
            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                AgentFinder(client, tuple([agent.external_id for agent in three_agents[1:2]])),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = AgentIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 1
        items = [read_yaml_file(filepath) for filepath in filepaths]
        expected_dump = list(loader.split_resource(filepaths[0], loader.dump_resource(three_agents[1])))
        # Tool + Agent
        assert len(expected_dump) == 2
        agent_dumped = expected_dump[-1][1]
        assert items == [agent_dumped]

    def test_interactive_select_agents(self, three_agents: list[AgentResponse], monkeypatch: MonkeyPatch) -> None:
        def select_agents(choices) -> list[str]:
            assert len(choices) == len(three_agents)
            return [choices[1].value, choices[2].value]

        answers = [select_agents]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(AgentFinder.__module__, answers),
        ):
            client.agents.list.return_value = three_agents
            finder = AgentFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("agentB", "agentC")


@pytest.fixture()
def three_extraction_pipelines() -> list[ExtractionPipelineResponse]:
    return [
        ExtractionPipelineResponse(
            id=1, external_id="pipelineA", name="Pipeline A", data_set_id=123, created_time=1, last_updated_time=1
        ),
        ExtractionPipelineResponse(
            id=2, external_id="pipelineB", name="Pipeline B", data_set_id=123, created_time=1, last_updated_time=1
        ),
        ExtractionPipelineResponse(
            id=3, external_id="pipelineC", name="Pipeline C", data_set_id=123, created_time=1, last_updated_time=1
        ),
    ]


class TestExtractionPipelineFinder:
    def test_select_extraction_pipelines(
        self, three_extraction_pipelines: list[ExtractionPipelineResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_pipelines(choices) -> list[str]:
            assert len(choices) == len(three_extraction_pipelines)
            return [choices[1].value, choices[2].value]

        answers = [select_pipelines]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(ExtractionPipelineFinder.__module__, answers),
        ):
            client.extraction_pipelines.list.return_value = three_extraction_pipelines
            finder = ExtractionPipelineFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("pipelineB", "pipelineC")


class TestDumpExtractionPipeline:
    def test_dump_extraction_pipelines(self, tmp_path: Path) -> None:
        pipelines = [
            ExtractionPipelineResponse(
                id=2,
                external_id="pipelineB",
                name="Pipeline B",
                data_set_id=123,
                created_time=1,
                last_updated_time=1,
            ),
            ExtractionPipelineResponse(
                id=3,
                external_id="pipelineC",
                name="Pipeline C",
                data_set_id=123,
                created_time=1,
                last_updated_time=1,
            ),
        ]
        with monkeypatch_toolkit_client() as toolkit_client:
            approval_client = ApprovalToolkitClient(toolkit_client, allow_reverse_lookup=True)
            approval_client.append(ExtractionPipelineResponse, pipelines)

            client = approval_client.mock_client
            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                ExtractionPipelineFinder(client, ("pipelineB", "pipelineC")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = ExtractionPipelineIO(client)

            filepaths = list(loader.find_files(tmp_path))
            items = sorted(
                [read_yaml_file(filepath) for filepath in filepaths],
                key=lambda d: d.get("external_id", d.get("externalId")),
            )
            expected = sorted(
                [loader.dump_resource(ep) for ep in pipelines],
                key=lambda d: d.get("external_id", d.get("externalId")),
            )
            assert items == expected


@pytest.fixture()
def three_hosted_extractor_sources() -> list[MQTTSourceResponse]:
    return [
        MQTTSourceResponse(
            type="mqtt5",
            external_id=f"source{character}",
            host="localhost",
            created_time=1,
            last_updated_time=1,
        )
        for character in ["A", "B", "C"]
    ]


class TestHostedExtractorFinder:
    def test_select_hosted_extractor_sources(
        self, three_hosted_extractor_sources: list[MQTTSourceResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_sources(choices) -> list[str]:
            assert len(choices) == len(three_hosted_extractor_sources)
            return [choices[1].value, choices[2].value]

        answers = [select_sources]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(HostedExtractorFinder.__module__, answers),
        ):
            client.hosted_extractors.sources.list.return_value = three_hosted_extractor_sources
            finder = HostedExtractorFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("sourceB", "sourceC")


class TestDumpHostedExtractor:
    def test_dump_hosted_extractor_with_related_resources(
        self, three_hosted_extractor_sources: list[MQTTSourceResponse], tmp_path: Path
    ) -> None:
        selected_sources = three_hosted_extractor_sources[1:]
        jobs = [
            HostedExtractorJobResponse(
                external_id="jobB",
                destination_id="destB",
                source_id="sourceB",
                format=CustomFormat(mapping_id="mappingB"),
                created_time=1,
                last_updated_time=1,
            ),
            HostedExtractorJobResponse(
                external_id="jobOther",
                destination_id="destOther",
                source_id="sourceA",
                format=CustomFormat(mapping_id="mappingOther"),
                created_time=1,
                last_updated_time=1,
            ),
        ]
        destinations = [
            HostedExtractorDestinationResponse(external_id="destB", created_time=1, last_updated_time=1),
        ]
        mappings = [
            HostedExtractorMappingResponse(
                external_id="mappingB",
                mapping=Mapping(expression="concat(['site', 'id'])"),
                published=True,
                input=JSONInput(),
                created_time=1,
                last_updated_time=1,
            ),
        ]
        with monkeypatch_toolkit_client() as client:
            client.hosted_extractors.sources.retrieve.return_value = selected_sources
            client.hosted_extractors.jobs.list.side_effect = lambda source, limit: [
                job for job in jobs if job.source_id == source
            ]
            client.hosted_extractors.destinations.retrieve.return_value = destinations
            client.hosted_extractors.mappings.retrieve.return_value = mappings

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                HostedExtractorFinder(client, ("sourceB", "sourceC")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            source_loader = HostedExtractorSourceIO(client)
            job_loader = HostedExtractorJobIO(client)
            dest_loader = HostedExtractorDestinationIO(client)
            mapping_loader = HostedExtractorMappingIO(client)

            source_items = [read_yaml_file(path) for path in source_loader.find_files(tmp_path)]
            job_items = [read_yaml_file(path) for path in job_loader.find_files(tmp_path)]
            dest_items = [read_yaml_file(path) for path in dest_loader.find_files(tmp_path)]
            mapping_items = [read_yaml_file(path) for path in mapping_loader.find_files(tmp_path)]

        assert sorted(source_items, key=lambda item: item["externalId"]) == [
            source_loader.dump_resource(source) for source in selected_sources
        ]
        assert job_items == [job_loader.dump_resource(jobs[0])]
        assert dest_items == [dest_loader.dump_resource(destinations[0])]
        assert mapping_items == [mapping_loader.dump_resource(mappings[0])]
        assert mapping_items[0]["mapping"]["expression"] == "concat(['site', 'id'])"

    def test_dump_source_without_local_omits_metadata(self) -> None:
        source = MQTTSourceResponse(
            type="mqtt5",
            external_id="sourceA",
            host="localhost",
            created_time=1,
            last_updated_time=1,
        )
        with monkeypatch_toolkit_client() as client:
            dumped = HostedExtractorSourceIO(client).dump_resource(source)
        assert dumped == {"type": "mqtt5", "externalId": "sourceA", "host": "localhost"}

    def test_dump_destination_without_local_translates_dataset(self) -> None:
        destination = HostedExtractorDestinationResponse(
            external_id="destA",
            target_data_set_id=123,
            created_time=1,
            last_updated_time=1,
        )
        with monkeypatch_toolkit_client() as client:
            client.lookup.data_sets.external_id.return_value = "ds_files"
            dumped = HostedExtractorDestinationIO(client).dump_resource(destination)
        assert dumped == {"externalId": "destA", "targetDataSetExternalId": "ds_files"}

    def test_dump_destination_with_local_credentials_preserves_credentials(self) -> None:
        destination = HostedExtractorDestinationResponse(
            external_id="destA",
            metadata={"toolkit-hash-credentials": "abc12345"},
            created_time=1,
            last_updated_time=1,
        )
        local = {
            "externalId": "destA",
            "metadata": {"toolkit-hash-credentials": "abc12345"},
            "credentials": {"clientId": "client_id", "clientSecret": "client_secret"},
        }
        with monkeypatch_toolkit_client() as client:
            dumped = HostedExtractorDestinationIO(client).dump_resource(destination, local)
        assert dumped == local


@pytest.fixture()
def three_groups() -> list[GroupResponse]:
    return [
        GroupResponse(
            id=1,
            name="Group A",
            source_id="123",
            capabilities=[{"timeSeriesAcl": {"actions": ["READ"], "scope": {"all": {}}}}],
            is_deleted=False,
        ),
        GroupResponse(
            id=2,
            name="Group B",
            source_id="456",
            capabilities=[{"timeSeriesAcl": {"actions": ["WRITE"], "scope": {"all": {}}}}],
            is_deleted=False,
        ),
        GroupResponse(
            id=3,
            name="Group C",
            source_id="789",
            capabilities=[{"timeSeriesAcl": {"actions": ["READ", "WRITE"], "scope": {"all": {}}}}],
            is_deleted=False,
        ),
    ]


class TestGroupFinder:
    def test_select_groups(self, three_groups: list[GroupResponse], monkeypatch: MonkeyPatch) -> None:
        def select_groups(choices) -> list[list[GroupResponse]]:
            assert len(choices) == len(three_groups)
            return [choices[1].value, choices[2].value]

        answers = [select_groups]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(GroupFinder.__module__, answers),
        ):
            client.groups.list.return_value = three_groups
            finder = GroupFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("Group B", "Group C")


class TestDumpGroups:
    def test_dump_groups(self, three_groups: list[GroupResponse], tmp_path: Path) -> None:
        with monkeypatch_toolkit_client() as client:
            client.groups.list.return_value = three_groups

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                GroupFinder(client, ("Group B", "Group C")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = GroupAllScopedIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 2
        items = sorted([read_yaml_file(filepath) for filepath in filepaths], key=lambda d: d["name"])
        expected = sorted([loader.dump_resource(group) for group in three_groups[1:]], key=lambda d: d["name"])
        assert items == expected


@pytest.fixture()
def three_functions() -> list[FunctionResponse]:
    return [
        FunctionResponse(
            id=1,
            external_id="functionA",
            name="Function A",
            description="This is Function A",
            created_time=1,
            file_id=123,
        ),
        FunctionResponse(
            id=2,
            external_id="functionB",
            name="Function B",
            description="This is Function B",
            created_time=1,
            file_id=456,
        ),
        FunctionResponse(
            id=3,
            external_id="functionC",
            name="Function C",
            description="This is Function C",
            created_time=1,
            file_id=789,
        ),
    ]


class _DownloadStream:
    def __init__(self, body: bytes) -> None:
        self.status_code = 200
        self.text = ""
        self._body = body

    def __enter__(self) -> "_DownloadStream":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def iter_bytes(self) -> Iterator[bytes]:
        yield self._body


def _mock_file_bytes(client: ToolkitClientMock, content: bytes) -> None:
    client.filemetadata.retrieve.return_value = [
        FileMetadataResponse(
            id=1,
            name="file",
            external_id="file",
            uploaded=True,
            created_time=1,
            last_updated_time=1,
        )
    ]
    client.filemetadata.get_download_url.return_value = [
        DownloadResponse(id=1, download_url="https://example.test/file")
    ]


class TestDumpFunctions:
    def test_dump_functions(self, three_functions: list[FunctionResponse], tmp_path: Path) -> None:
        with monkeypatch_toolkit_client() as client:
            client.functions.retrieve.return_value = three_functions[1:]
            client.functions.status.return_value = FunctionsActivation(status="activated")
            client.filemetadata.retrieve.return_value = []
            client.filemetadata.get_download_url.return_value = []

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                FunctionFinder(client, ("functionB", "functionC")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = FunctionIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 2
        items = sorted([read_yaml_file(filepath) for filepath in filepaths], key=lambda d: d["externalId"])
        expected = sorted([loader.dump_resource(func) for func in three_functions[1:]], key=lambda d: d["externalId"])
        assert items == expected

    def test_interactive_select_functions(
        self, monkeypatch: MonkeyPatch, three_functions: list[FunctionResponse]
    ) -> None:
        def select_functions(choices) -> list[str]:
            assert len(choices) == len(three_functions)
            return [choices[1].value, choices[2].value]

        answers = [select_functions]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(FunctionFinder.__module__, answers),
        ):
            client.functions.list.return_value = three_functions
            finder = FunctionFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("functionB", "functionC")

    @pytest.mark.parametrize("external_id", [".", ".."])
    def test_dump_function_code_stays_in_function_directory(self, tmp_path: Path, external_id: str) -> None:
        function = FunctionResponse(id=1, external_id=external_id, name="Evil", created_time=1, file_id=123)
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr("handler.py", "def handle(): ...")

        output = tmp_path / "functions"
        with (
            monkeypatch_toolkit_client() as client,
            patch(f"{FunctionFinder.__module__}._download_file_bytes", return_value=buffer.getvalue()),
        ):
            FunctionFinder(client, None).dump_function_code(function, output)

        assert sorted(path.relative_to(tmp_path).as_posix() for path in tmp_path.rglob("*.py")) == [
            "functions/_/handler.py"
        ]

    @pytest.mark.parametrize(
        "external_id, folder_name",
        [
            ("team/func", "team_func"),
            ("team\\func", "team_func"),
            ("my..func", "my..func"),
        ],
    )
    def test_dump_function_code_sanitizes_external_id(self, tmp_path: Path, external_id: str, folder_name: str) -> None:
        function = FunctionResponse(id=1, external_id=external_id, name="Team", created_time=1, file_id=123)
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr("handler.py", "def handle(): ...")

        output = tmp_path / "functions"
        with (
            monkeypatch_toolkit_client() as client,
            patch(f"{FunctionFinder.__module__}._download_file_bytes", return_value=buffer.getvalue()),
        ):
            finder = FunctionFinder(client, None)
            finder.dump_function_code(function, output)

        assert (output / folder_name / "handler.py").read_text(encoding="utf-8") == "def handle(): ..."

    def test_dump_function_code_rejects_zip_slip(self, tmp_path: Path) -> None:
        function = FunctionResponse(id=1, external_id="my_function", name="EvilZip", created_time=1, file_id=123)
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr("../../evil.py", "print('hacked')")

        output = tmp_path / "functions"
        with (
            monkeypatch_toolkit_client() as client,
            patch(f"{FunctionFinder.__module__}._download_file_bytes", return_value=buffer.getvalue()),
        ):
            finder = FunctionFinder(client, None)
            with pytest.raises(ValueError, match=r"Malicious zip member path detected"):
                finder.dump_function_code(function, output)

        assert not (output / "evil.py").exists()

    def test_dump_function_code_rejects_escape_into_sibling_folder(self, tmp_path: Path) -> None:
        function = FunctionResponse(id=1, external_id="my_function", name="EvilZip", created_time=1, file_id=123)
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr("my_function/../sibling.py", "print('escaped')")

        output = tmp_path / "functions"
        with (
            monkeypatch_toolkit_client() as client,
            patch(f"{FunctionFinder.__module__}._download_file_bytes", return_value=buffer.getvalue()),
        ):
            finder = FunctionFinder(client, None)
            with pytest.raises(ValueError, match=r"Malicious zip member path detected"):
                finder.dump_function_code(function, output)

        assert not (output / "sibling.py").exists()


@pytest.fixture()
def three_datasets() -> list[DataSetResponse]:
    return [
        DataSetResponse(id=1, external_id="datasetA", name="Dataset A", created_time=1, last_updated_time=2),
        DataSetResponse(id=2, external_id="datasetB", name="Dataset B", created_time=1, last_updated_time=2),
        DataSetResponse(id=3, external_id="datasetC", name="Dataset C", created_time=1, last_updated_time=2),
    ]


class TestDataSetFinder:
    def test_select_datasets(self, three_datasets: list[DataSetResponse], monkeypatch: MonkeyPatch) -> None:
        def select_datasets(choices) -> list[str]:
            assert len(choices) == len(three_datasets)
            return [choices[1].value, choices[2].value]

        answers = [select_datasets]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(DataSetFinder.__module__, answers),
        ):
            client.datasets.list.return_value = three_datasets
            finder = DataSetFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("datasetB", "datasetC")


class TestDumpDataSets:
    def test_dump_datasets(self, three_datasets: list[DataSetResponse], tmp_path: Path) -> None:
        with monkeypatch_toolkit_client() as client:
            client.datasets.retrieve.return_value = three_datasets[1:]

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                DataSetFinder(client, ("datasetB", "datasetC")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = DataSetsIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 2
        items = sorted([read_yaml_file(filepath) for filepath in filepaths], key=lambda d: d["externalId"])
        expected = sorted([loader.dump_resource(ds) for ds in three_datasets[1:]], key=lambda d: d["externalId"])
        assert items == expected

    def test_dump_warns_on_partially_missing_resources(
        self, three_datasets: list[DataSetResponse], tmp_path: Path
    ) -> None:
        with monkeypatch_toolkit_client() as client:
            # CDF ignores unknown ids, so only the existing dataset is returned.
            client.datasets.retrieve.return_value = [three_datasets[1]]

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                DataSetFinder(client, ("datasetB", "doesNotExist")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )

        assert len(list(DataSetsIO(client).find_files(tmp_path))) == 1
        assert any("doesNotExist" in str(warning) for warning in cmd.warning_list)


@pytest.fixture()
def three_streamlit_apps() -> list[StreamlitResponse]:
    return [
        StreamlitResponse(
            external_id="appA",
            name="App A",
            description="This is App A",
            created_time=1,
            last_updated_time=1,
            entrypoint="main.py",
            creator="me",
            id=1,
            uploaded=True,
        ),
        StreamlitResponse(
            external_id="appB",
            name="App B",
            description="This is App B",
            created_time=1,
            last_updated_time=1,
            entrypoint="main.py",
            creator="me",
            id=2,
            uploaded=True,
        ),
        StreamlitResponse(
            external_id="appC",
            name="App C",
            description="This is App C",
            created_time=1,
            last_updated_time=1,
            entrypoint="main.py",
            creator="me",
            id=3,
            uploaded=True,
        ),
    ]


class TestDumpStreamlitApps:
    def test_interactive_select_streamlit_apps(
        self, three_streamlit_apps: list[StreamlitResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_streamlit_apps(choices) -> list[str]:
            assert len(choices) == len(three_streamlit_apps)
            return [choices[1].value, choices[2].value]

        answers = ["me", select_streamlit_apps]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(StreamlitFinder.__module__, answers),
        ):
            client.streamlit.list.return_value = three_streamlit_apps
            finder = StreamlitFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("appB", "appC")

    def test_dump_streamlit_app(self, three_streamlit_apps: list[StreamlitResponse], tmp_path: Path) -> None:
        app_b = three_streamlit_apps[1]
        content = json.dumps(
            {
                "entrypoint": "main.py",
                "files": {
                    "main.py": {
                        "content": {
                            "text": 'import streamlit as st\nfrom cognite.client import CogniteClient\n\nst.title("An example app in CDF")\nclient = CogniteClient()\n\n\n@st.cache_data\ndef get_assets():\n    assets = client.assets.list(limit=1000).to_pandas()\n    assets = assets.fillna(0)\n    return assets\n\n\nst.write(get_assets())\n',
                            "$case": "text",
                        }
                    }
                },
                "requirements": ["pyodide-http==0.2.1", "cognite-sdk==7.51.1"],
            }
        ).encode("utf-8")
        with (
            monkeypatch_toolkit_client() as client,
            patch(
                "cognite_toolkit._cdf_tk.commands.dump_resource.httpx2.stream",
                return_value=_DownloadStream(content),
            ),
        ):
            client.streamlit.retrieve.return_value = [app_b]
            _mock_file_bytes(client, content)

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                StreamlitFinder(client, ("appB",)),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = StreamlitIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 1
        config_file = filepaths[0]
        loaded = read_yaml_file(config_file)
        expected = loader.dump_resource(app_b)
        assert loaded == expected

        app_dir = config_file.parent / "appB"
        assert app_dir.is_dir()
        app_files = list(app_dir.iterdir())
        assert set(app_files) == {
            app_dir / "main.py",
            app_dir / "requirements.txt",
        }

    @pytest.mark.parametrize(
        "content,expected_warning,expected_severity",
        [
            pytest.param(
                None,
                "The source code for 'appB' could not be retrieved from CDF.",
                "high",
                id="File not found",
            ),
            pytest.param(
                '{"not": "json"',
                "The JSON content for the Streamlit app 'appB' is corrupt and could not be "
                "extracted. Download file with the same external id manually to remediate.",
                "high",
                id="Corrupted JSON",
            ),
            pytest.param(
                json.dumps({"requirements": [], "files": {}, "entrypoint": "main.py"}),
                "The Streamlit app 'appB' does not have any files to dump. It is likely corrupted.",
                "high",
                id="No files in JSON",
            ),
            pytest.param(
                json.dumps(
                    {
                        "requirements": ["foo==1.0"],
                        "files": {
                            "page/CDF_demo.py": {"content": {"text": True}},
                            "main.py": {"content": {"text": "print('hi')"}},
                        },
                        "entrypoint": "main.py",
                    }
                ),
                "The Streamlit app 'appB' has a file page/CDF_demo.py with invalid content. Skipping...",
                "high",
                id="File with no content",
            ),
            pytest.param(
                json.dumps(
                    {
                        "requirements": ["foo==1.0"],
                        "files": {"main.py": {"content": {"text": "print('hi')"}}},
                        "entrypoint": "notfound.py",
                    }
                ),
                "The Streamlit app 'appB' has an entry point notfound.py that was not found in the files. The app may be corrupted.",
                "high",
                id="Entrypoint not found",
            ),
        ],
    )
    def test_dump_code(
        self,
        content: str | None,
        expected_warning: str,
        expected_severity: str,
        three_streamlit_apps: list[StreamlitResponse],
        tmp_path: Path,
    ) -> None:
        console = MagicMock(spec=Console)
        app = three_streamlit_apps[1]
        with monkeypatch_toolkit_client() as client:
            if content is None:
                client.filemetadata.retrieve.return_value = []
            else:
                _mock_file_bytes(client, content.encode("utf-8"))
            download = patch(
                "cognite_toolkit._cdf_tk.commands.dump_resource.httpx2.stream",
                return_value=_DownloadStream(b"" if content is None else content.encode("utf-8")),
            )
            with download:
                finder = StreamlitFinder(client, (app.external_id,))
                finder.dump_code(app, tmp_path, console)

            assert console.print.call_count == 1
            severity, actual_message = console.print.call_args.args
            assert expected_warning in actual_message
            assert expected_severity in str(severity).casefold()

    def test_dump_streamlit_app_sanitizes_external_id(
        self, three_streamlit_apps: list[StreamlitResponse], tmp_path: Path
    ) -> None:
        app = three_streamlit_apps[1].model_copy(update={"external_id": "../../evil"})
        content = json.dumps(
            {"entrypoint": "main.py", "files": {"main.py": {"content": {"text": "print('hi')"}}}}
        ).encode("utf-8")
        with (
            monkeypatch_toolkit_client() as client,
            patch(f"{StreamlitFinder.__module__}.httpx2.stream", return_value=_DownloadStream(content)),
        ):
            client.streamlit.retrieve.return_value = [app]
            _mock_file_bytes(client, content)
            DumpResourceCommand(silent=True).dump_to_yamls(
                StreamlitFinder(client, (app.external_id,)), output_dir=tmp_path / "dump", clean=False, verbose=False
            )

        written = {path.relative_to(tmp_path).as_posix() for path in tmp_path.rglob("*") if path.is_file()}
        assert written == {"dump/streamlit/.._.._evil.Streamlit.yaml", "dump/streamlit/.._.._evil/main.py"}

    @pytest.mark.parametrize("external_id", [".", ".."])
    def test_dump_code_contains_dot_identifiers(
        self, external_id: str, three_streamlit_apps: list[StreamlitResponse], tmp_path: Path
    ) -> None:
        app = three_streamlit_apps[1].model_copy(update={"external_id": external_id})
        content = json.dumps(
            {"entrypoint": "main.py", "files": {"main.py": {"content": {"text": "print('hi')"}}}}
        ).encode("utf-8")
        output = tmp_path / "streamlit"
        output.mkdir()
        with (
            monkeypatch_toolkit_client() as client,
            patch(f"{StreamlitFinder.__module__}.httpx2.stream", return_value=_DownloadStream(content)),
        ):
            _mock_file_bytes(client, content)
            StreamlitFinder(client, (external_id,)).dump_code(app, output)

        written = {path.relative_to(tmp_path).as_posix() for path in tmp_path.rglob("*") if path.is_file()}
        assert written == {"streamlit/_/main.py"}

    @pytest.mark.parametrize(
        "malicious_path",
        [
            pytest.param("../evil.py", id="Parent folder"),
            pytest.param("../../../evil.py", id="Outside dump folder"),
            pytest.param("pages/../../../../evil.py", id="Nested traversal"),
            pytest.param("{tmp_path}/evil.py", id="Absolute path"),
        ],
    )
    def test_dump_code_rejects_file_outside_app_folder(
        self, malicious_path: str, three_streamlit_apps: list[StreamlitResponse], tmp_path: Path
    ) -> None:
        content = json.dumps(
            {
                "entrypoint": "main.py",
                "files": {
                    "main.py": {"content": {"text": "print('hi')"}},
                    malicious_path.format(tmp_path=tmp_path.as_posix()): {"content": {"text": "print('hacked')"}},
                },
            }
        ).encode("utf-8")
        output = tmp_path / "dump" / "streamlit"
        output.mkdir(parents=True)
        with (
            monkeypatch_toolkit_client() as client,
            patch(f"{StreamlitFinder.__module__}.httpx2.stream", return_value=_DownloadStream(content)),
        ):
            _mock_file_bytes(client, content)
            finder = StreamlitFinder(client, ("appB",))
            with pytest.raises(ValueError, match=r"Malicious file path detected"):
                finder.dump_code(three_streamlit_apps[1], output)

        # The legitimate main.py is not written either, all paths are checked before writing.
        assert not list(tmp_path.rglob("*.py"))


@pytest.fixture()
def three_spaces() -> dm.SpaceList:
    return dm.SpaceList(
        [
            dm.Space(
                space="spaceA",
                name="Space A",
                description="This is Space A",
                is_global=False,
                last_updated_time=1,
                created_time=1,
            ),
            dm.Space(
                space="spaceB",
                name="Space B",
                description="This is Space B",
                is_global=False,
                last_updated_time=1,
                created_time=1,
            ),
            dm.Space(
                space="spaceC",
                name="Space C",
                description="This is Space C",
                is_global=False,
                last_updated_time=1,
                created_time=1,
            ),
        ]
    )


class TestSpaceFinder:
    def test_select_spaces(self, three_spaces: dm.SpaceList, monkeypatch: MonkeyPatch) -> None:
        mock_stats_by_space = {
            "spaceA": SpaceStatistics(
                space="spaceA",
                nodes=5,
                edges=3,
                containers=2,
                views=1,
                data_models=1,
                soft_deleted_edges=0,
                soft_deleted_nodes=0,
            ),
            "spaceB": SpaceStatistics(
                space="spaceB",
                nodes=10,
                edges=7,
                containers=3,
                views=2,
                data_models=1,
                soft_deleted_edges=0,
                soft_deleted_nodes=0,
            ),
            "spaceC": SpaceStatistics(
                space="spaceC",
                nodes=15,
                edges=12,
                containers=4,
                views=3,
                data_models=2,
                soft_deleted_edges=0,
                soft_deleted_nodes=0,
            ),
        }

        def select_spaces(choices) -> list[str]:
            assert len(choices) == len(three_spaces)
            return [choices[1].value, choices[2].value]

        answers = [select_spaces]
        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary("cognite_toolkit._cdf_tk.utils.interactive_select", answers),
        ):
            monkeypatch.setattr(
                "cognite_toolkit._cdf_tk.utils.interactive_select.DataModelingSelect.stats_by_space",
                mock_stats_by_space,
            )
            finder = SpaceFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("spaceB", "spaceC")


class TestDumpSpaces:
    def test_dump_spaces(self, three_spaces: dm.SpaceList, tmp_path: Path) -> None:
        # Todo Remove adaption once we have fully removed our dependency of Cognite-SDK.
        adapted_spaces = [SpaceResponse.model_validate(space.dump()) for space in three_spaces]

        with monkeypatch_toolkit_client() as client:
            client.spaces.retrieve.return_value = adapted_spaces[1:]
            identifier: tuple[str, ...] = "spaceB", "spaceC"
            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                SpaceFinder(client, identifier),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = SpaceIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 2
        items = sorted([read_yaml_file(filepath) for filepath in filepaths], key=lambda d: d["space"])
        expected = [loader.dump_resource(space) for space in adapted_spaces[1:]]
        assert items == expected


@pytest.fixture()
def three_search_configs() -> list[SearchConfigResponse]:
    return [
        SearchConfigResponse(
            view=ViewNoVersionId(external_id="searchConfigA", space="spaceA"),
            id=1,
            created_time=1,
            last_updated_time=2,
        ),
        SearchConfigResponse(
            view=ViewNoVersionId(external_id="searchConfigB", space="spaceB"),
            id=2,
            created_time=1,
            last_updated_time=2,
        ),
        SearchConfigResponse(
            view=ViewNoVersionId(external_id="searchConfigC", space="spaceC"),
            id=3,
            created_time=1,
            last_updated_time=2,
        ),
    ]


class TestSearchConfigFinder:
    def test_select_search_configs(
        self, three_search_configs: list[SearchConfigResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_search_configs(choices) -> list[str]:
            assert len(choices) == len(three_search_configs)
            return [choices[1].value, choices[2].value]

        answers = [select_search_configs]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(SearchConfigFinder.__module__, answers),
        ):
            client.search_configurations.list.return_value = three_search_configs
            finder = SearchConfigFinder(client, None)
            selected = finder._interactive_select()

        assert selected == (
            ViewNoVersionId(external_id="searchConfigB", space="spaceB"),
            ViewNoVersionId(external_id="searchConfigC", space="spaceC"),
        )


class TestDumpSearchConfigs:
    def test_dump_search_configs(self, three_search_configs: list[SearchConfigResponse], tmp_path: Path) -> None:
        with monkeypatch_toolkit_client() as client:
            client.search_configurations.list.return_value = three_search_configs[1:]

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                SearchConfigFinder(
                    client,
                    (
                        ViewNoVersionId(external_id="searchConfigB", space="spaceB"),
                        ViewNoVersionId(external_id="searchConfigC", space="spaceC"),
                    ),
                ),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = SearchConfigIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 2
        items = sorted([read_yaml_file(filepath) for filepath in filepaths], key=lambda d: d["view"]["externalId"])
        expected = sorted(
            [loader.dump_resource(sc) for sc in three_search_configs[1:]], key=lambda d: d["view"]["externalId"]
        )
        assert items == expected


@pytest.fixture()
def three_resource_view_mappings() -> list[ResourceViewMappingResponse]:
    return [
        ResourceViewMappingResponse(
            external_id="mappingA",
            version=1,
            last_updated_time=1,
            created_time=1,
            resource_type="asset",
            view_id=ViewId(space="my_space", external_id="CogniteAsset", version="v1"),
            property_mapping={"name": "name", "description": "description"},
        ),
        ResourceViewMappingResponse(
            external_id="mappingB",
            version=1,
            last_updated_time=1,
            created_time=1,
            resource_type="event",
            view_id=ViewId(space="my_space", external_id="CogniteEvent", version="v1"),
            property_mapping={"type": "type", "subtype": "subtype"},
        ),
        ResourceViewMappingResponse(
            external_id="mappingC",
            version=1,
            last_updated_time=1,
            created_time=1,
            resource_type="timeseries",
            view_id=ViewId(space="my_space", external_id="CogniteTimeSeries", version="v1"),
            property_mapping={"name": "name", "unit": "unit"},
        ),
    ]


class TestResourceViewMappingFinder:
    def test_select_resource_view_mappings(
        self, three_resource_view_mappings: list[ResourceViewMappingResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_mappings(choices) -> list[str]:
            assert len(choices) == len(three_resource_view_mappings)
            return [choices[1].value, choices[2].value]

        answers = [select_mappings]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(ResourceViewMappingFinder.__module__, answers),
        ):
            client.migration.resource_view_mapping.list.return_value = three_resource_view_mappings
            finder = ResourceViewMappingFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("mappingB", "mappingC")


class TestDumpResourceViewMappings:
    def test_dump_resource_view_mappings(
        self, three_resource_view_mappings: list[ResourceViewMappingResponse], tmp_path: Path
    ) -> None:
        with monkeypatch_toolkit_client() as client:
            client.migration.resource_view_mapping.retrieve.return_value = three_resource_view_mappings[1:]

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                ResourceViewMappingFinder(client, ("mappingB", "mappingC")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            loader = ResourceViewMappingIO(client)

        filepaths = list(loader.find_files(tmp_path))
        assert len(filepaths) == 2
        items = sorted([read_yaml_file(filepath) for filepath in filepaths], key=lambda d: d["externalId"])
        expected = sorted(
            [loader.dump_resource(m) for m in three_resource_view_mappings[1:]], key=lambda d: d["externalId"]
        )
        assert items == expected


@pytest.fixture()
def three_sap_endpoints() -> list[SAPEndpointResponse]:
    return [
        SAPEndpointResponse(
            external_id="endpointA",
            endpoint_type="notification",
            instance_id="instanceA",
            mapping_id="mappingA",
            created_time=1,
            last_updated_time=1,
        ),
        SAPEndpointResponse(
            external_id="endpointB",
            endpoint_type="attachment",
            instance_id="instanceB",
            mapping_id="mappingB",
            created_time=1,
            last_updated_time=1,
        ),
        SAPEndpointResponse(
            external_id="endpointC",
            endpoint_type="notification",
            instance_id="instanceB",
            created_time=1,
            last_updated_time=1,
        ),
    ]


class TestSAPWritebackFinder:
    def test_select_sap_endpoints(
        self, three_sap_endpoints: list[SAPEndpointResponse], monkeypatch: MonkeyPatch
    ) -> None:
        def select_endpoints(choices) -> list[str]:
            assert len(choices) == len(three_sap_endpoints)
            return [choices[1].value, choices[2].value]

        answers = [select_endpoints]

        with (
            monkeypatch_toolkit_client() as client,
            MockQuestionary(SAPWritebackFinder.__module__, answers),
        ):
            client.sap_writeback.endpoints.list.return_value = three_sap_endpoints
            finder = SAPWritebackFinder(client, None)
            selected = finder._interactive_select()

        assert selected == ("endpointB", "endpointC")


class TestDumpSAPWriteback:
    def test_dump_sap_writeback_with_related_resources(
        self, three_sap_endpoints: list[SAPEndpointResponse], tmp_path: Path
    ) -> None:
        selected_endpoints = three_sap_endpoints[1:]
        instances = [
            SAPInstanceResponse(
                external_id="instanceA",
                gateway_url="https://sap-a.example",
                client=100,
                username="user-a",
                created_time=1,
                last_updated_time=1,
            ),
            SAPInstanceResponse(
                external_id="instanceB",
                gateway_url="https://sap-b.example",
                client=200,
                username="user-b",
                created_time=1,
                last_updated_time=1,
            ),
        ]
        mappings = [
            SchemaMappingResponse(
                external_id="mappingA",
                expression="endpointA",
                created_time=1,
                last_updated_time=1,
            ),
            SchemaMappingResponse(
                external_id="mappingB",
                expression="endpointB",
                created_time=1,
                last_updated_time=1,
            ),
        ]

        def retrieve_by_external_id(
            items: Sequence[SAPEndpointResponse | SAPInstanceResponse | SchemaMappingResponse],
            ids: Sequence[ExternalId],
        ) -> list[SAPEndpointResponse | SAPInstanceResponse | SchemaMappingResponse]:
            wanted = {identifier.external_id for identifier in ids}
            return [item for item in items if item.external_id in wanted]

        with monkeypatch_toolkit_client() as client:
            client.sap_writeback.endpoints.retrieve.side_effect = lambda ids, ignore_unknown_ids=False: (
                retrieve_by_external_id(three_sap_endpoints, ids)
            )
            client.sap_writeback.instances.retrieve.side_effect = lambda ids, ignore_unknown_ids=False: (
                retrieve_by_external_id(instances, ids)
            )
            client.sap_writeback.mappings.retrieve.side_effect = lambda ids, ignore_unknown_ids=False: (
                retrieve_by_external_id(mappings, ids)
            )

            cmd = DumpResourceCommand(silent=True)
            cmd.dump_to_yamls(
                SAPWritebackFinder(client, ("endpointB", "endpointC")),
                output_dir=tmp_path,
                clean=False,
                verbose=False,
            )
            endpoint_loader = SAPEndpointIO(client)
            instance_loader = SAPInstanceIO(client)
            mapping_loader = SchemaMappingIO(client)
            endpoint_items = [read_yaml_file(path) for path in endpoint_loader.find_files(tmp_path)]
            instance_items = [read_yaml_file(path) for path in instance_loader.find_files(tmp_path)]
            mapping_items = [read_yaml_file(path) for path in mapping_loader.find_files(tmp_path)]

        assert {
            "endpoints": sorted(endpoint_items, key=lambda item: item["externalId"]),
            "instances": sorted(instance_items, key=lambda item: item["externalId"]),
            "mappings": sorted(mapping_items, key=lambda item: item["externalId"]),
        } == {
            "endpoints": [endpoint_loader.dump_resource(endpoint) for endpoint in selected_endpoints],
            "instances": [instance_loader.dump_resource(instances[1])],
            "mappings": [mapping_loader.dump_resource(mappings[1])],
        }
