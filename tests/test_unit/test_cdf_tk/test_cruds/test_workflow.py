from pathlib import Path
from typing import Literal
from unittest.mock import MagicMock

import pytest
from cognite.client.credentials import OAuthClientCredentials

from cognite_toolkit._cdf_tk.client import ToolkitClient, ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId, WorkflowVersionId
from cognite_toolkit._cdf_tk.client.resource_classes.session import (
    ClientCredentialsSessionRequest,
    SessionCreateResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_trigger import (
    ScheduleTriggerRule,
    WorkflowTriggerRequest,
    WorkflowTriggerResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_version import (
    CogniteFunctionRef,
    FunctionTaskParameters,
    IcebergSyncParameters,
    IcebergSyncTaskParameters,
    LineageInfo,
    SubworkflowTaskParameters,
    Task,
    TaskLineage,
    WorkflowDefinition,
    WorkflowVersionRequest,
    WorkflowVersionResponse,
)
from cognite_toolkit._cdf_tk.client.testing import monkeypatch_toolkit_client
from cognite_toolkit._cdf_tk.exceptions import ToolkitCycleError, ToolkitRequiredValueError
from cognite_toolkit._cdf_tk.feature_flags import FeatureFlag, Flags
from cognite_toolkit._cdf_tk.resource_ios import (
    DataProductIO,
    FunctionIO,
    SimulatorRoutineIO,
    TransformationIO,
    WorkflowIO,
    WorkflowTriggerIO,
    WorkflowVersionIO,
)
from cognite_toolkit._cdf_tk.utils import calculate_secure_hash
from cognite_toolkit._cdf_tk.yaml_classes import WorkflowVersionYAML


class TestWorkflowTriggerIO:
    def test_credentials_missing_raise(self) -> None:
        trigger_content = """externalId: daily-8am-utc
triggerRule:
    triggerType: schedule
    cronExpression: 0 8 * * *
workflowExternalId: wf_example_repeater
workflowVersion: v1
        """
        trigger_file = MagicMock(spec=Path)
        trigger_file.read_text.return_value = trigger_content

        config = MagicMock(spec=ToolkitClientConfig)
        config.is_strict_validation = True
        config.credentials = OAuthClientCredentials(
            client_id="toolkit-client-id",
            client_secret="toolkit-client-secret",
            token_url="https://cognite.com/token",
            scopes=["USER_IMPERSONATION"],
        )
        with monkeypatch_toolkit_client() as client:
            client.config = config
            loader = WorkflowTriggerIO(client)

        with pytest.raises(ToolkitRequiredValueError):
            loader.load_resource_file(trigger_file, {})
        client.config.is_strict_validation = False
        local_dict = loader.load_resource_file(trigger_file, {})[0]
        credentials = loader._authentication_by_id[loader.get_id(local_dict).external_id]
        assert credentials.client_id == "toolkit-client-id"
        assert credentials.client_secret == "toolkit-client-secret"

    def test_credentials_unchanged_changed(self) -> None:
        local_content = """externalId: daily-8am-utc
triggerRule:
  triggerType: schedule
  cronExpression: 0 8 * * *
workflowExternalId: wf_example_repeater
workflowVersion: v1
authentication:
  clientId: my-client-id
  clientSecret: my-client-secret
"""

        cdf_trigger = WorkflowTriggerResponse(
            external_id="daily-8am-utc",
            trigger_rule=ScheduleTriggerRule(cron_expression="0 8 * * *"),
            workflow_external_id="wf_example_repeater",
            workflow_version="v1",
            created_time=0,
            last_updated_time=0,
            is_paused=False,
            metadata={
                WorkflowTriggerIO._MetadataKey.secret_hash: calculate_secure_hash(
                    {"clientId": "my-client-id", "clientSecret": "my-client-secret"}, shorten=True
                )
            },
        )
        with monkeypatch_toolkit_client() as client:
            loader = WorkflowTriggerIO(client)

        filepath = MagicMock(spec=Path)
        filepath.read_text.return_value = local_content
        local_dumped = loader.load_resource_file(filepath, {})[0]
        cdf_dumped = loader.dump_resource(cdf_trigger, local_dumped)

        assert cdf_dumped == local_dumped

        filepath = MagicMock(spec=Path)
        filepath.read_text.return_value = local_content.replace("my-client-secret", "my-client-secret-changed")
        local_dumped = loader.load_resource_file(filepath, {})[0]
        cdf_dumped = loader.dump_resource(cdf_trigger, local_dumped)

        assert cdf_dumped != local_dumped

    def test_create_uses_client_credentials_session(self) -> None:
        credentials = ClientCredentialsSessionRequest(client_id="my-client-id", client_secret="my-client-secret")
        trigger = WorkflowTriggerRequest(
            external_id="daily-8am-utc",
            trigger_rule=ScheduleTriggerRule(cron_expression="0 8 * * *"),
            workflow_external_id="wf_example_repeater",
            workflow_version="v1",
        )
        with monkeypatch_toolkit_client() as client:
            client.sessions.create.return_value = [SessionCreateResponse(id=123, status="READY", nonce="my-nonce")]
            loader = WorkflowTriggerIO(client)
            loader._authentication_by_id["daily-8am-utc"] = credentials
            client.workflows.triggers.create.return_value = [
                WorkflowTriggerResponse(
                    external_id="daily-8am-utc",
                    trigger_rule=trigger.trigger_rule,
                    workflow_external_id="wf_example_repeater",
                    workflow_version="v1",
                    created_time=0,
                    last_updated_time=0,
                    is_paused=False,
                )
            ]
            loader.create([trigger])

        client.sessions.create.assert_called_once_with([credentials])
        client.workflows.triggers.pause.assert_not_called()
        client.workflows.triggers.resume.assert_not_called()

    @pytest.mark.parametrize(
        ("is_paused", "method_name"),
        [(True, "pause"), (False, "resume")],
    )
    def test_create_and_update_apply_pause_state(
        self, is_paused: bool, method_name: Literal["pause", "resume"], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        response = WorkflowTriggerResponse(
            external_id="daily-8am-utc",
            trigger_rule=ScheduleTriggerRule(cron_expression="0 8 * * *"),
            workflow_external_id="wf_example_repeater",
            workflow_version="v1",
            created_time=0,
            last_updated_time=0,
            is_paused=not is_paused,
        )
        trigger = response.as_request_resource()
        trigger.is_paused = is_paused

        with monkeypatch_toolkit_client() as client:
            client.sessions.create.return_value = [SessionCreateResponse(id=123, status="READY", nonce="my-nonce")]
            io = WorkflowTriggerIO(client)
            io._authentication_by_id["daily-8am-utc"] = ClientCredentialsSessionRequest(
                client_id="my-client-id", client_secret="my-client-secret"
            )
            client.workflows.triggers.create.return_value = [response]

            created = io.create([trigger])

        method = getattr(client.workflows.triggers, method_name)
        other = "resume" if method_name == "pause" else "pause"
        assert method.call_count == 1
        method.assert_called_with([trigger.as_id()])
        getattr(client.workflows.triggers, other).assert_not_called()
        assert created == [response]

    def test_dump_resource_keeps_is_paused(self, toolkit_client_cheap: ToolkitClient) -> None:
        dumped = WorkflowTriggerIO(toolkit_client_cheap).dump_resource(
            WorkflowTriggerResponse(
                external_id="daily-8am-utc",
                trigger_rule=ScheduleTriggerRule(cron_expression="0 8 * * *"),
                workflow_external_id="wf_example_repeater",
                workflow_version="v1",
                created_time=0,
                last_updated_time=0,
                is_paused=True,
            )
        )
        assert dumped == {
            "externalId": "daily-8am-utc",
            "triggerRule": {"triggerType": "schedule", "cronExpression": "0 8 * * *"},
            "workflowExternalId": "wf_example_repeater",
            "workflowVersion": "v1",
            "isPaused": True,
        }


class TestWorkflowVersionIODependencies:
    def test_get_dependencies_yields_static_task_references(self) -> None:
        resource = WorkflowVersionYAML.model_validate(
            {
                "workflowExternalId": "wf_main",
                "version": "v1",
                "workflowDefinition": {
                    "tasks": [
                        {
                            "externalId": "run_fn",
                            "type": "function",
                            "parameters": {"function": {"externalId": "my-function"}},
                        },
                        {
                            "externalId": "run_tr",
                            "type": "transformation",
                            "parameters": {"transformation": {"externalId": "my-transformation"}},
                        },
                        {
                            "externalId": "run_sim",
                            "type": "simulation",
                            "parameters": {"simulation": {"routineExternalId": "my-routine"}},
                        },
                        {
                            "externalId": "run_sub",
                            "type": "subworkflow",
                            "parameters": {
                                "subworkflow": {"workflowExternalId": "wf_child", "version": "v2"},
                            },
                        },
                    ]
                },
            }
        )

        actual = list(WorkflowVersionIO.get_dependencies(resource))

        assert actual == [
            (WorkflowIO, ExternalId(external_id="wf_main")),
            (FunctionIO, ExternalId(external_id="my-function")),
            (TransformationIO, ExternalId(external_id="my-transformation")),
            (SimulatorRoutineIO, ExternalId(external_id="my-routine")),
            (WorkflowVersionIO, WorkflowVersionId(workflow_external_id="wf_child", version="v2")),
        ]

    def test_get_dependencies_ignores_runtime_task_references(self) -> None:
        resource = WorkflowVersionYAML.model_validate(
            {
                "workflowExternalId": "wf_main",
                "version": "v1",
                "workflowDefinition": {
                    "tasks": [
                        {
                            "externalId": "run_fn",
                            "type": "function",
                            "parameters": {"function": {"externalId": "${upstream.output.functionId}"}},
                        },
                        {
                            "externalId": "run_tr",
                            "type": "transformation",
                            "parameters": {
                                "transformation": {"externalId": "${upstream.output.transformationId}"},
                            },
                        },
                    ]
                },
            }
        )

        actual = list(WorkflowVersionIO.get_dependencies(resource))

        assert actual == [(WorkflowIO, ExternalId(external_id="wf_main"))]

    def test_get_dependencies_yields_inline_subworkflow_task_references(self) -> None:
        resource = WorkflowVersionYAML.model_validate(
            {
                "workflowExternalId": "wf_main",
                "version": "v1",
                "workflowDefinition": {
                    "tasks": [
                        {
                            "externalId": "run_sub",
                            "type": "subworkflow",
                            "parameters": {
                                "subworkflow": {
                                    "tasks": [
                                        {
                                            "externalId": "nested_fn",
                                            "type": "function",
                                            "parameters": {"function": {"externalId": "nested-function"}},
                                        },
                                    ],
                                },
                            },
                        },
                    ],
                },
            }
        )

        actual = list(WorkflowVersionIO.get_dependencies(resource))

        assert actual == [
            (WorkflowIO, ExternalId(external_id="wf_main")),
            (FunctionIO, ExternalId(external_id="nested-function")),
        ]


class TestWorkflowVersionIO:
    def test_topological_sort_raises_on_cycle(self) -> None:
        dependencies = {
            "a": "b",
            "b": "c",
            "c": "a",  # This creates a cycle
        }

        workflows = [
            WorkflowVersionRequest(
                workflow_external_id=id_,
                version="v1",
                workflow_definition=WorkflowDefinition(
                    tasks=[
                        Task(
                            external_id=f"task_{id_}",
                            type="subworkflow",
                            parameters=SubworkflowTaskParameters(
                                subworkflow=WorkflowVersionId(workflow_external_id=dependency, version="v1")
                            ),
                        ),
                    ]
                ),
            )
            for id_, dependency in dependencies.items()
        ]

        with pytest.raises(ToolkitCycleError) as exc:
            WorkflowVersionIO.topological_sort(workflows)

        error = exc.value
        assert isinstance(error, ToolkitCycleError)
        assert error.args[1] == [
            WorkflowVersionId(workflow_external_id=id_, version="v1") for id_ in ["a", "c", "b", "a"]
        ]

    def test_iterate_by_parent_ids_filters_on_workflows_in_chunks(self) -> None:
        parent_ids = [ExternalId(external_id=f"wf_{no}") for no in range(101)]
        with monkeypatch_toolkit_client() as client:
            client.workflows.versions.iterate.return_value = []

            list(WorkflowVersionIO(client).iterate(parent_ids=parent_ids))

        requested_workflow_ids = [
            [item.external_id for item in call.kwargs["filter"].workflow_filters]
            for call in client.workflows.versions.iterate.call_args_list
        ]
        assert requested_workflow_ids == [[f"wf_{no}" for no in range(100)], ["wf_100"]]


class TestWorkflowVersionLineageAnnotation:
    @staticmethod
    def _response_with_lineage() -> WorkflowVersionResponse:
        return WorkflowVersionResponse(
            workflow_external_id="wf1",
            version="v1",
            workflow_definition=WorkflowDefinition(
                tasks=[
                    Task(
                        external_id="t1",
                        type="function",
                        parameters=FunctionTaskParameters(function=CogniteFunctionRef(external_id="my-func")),
                        lineage_annotation=TaskLineage(
                            sources=[LineageInfo(uri="cdf://cluster/project/domain/default/files/f1")]
                        ),
                    )
                ]
            ),
            created_time=0,
            last_updated_time=0,
        )

    def test_dump_resource_keeps_lineage_annotation_with_alpha_flag(self, monkeypatch: pytest.MonkeyPatch) -> None:
        original = FeatureFlag.is_enabled
        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda flag: flag is Flags.DATA_PRODUCTS or original(flag))
        with monkeypatch_toolkit_client() as client:
            loader = WorkflowVersionIO(client)

        dumped = loader.dump_resource(self._response_with_lineage())

        assert dumped["workflowDefinition"]["tasks"][0]["lineageAnnotation"] == {
            "sources": [{"uri": "cdf://cluster/project/domain/default/files/f1"}]
        }

    def test_dump_resource_strips_lineage_annotation_without_alpha_flag(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda _flag: False)
        with monkeypatch_toolkit_client() as client:
            loader = WorkflowVersionIO(client)

        dumped = loader.dump_resource(self._response_with_lineage())

        assert "lineageAnnotation" not in dumped["workflowDefinition"]["tasks"][0]

    def test_diff_list_lineage_sources(self) -> None:
        with monkeypatch_toolkit_client() as client:
            loader = WorkflowVersionIO(client)

        local = [{"uri": "cdf://cluster/project/domain/default/files/f1"}]
        cdf = [{"uri": "cdf://cluster/project/domain/default/files/f1"}]

        local_by_cdf, added = loader.diff_list(
            local, cdf, ("workflowDefinition", "tasks", 0, "lineageAnnotation", "sources")
        )

        assert local_by_cdf == {0: 0}
        assert added == []


class TestWorkflowVersionIcebergSync:
    def test_load_resource_file_preserves_workflow_input_references(self) -> None:
        raw_yaml = """workflowExternalId: cdf_zero-copy-sync-my-dp-1.0.0
version: "1"
workflowDefinition:
  tasks:
    - externalId: sync-view
      type: icebergSync
      parameters:
        icebergSync:
          dataProductExternalId: my-dp
          space: "${workflow.input.space}"
          viewExternalId: "${workflow.input.viewExternalId}"
          viewVersion: "${workflow.input.viewVersion}"
"""
        filepath = MagicMock(spec=Path)
        filepath.read_text.return_value = raw_yaml
        filepath.as_posix.return_value = "sync.WorkflowVersion.yaml"

        with monkeypatch_toolkit_client() as client:
            loader = WorkflowVersionIO(client)
            loaded_dicts = loader.load_resource_file(filepath, {"SOME_ENV": "val"})

        iceberg_params = loaded_dicts[0]["workflowDefinition"]["tasks"][0]["parameters"]["icebergSync"]
        assert iceberg_params == {
            "dataProductExternalId": "my-dp",
            "space": "${workflow.input.space}",
            "viewExternalId": "${workflow.input.viewExternalId}",
            "viewVersion": "${workflow.input.viewVersion}",
        }

    def test_load_resource_populates_project_from_client_config_when_omitted(self) -> None:
        local_dict = {
            "workflowExternalId": "cdf_zero-copy-sync-my-dp-1.0.0",
            "version": "1",
            "workflowDefinition": {
                "tasks": [
                    {
                        "externalId": "sync-view",
                        "type": "icebergSync",
                        "parameters": {
                            "icebergSync": {
                                "dataProductExternalId": "my-dp",
                                "space": "${workflow.input.space}",
                                "viewExternalId": "${workflow.input.viewExternalId}",
                                "viewVersion": "${workflow.input.viewVersion}",
                            }
                        },
                    }
                ]
            },
        }
        with monkeypatch_toolkit_client() as client:
            client.config.project = "target-cdf-project"
            loader = WorkflowVersionIO(client)
            request = loader.load_resource(local_dict)

        task_params = request.workflow_definition.tasks[0].parameters
        assert isinstance(task_params, IcebergSyncTaskParameters)
        assert task_params.iceberg_sync.project == "target-cdf-project"
        # Ensure caller dict is not mutated
        assert "project" not in local_dict["workflowDefinition"]["tasks"][0]["parameters"]["icebergSync"]

    def test_load_resource_preserves_explicit_project(self) -> None:
        local_dict = {
            "workflowExternalId": "cdf_zero-copy-sync-my-dp-1.0.0",
            "version": "1",
            "workflowDefinition": {
                "tasks": [
                    {
                        "externalId": "sync-view",
                        "type": "icebergSync",
                        "parameters": {
                            "icebergSync": {
                                "project": "explicit-project",
                                "dataProductExternalId": "my-dp",
                                "space": "my_space",
                                "viewExternalId": "Equipment",
                                "viewVersion": "v1",
                            }
                        },
                    }
                ]
            },
        }
        with monkeypatch_toolkit_client() as client:
            client.config.project = "target-cdf-project"
            loader = WorkflowVersionIO(client)
            request = loader.load_resource(local_dict)

        task_params = request.workflow_definition.tasks[0].parameters
        assert isinstance(task_params, IcebergSyncTaskParameters)
        assert task_params.iceberg_sync.project == "explicit-project"

    def test_dump_resource_strips_default_project_when_omitted_locally(self) -> None:
        local_dict = {
            "workflowExternalId": "cdf_zero-copy-sync-my-dp-1.0.0",
            "version": "1",
            "workflowDefinition": {
                "tasks": [
                    {
                        "externalId": "sync-view",
                        "type": "icebergSync",
                        "parameters": {
                            "icebergSync": {
                                "dataProductExternalId": "my-dp",
                                "space": "${workflow.input.space}",
                                "viewExternalId": "${workflow.input.viewExternalId}",
                                "viewVersion": "${workflow.input.viewVersion}",
                            }
                        },
                    }
                ]
            },
        }
        cdf_response = WorkflowVersionResponse(
            workflow_external_id="cdf_zero-copy-sync-my-dp-1.0.0",
            version="1",
            workflow_definition=WorkflowDefinition(
                tasks=[
                    Task(
                        external_id="sync-view",
                        type="icebergSync",
                        parameters=IcebergSyncTaskParameters(
                            iceberg_sync=IcebergSyncParameters(
                                project="target-cdf-project",
                                data_product_external_id="my-dp",
                                space="${workflow.input.space}",
                                view_external_id="${workflow.input.viewExternalId}",
                                view_version="${workflow.input.viewVersion}",
                            )
                        ),
                    )
                ]
            ),
            created_time=0,
            last_updated_time=0,
        )
        with monkeypatch_toolkit_client() as client:
            client.config.project = "target-cdf-project"
            loader = WorkflowVersionIO(client)
            dumped = loader.dump_resource(cdf_response, local_dict)

        assert dumped == local_dict

    def test_get_dependencies_yields_data_product_when_alpha_flag_enabled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        original = FeatureFlag.is_enabled
        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda flag: flag is Flags.DATA_PRODUCTS or original(flag))
        resource = WorkflowVersionYAML.model_validate(
            {
                "workflowExternalId": "cdf_zero-copy-sync-my-dp-1.0.0",
                "version": "1",
                "workflowDefinition": {
                    "tasks": [
                        {
                            "externalId": "sync-view",
                            "type": "icebergSync",
                            "parameters": {
                                "icebergSync": {
                                    "dataProductExternalId": "my-dp",
                                    "space": "${workflow.input.space}",
                                    "viewExternalId": "${workflow.input.viewExternalId}",
                                    "viewVersion": "${workflow.input.viewVersion}",
                                }
                            },
                        }
                    ]
                },
            }
        )

        actual = list(WorkflowVersionIO.get_dependencies(resource))

        assert actual == [
            (WorkflowIO, ExternalId(external_id="cdf_zero-copy-sync-my-dp-1.0.0")),
            (DataProductIO, ExternalId(external_id="my-dp")),
        ]

    def test_get_dependencies_skips_runtime_data_product_ref_or_disabled_flag(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(FeatureFlag, "is_enabled", lambda _flag: False)
        resource = WorkflowVersionYAML.model_validate(
            {
                "workflowExternalId": "cdf_zero-copy-sync-my-dp-1.0.0",
                "version": "1",
                "workflowDefinition": {
                    "tasks": [
                        {
                            "externalId": "sync-view",
                            "type": "icebergSync",
                            "parameters": {
                                "icebergSync": {
                                    "dataProductExternalId": "my-dp",
                                    "space": "${workflow.input.space}",
                                    "viewExternalId": "${workflow.input.viewExternalId}",
                                    "viewVersion": "${workflow.input.viewVersion}",
                                }
                            },
                        }
                    ]
                },
            }
        )

        assert list(WorkflowVersionIO.get_dependencies(resource)) == [
            (WorkflowIO, ExternalId(external_id="cdf_zero-copy-sync-my-dp-1.0.0"))
        ]
