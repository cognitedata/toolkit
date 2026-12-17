import os
from collections.abc import Iterator
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest
from cognite.client.data_classes import ClientCredentials
from cognite.client.data_classes.functions import Function
from pydantic import JsonValue
from questionary import Choice
from rich.console import Console

from cognite_toolkit._cdf_tk.client.api.workflow_executions import WorkflowExecutionsAPI
from cognite_toolkit._cdf_tk.client.api.workflow_triggers import WorkflowTriggersAPI
from cognite_toolkit._cdf_tk.client.api.workflow_versions import WorkflowVersionsAPI
from cognite_toolkit._cdf_tk.client.api.workflows import WorkflowsAPI
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.client.identifiers import WorkflowVersionId as ToolkitWorkflowVersionId
from cognite_toolkit._cdf_tk.client.resource_classes.function import FunctionResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function_call import FunctionCallResponse
from cognite_toolkit._cdf_tk.client.resource_classes.session import SessionCreateResponse
from cognite_toolkit._cdf_tk.client.resource_classes.transformation import (
    Column,
    SQLQueryResponse,
    TransformationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.transformation import (
    NonceCredentials as TransformationNonceCredentials,
)
from cognite_toolkit._cdf_tk.client.resource_classes.transformation_job import (
    TransformationJobMetricResponse,
    TransformationJobResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_execution import (
    WorkflowExecutionDetailedResponse,
    WorkflowExecutionResponse,
    WorkflowTaskExecution,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_trigger import WorkflowTriggerResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_version import WorkflowVersionResponse
from cognite_toolkit._cdf_tk.commands import (
    BuildV2Command,
    RunFunctionCommand,
    RunWorkflowV2Command,
)
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildLineage
from cognite_toolkit._cdf_tk.commands.run import FunctionCallArgs, RunTransformationV2Command
from cognite_toolkit._cdf_tk.data_classes import OutputFormat
from cognite_toolkit._cdf_tk.exceptions import AuthorizationError, ToolkitMissingResourceError, ToolkitValueError
from tests.data import RUN_DATA
from tests.test_unit.approval_client import ApprovalToolkitClient
from tests.test_unit.utils import MockQuestionary


def _transformation_response(external_id: str, name: str, query: str = "SELECT 1") -> TransformationResponse:
    return TransformationResponse(
        id=abs(hash(external_id)) % 10_000,
        external_id=external_id,
        name=name,
        ignore_null_fields=True,
        created_time=1,
        last_updated_time=1,
        query=query,
        is_public=True,
        conflict_mode="upsert",
        destination={"type": "assets"},
        owner="test",
        owner_is_current_user=True,
        has_source_oidc_credentials=False,
        has_destination_oidc_credentials=False,
    )


def _transformation_job(status: str, external_id: str = "tr_assets") -> TransformationJobResponse:
    return TransformationJobResponse(
        id=1,
        uuid="job-uuid",
        status=status,
        transformation_id=1,
        transformation_external_id=external_id,
        source_project="my-project",
        destination_project="my-project",
        destination={"type": "assets"},
        conflict_mode="upsert",
        query="SELECT 1",
        ignore_null_fields=True,
        created_time=1,
    )


class TestRunTransformationV2:
    @staticmethod
    def _mock_client() -> MagicMock:
        client = MagicMock()
        client.config.project = "my-project"
        client.sessions.create_one_shot_token_exchange_session.return_value = SessionCreateResponse(
            id=42, status="READY", nonce="dummy-nonce"
        )
        client.transformations.run.return_value = _transformation_job("Created")
        return client

    def test_run_transformation(self) -> None:
        client = self._mock_client()

        result = RunTransformationV2Command().run_transformation(client, "tr_assets", is_dry_run=False, wait=False)

        assert result is True
        client.transformations.run.assert_called_once_with(
            ExternalId(external_id="tr_assets"),
            nonce=TransformationNonceCredentials(session_id=42, nonce="dummy-nonce", cdf_project_name="my-project"),
        )

    def test_run_transformation_dry_run(self) -> None:
        client = self._mock_client()
        client.transformations.retrieve.return_value = [
            _transformation_response("tr_assets", "Assets", query="SELECT * FROM assets")
        ]
        client.transformations.run_query_preview.return_value = SQLQueryResponse(
            schema_=[Column(name="id", sql_type="INT", type="INT", nullable=False)],
            results=[{"id": 1}],
        )

        result = RunTransformationV2Command().run_transformation(client, "tr_assets", is_dry_run=True, wait=False)

        assert result is True
        client.transformations.run.assert_not_called()
        client.transformations.run_query_preview.assert_called_once_with(
            "SELECT * FROM assets", convert_to_string=False
        )

    @patch("cognite_toolkit._cdf_tk.commands.run.time.sleep")
    def test_run_transformation_wait(self, _sleep: MagicMock) -> None:
        client = self._mock_client()
        client.transformations.jobs.retrieve.side_effect = [
            [_transformation_job("Running")],
            [_transformation_job("Completed")],
        ]
        client.transformations.jobs.list_metrics.return_value = [
            TransformationJobMetricResponse(timestamp=1_622_547_800_000, name="assets.read", count=10),
        ]

        result = RunTransformationV2Command().run_transformation(client, "tr_assets", is_dry_run=False, wait=True)

        assert result is True
        client.transformations.jobs.list_metrics.assert_called_once_with(1)

    def test_run_transformation_interactive(self, monkeypatch: pytest.MonkeyPatch) -> None:
        transformations = [
            _transformation_response("tr_assets", "Assets"),
            _transformation_response("tr_events", "Events"),
            _transformation_response("tr_files", "Files"),
        ]

        def select_transformation(choices) -> str:
            assert len(choices) == 3
            return choices[1].value

        answers = [select_transformation, False, False]
        with MockQuestionary(RunTransformationV2Command.__module__, answers):
            client = self._mock_client()
            client.transformations.list.return_value = transformations

            result = RunTransformationV2Command().run_transformation(client, None, is_dry_run=False, wait=False)

        assert result is True
        client.transformations.list.assert_called_once_with(limit=None)
        client.transformations.run.assert_called_once_with(
            ExternalId(external_id="tr_events"),
            nonce=TransformationNonceCredentials(session_id=42, nonce="dummy-nonce", cdf_project_name="my-project"),
        )

    def test_run_transformation_interactive_no_transformations(self) -> None:
        client = self._mock_client()
        client.transformations.list.return_value = []

        with pytest.raises(ToolkitMissingResourceError, match="No transformations found"):
            RunTransformationV2Command().run_transformation(client, None, is_dry_run=False, wait=False)

    def test_run_local(
        self, toolkit_client_approval: ApprovalToolkitClient, env_vars_with_client: EnvironmentVariables
    ) -> None:
        run_query_preview = toolkit_client_approval.mock_client.transformations.run_query_preview
        run_query_preview.return_value = SQLQueryResponse(
            schema_=[Column(name="externalId", sql_type="STRING", type="STRING", nullable=True)],
            results=[{"externalId": "my_asset"}],
        )

        result = RunTransformationV2Command().run_local(
            env_vars_with_client, RUN_DATA, "tr_assets", config_yaml=RUN_DATA / "config.dev.yaml"
        )

        assert result is True
        run_query_preview.assert_called_once_with(
            "SELECT externalId, name FROM `oid`.`assets`\n", convert_to_string=False, limit=100, source_limit=100
        )

    def test_run_local_json_output(
        self,
        toolkit_client_approval: ApprovalToolkitClient,
        env_vars_with_client: EnvironmentVariables,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        toolkit_client_approval.mock_client.transformations.run_query_preview.return_value = SQLQueryResponse(
            schema_=[Column(name="externalId", sql_type="STRING", type="STRING", nullable=True)],
            results=[{"externalId": "my_asset"}],
        )

        RunTransformationV2Command().run_local(
            env_vars_with_client,
            RUN_DATA,
            "tr_assets",
            config_yaml=RUN_DATA / "config.dev.yaml",
            output_format=OutputFormat.json_compact,
        )

        assert capsys.readouterr().out == (
            '{"externalId":"tr_assets","schema":[{"name":"externalId","sqlType":"STRING","type":"STRING",'
            '"nullable":true}],"results":[{"externalId":"my_asset"}]}\n'
        )


@pytest.fixture(scope="session")
def function_build_folder() -> BuildLineage:
    # Session-scoped fixtures run before the function-scoped autouse fixture that unsets CDF_PROJECT.
    with pytest.MonkeyPatch.context() as mp:
        mp.delenv("CDF_PROJECT", raising=False)
        return BuildV2Command(print_warning=False, silent=True).tmp_build(
            RUN_DATA,
            RUN_DATA / "config.dev.yaml",
        )


@pytest.fixture
def mock_function_venv() -> Iterator[MagicMock]:
    with patch("cognite_toolkit._cdf_tk.commands._virtual_env.FunctionVirtualEnvironment") as mock_cls:
        yield mock_cls.return_value


class TestRunFunction:
    @pytest.mark.parametrize(
        "data_source, data",
        [
            pytest.param("daily-8pm-utc", None, id="schedule"),
            pytest.param(None, '{"breakfast": "toast", "count": 2}', id="inline data"),
        ],
    )
    def test_run_function_live(
        self,
        data_source: str | None,
        data: str | None,
        toolkit_client_approval: ApprovalToolkitClient,
        env_vars_with_client: EnvironmentVariables,
    ) -> None:
        function = Function(
            id=1234567890,
            created_time=1_700_000_000_000,
            name="test3",
            external_id="fn_test3",
            description="Returns the input data, secrets, and function info.",
            owner="pytest",
            status="RUNNING",
            file_id=1234567890,
            function_path="./handler.py",
            secrets={"my_secret": "***"},
        )
        toolkit_client_approval.append(Function, function)
        toolkit_client_approval.mock_client.functions.retrieve.side_effect = None
        toolkit_client_approval.mock_client.functions.retrieve.return_value = [
            FunctionResponse(
                id=function.id,
                created_time=function.created_time,
                name=function.name,
                external_id=function.external_id,
                description=function.description,
                owner=function.owner,
                status="Ready",
                file_id=function.file_id,
                function_path=function.function_path,
                secrets=function.secrets,
            )
        ]
        toolkit_client_approval.mock_client.functions.calls.call.return_value = FunctionCallResponse(
            id=1234567890,
            status="Running",
            start_time=1_700_000_000_000,
            function_id=1234567890,
        )
        cmd = RunFunctionCommand()

        cmd.run_cdf(
            env_vars_with_client,
            organization_dir=RUN_DATA,
            build_env_name="dev",
            external_id="fn_test3",
            data_source=data_source,
            wait=False,
            config_yaml=RUN_DATA / "config.dev.yaml",
            data=data,
        )
        call = toolkit_client_approval.mock_client.functions.calls.call
        assert call.called
        if data is not None:
            assert call.call_args.kwargs["data"] == {"breakfast": "toast", "count": 2}

    def test_run_function_live_session_error(
        self,
        toolkit_client_approval: ApprovalToolkitClient,
        env_vars_with_client: EnvironmentVariables,
    ) -> None:
        env_vars_with_client.LOGIN_FLOW = "token"
        client = toolkit_client_approval.mock_client
        client.functions.retrieve.side_effect = None
        client.functions.retrieve.return_value = [
            FunctionResponse(
                id=1,
                created_time=1,
                name="test3",
                external_id="fn_test3",
                status="Ready",
                file_id=1,
            )
        ]
        client.sessions.create_one_shot_token_exchange_session.side_effect = ToolkitAPIError(
            "Invalid access token from identity provider", code=400
        )

        with pytest.raises(AuthorizationError, match="LOGIN_FLOW=client_credentials"):
            RunFunctionCommand().run_cdf(
                env_vars_with_client,
                organization_dir=RUN_DATA,
                build_env_name="dev",
                external_id="fn_test3",
                wait=False,
                config_yaml=RUN_DATA / "config.dev.yaml",
                data="{}",
            )
        client.functions.calls.call.assert_not_called()

    @patch.dict(
        os.environ,
        {
            "IDP_FUN_CLIENT_ID": "dummy",
            "IDP_FUN_CLIENT_SECRET": "dummy",
        },
    )
    def test_run_local_function(
        self, env_vars_with_client_cheap: EnvironmentVariables, mock_function_venv: MagicMock
    ) -> None:
        cmd = RunFunctionCommand()

        cmd.run_local(
            env_vars=env_vars_with_client_cheap,
            organization_dir=RUN_DATA,
            build_env_name="dev",
            external_id="fn_test3",
            data_source="daily-8pm-utc",
            rebuild_env=False,
            config_yaml=RUN_DATA / "config.dev.yaml",
            virtual_env_folder_name="function_local_venvs_test_run_local_function",
        )

        mock_function_venv.create.assert_called_once()
        assert mock_function_venv.execute.call_count == 2

    @patch.dict(
        os.environ,
        {
            "IDP_WF_CLIENT_ID": "dummy",
            "IDP_WF_CLIENT_SECRET": "dummy",
        },
    )
    def test_run_local_function_with_workflow(
        self, env_vars_with_client_cheap: EnvironmentVariables, mock_function_venv: MagicMock
    ) -> None:
        cmd = RunFunctionCommand()

        cmd.run_local(
            env_vars=env_vars_with_client_cheap,
            organization_dir=RUN_DATA,
            build_env_name="dev",
            external_id="fn_test3",
            data_source="workflow",
            rebuild_env=False,
            config_yaml=RUN_DATA / "config.dev.yaml",
            virtual_env_folder_name="function_local_venvs_test_run_local_function_workflow",
        )

        mock_function_venv.create.assert_called_once()
        assert mock_function_venv.execute.call_count == 2

    @pytest.mark.parametrize(
        "data_source, expected",
        [
            pytest.param(
                "workflow",
                FunctionCallArgs(
                    data={
                        "breakfast": "today: egg and bacon",
                        "lunch": "today: a chicken",
                        "dinner": "today: steak with stakes on the side",
                    },
                    authentication=ClientCredentials(
                        client_id="workflow_client_id",
                        client_secret="workflow_client_secret",
                    ),
                    client_id_env_name="IDP_WF_CLIENT_ID",
                    client_secret_env_name="IDP_WF_CLIENT_SECRET",
                ),
                id="workflow",
            ),
            pytest.param(
                "daily-8am-utc",
                FunctionCallArgs(
                    data={
                        "breakfast": "today: peanut butter sandwich and coffee",
                        "lunch": "today: greek salad and water",
                        "dinner": "today: steak and red wine",
                    },
                    authentication=ClientCredentials(
                        client_id="function_client_id",
                        client_secret="function_client_secret",
                    ),
                    client_id_env_name="IDP_FUN_CLIENT_ID",
                    client_secret_env_name="IDP_FUN_CLIENT_SECRET",
                ),
                id="daily-8pm-utc",
            ),
        ],
    )
    def test_get_call_args(
        self, data_source: str, expected: FunctionCallArgs, function_build_folder: BuildLineage
    ) -> None:
        auth = expected.authentication
        assert auth is not None and expected.client_id_env_name and expected.client_secret_env_name
        environment_variables: dict[str, str | None] = {
            expected.client_id_env_name: auth.client_id,
            expected.client_secret_env_name: auth.client_secret,
        }
        actual = RunFunctionCommand._get_call_args(
            data_source, "fn_test3", function_build_folder, environment_variables, is_interactive=False
        )

        assert actual == expected

    @pytest.mark.parametrize(
        "data, data_source, match",
        [
            pytest.param("{not json", None, "Invalid JSON", id="invalid json"),
            pytest.param("[1, 2]", None, "Expected a JSON object", id="not an object"),
            pytest.param('{"a": NaN}', None, "NaN is not supported", id="nan"),
            pytest.param('{"a": -Infinity}', None, "-Infinity is not supported", id="infinity"),
            pytest.param('{"a": 1}', "daily-8pm-utc", "Cannot use both --data and --schedule", id="both"),
        ],
    )
    def test_parse_data_option_invalid(self, data: str, data_source: str | None, match: str) -> None:
        with pytest.raises(ToolkitValueError, match=match):
            RunFunctionCommand._parse_data_option(data, data_source)


def _workflow_version(
    external_id: str = "workflow", version: str = "v1", last_updated_time: int = 0
) -> WorkflowVersionResponse:
    return WorkflowVersionResponse.model_validate(
        {
            "workflowExternalId": external_id,
            "version": version,
            "workflowDefinition": {
                "tasks": [
                    {
                        "externalId": "task1",
                        "type": "function",
                        "parameters": {"function": {"externalId": "fn_test3"}},
                        "timeout": 60,
                        "retries": 1,
                    }
                ]
            },
            "createdTime": 0,
            "lastUpdatedTime": last_updated_time,
        }
    )


def _workflow_execution(status: str = "RUNNING") -> WorkflowExecutionResponse:
    return WorkflowExecutionResponse.model_validate(
        {
            "id": "1234567890",
            "workflowExternalId": "workflow",
            "version": "v1",
            "status": status,
            "createdTime": int(datetime.now().timestamp() * 1000),
        }
    )


def _task_execution(
    id_: str,
    external_id: str,
    status: str,
    output: JsonValue = None,
    reason_for_incompletion: str | None = None,
) -> WorkflowTaskExecution:
    now_ms = int(datetime.now().timestamp() * 1000)
    return WorkflowTaskExecution.model_validate(
        {
            "id": id_,
            "externalId": external_id,
            "status": status,
            "startTime": now_ms,
            "endTime": None if status in ("SCHEDULED", "IN_PROGRESS") else now_ms + 1000,
            "output": output,
            "reasonForIncompletion": reason_for_incompletion,
        }
    )


def _detailed_execution(status: str, executed_tasks: list[WorkflowTaskExecution]) -> WorkflowExecutionDetailedResponse:
    return WorkflowExecutionDetailedResponse.model_validate(
        {
            "id": "1234567890",
            "workflowExternalId": "workflow",
            "version": "v1",
            "status": status,
            "createdTime": int(datetime.now().timestamp() * 1000),
            "workflowDefinition": _workflow_version().workflow_definition.dump(),
            "executedTasks": executed_tasks,
        }
    )


@pytest.fixture
def workflow_client() -> MagicMock:
    """Ad-hoc mock of the parts of the ToolkitClient that RunWorkflowV2Command uses."""
    client = MagicMock()
    # The command passes the console to rich.Progress, which does not accept a mock.
    client.console = Console()
    client.sessions.create_one_shot_token_exchange_session.return_value = SessionCreateResponse(
        id=1, status="READY", nonce="dummy-nonce"
    )
    client.workflows = MagicMock(spec=WorkflowsAPI)
    client.workflows.versions = MagicMock(spec_set=WorkflowVersionsAPI)
    client.workflows.triggers = MagicMock(spec_set=WorkflowTriggersAPI)
    client.workflows.executions = MagicMock(spec_set=WorkflowExecutionsAPI)
    client.workflows.executions.run.return_value = _workflow_execution()
    return client


class TestRunWorkflowV2:
    def test_run_workflow(self, workflow_client: MagicMock) -> None:
        client = workflow_client
        client.workflows.versions.retrieve.return_value = [_workflow_version()]

        assert (
            RunWorkflowV2Command().run_workflow(
                client,
                external_id="workflow",
                version="v1",
                wait=False,
            )
            is True
        )
        client.workflows.executions.run.assert_called_once_with(
            ToolkitWorkflowVersionId(workflow_external_id="workflow", version="v1"),
            nonce="dummy-nonce",
            input=None,
        )

    def test_run_workflow_without_version_runs_last_updated(self, workflow_client: MagicMock) -> None:
        client = workflow_client
        client.workflows.versions.list.return_value = [
            _workflow_version(version="v1", last_updated_time=1),
            _workflow_version(version="v2", last_updated_time=2),
        ]

        RunWorkflowV2Command().run_workflow(
            client,
            external_id="workflow",
            version=None,
            wait=False,
        )

        client.workflows.executions.run.assert_called_once_with(
            ToolkitWorkflowVersionId(workflow_external_id="workflow", version="v2"),
            nonce="dummy-nonce",
            input=None,
        )

    def test_run_workflow_interactive_uses_trigger_input(
        self, workflow_client: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def trigger(external_id: str, workflow_external_id: str, workflow_version: str) -> WorkflowTriggerResponse:
            return WorkflowTriggerResponse.model_validate(
                {
                    "externalId": external_id,
                    "triggerRule": {"triggerType": "schedule", "cronExpression": "0 0 * * *"},
                    "workflowExternalId": workflow_external_id,
                    "workflowVersion": workflow_version,
                    "input": {"breakfast": f"input from {external_id}"},
                    "createdTime": 0,
                    "lastUpdatedTime": 0,
                    "isPaused": False,
                }
            )

        client = workflow_client
        client.workflows.versions.list.return_value = [_workflow_version()]
        # The API cannot filter triggers, so it returns the triggers of every workflow.
        client.workflows.triggers.list.return_value = [
            trigger("other_workflow_trigger", "other_workflow", "v1"),
            trigger("my_trigger", "workflow", "v1"),
            trigger("other_version_trigger", "workflow", "v2"),
        ]

        def select_workflow(choices: list[Choice]) -> object:
            assert len(choices) == 1
            return choices[0].value

        # 1. Select the workflow, 2. confirm using the trigger input, 3. confirm not to wait.
        answers = [select_workflow, True, False]
        with MockQuestionary(RunWorkflowV2Command.__module__, answers):
            RunWorkflowV2Command().run_workflow(
                client,
                external_id=None,
                version=None,
                wait=False,
            )

        client.workflows.executions.run.assert_called_once_with(
            ToolkitWorkflowVersionId(workflow_external_id="workflow", version="v1"),
            nonce="dummy-nonce",
            input={"breakfast": "input from my_trigger"},
        )

    @patch("cognite_toolkit._cdf_tk.commands.run.time.sleep")
    def test_run_workflow_wait_for_completion(self, _sleep: MagicMock, workflow_client: MagicMock) -> None:
        client = workflow_client
        client.workflows.versions.retrieve.return_value = [_workflow_version()]
        client.workflows.executions.retrieve.side_effect = [
            [_detailed_execution("RUNNING", [_task_execution("1", "task1", "IN_PROGRESS")])],
            [_detailed_execution("COMPLETED", [_task_execution("1", "task1", "COMPLETED")])],
        ]

        assert (
            RunWorkflowV2Command().run_workflow(
                client,
                external_id="workflow",
                version="v1",
                wait=True,
            )
            is True
        )
        assert client.workflows.executions.retrieve.call_count == 2

    def test_run_workflow_missing_version(self, workflow_client: MagicMock) -> None:
        client = workflow_client
        client.workflows.versions.retrieve.return_value = []

        with pytest.raises(ToolkitMissingResourceError, match="Could not find workflow"):
            RunWorkflowV2Command().run_workflow(
                client,
                external_id="workflow",
                version="v2",
                wait=False,
            )

    def test_finished_task_count_counts_tasks_not_attempts(self) -> None:
        """A retried task has one execution per attempt, but is still a single task."""
        execution = _detailed_execution(
            "RUNNING",
            [
                _task_execution("1", "task1", "FAILED"),
                _task_execution("2", "task1", "COMPLETED"),
                _task_execution("3", "task2", "IN_PROGRESS"),
            ],
        )

        assert RunWorkflowV2Command._finished_task_count(execution) == 1

    def test_report_attempt_reports_failure_and_retry_once(self) -> None:
        progress = MagicMock()
        reported: set[str] = set()
        failed = _task_execution("1", "task1", "FAILED", reason_for_incompletion="boom")
        retry = _task_execution("2", "task1", "IN_PROGRESS")

        RunWorkflowV2Command._report_attempt(progress, failed, 1, reported)
        RunWorkflowV2Command._report_attempt(progress, retry, 2, reported)
        # The same attempts are seen again on the next poll, and must not be reported twice.
        RunWorkflowV2Command._report_attempt(progress, failed, 1, reported)
        RunWorkflowV2Command._report_attempt(progress, retry, 2, reported)

        assert [call.args[0] for call in progress.console.print.call_args_list] == [
            "[red]Task 'task1' attempt 1 FAILED[/]: boom",
            "[yellow]Retrying task 'task1' (attempt 2)[/]",
        ]

    @patch("cognite_toolkit._cdf_tk.commands.run.print")
    def test_print_tasks_groups_attempts_and_truncates_output(self, print_: MagicMock) -> None:
        execution = _detailed_execution(
            "COMPLETED",
            [
                _task_execution("1", "task1", "FAILED", reason_for_incompletion="boom"),
                _task_execution("2", "task1", "COMPLETED", output={"result": "ok"}),
                _task_execution("3", "task2", "COMPLETED", output="a" * 60),
            ],
        )

        RunWorkflowV2Command._print_tasks(
            ToolkitWorkflowVersionId(workflow_external_id="workflow", version="v1"), execution
        )

        table = print_.call_args.args[0]
        rendered = {column.header: list(column._cells) for column in table.columns}
        assert {key: rendered[key] for key in ("Task", "Attempt", "Status", "Output")} == {
            "Task": ["task1 (2 attempts)", "", "task2"],
            "Attempt": ["1/2", "2/2", "1"],
            "Status": ["FAILED", "COMPLETED", "COMPLETED"],
            "Output": ["", '{"result": "ok"}', f"{'a' * 49}…"],
        }
