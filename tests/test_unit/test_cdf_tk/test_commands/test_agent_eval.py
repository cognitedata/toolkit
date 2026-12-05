import json
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx2
import pytest
import respx
from rich.console import Console

from cognite_toolkit._cdf_tk.client import ToolkitClient, ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import (
    AgentChatResponse,
    AgentChatToolConfirmationRequest,
)
from cognite_toolkit._cdf_tk.client.testing import ToolkitClientMock
from cognite_toolkit._cdf_tk.commands.agent_eval import AgentEvalCommand, AgentEvalError
from cognite_toolkit._cdf_tk.commands.agent_eval._agent_file import resolve_agent_file
from cognite_toolkit._cdf_tk.commands.agent_eval._judge import (
    DEFAULT_JUDGE_MODEL,
    JUDGE_MODEL_ENV,
    resolve_judge_model_id,
)
from cognite_toolkit._cdf_tk.commands.agent_eval._models import EvalTool, ToolCall
from cognite_toolkit._cdf_tk.commands.agent_eval._runner import EvalRunner
from cognite_toolkit._cdf_tk.commands.agent_eval._suite import (
    check_tool_scorers_have_tools,
    filter_eval_cases,
    load_eval_cases,
)
from cognite_toolkit._cdf_tk.commands.agent_eval.command import AgentEvalResult
from cognite_toolkit._cdf_tk.utils.file import yaml_safe_dump
from tests.test_unit.utils import MockQuestionary

# Eval suites are built as dicts and written to eval/eval.yaml.


@pytest.fixture(autouse=True)
def no_judge_model_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep a developer's EVAL_JUDGE_MODEL from changing the judge model the tests expect."""
    monkeypatch.delenv(JUDGE_MODEL_ENV, raising=False)


def suite(*cases: dict, **root: Any) -> dict:
    return {**root, "cases": list(cases)}


def case(id: str, *turns: dict, **fields: Any) -> dict:
    return {"id": id, **fields, "turns": list(turns)}


def turn(input: str, *scorers: dict) -> dict:
    return {"input": input, "scorers": list(scorers)} if scorers else {"input": input}


def correctness(criteria: str) -> dict:
    return {"type": "correctness", "criteria": criteria}


def tool(name: str, description: str) -> dict:
    return {"name": name, "description": description}


FIND_ASSETS = tool("find_assets", "Finds assets")


def write_suite(root: Path, content: dict) -> None:
    (root / "eval").mkdir(parents=True, exist_ok=True)
    (root / "eval" / "eval.yaml").write_text(yaml_safe_dump(content), encoding="utf-8")


LOCAL_AGENT = {
    "externalId": "local_agent",
    "name": "Local agent",
    "model": "azure/gpt-4.1",
    "runtimeVersion": "1",
    "tools": [{"type": "askDocument", "name": "ask_document", "description": "Answers questions about documents"}],
}


# Responses from the agent chat and the judge (chat completions) endpoints.


def agent_reply(
    text: str = "", actions: list[dict] | None = None, cursor: str | None = "c1", tool_calls: dict | None = None
) -> httpx2.Response:
    message: dict[str, Any] = {"role": "agent", "content": {"type": "text", "text": text}, "actions": actions or []}
    if tool_calls:
        data = [
            {
                "type": "toolCall",
                "toolCall": {"id": "t1", "name": name, "toolType": "queryKnowledgeGraph", "input": input, "result": {}},
            }
            for name, input in tool_calls.items()
        ]
        message["reasoning"] = [{"content": [{"type": "text", "text": "Looking up"}], "data": data}]
    response: dict[str, Any] = {"type": "result", "messages": [message]}
    if cursor is not None:
        response["cursor"] = cursor
    return httpx2.Response(200, json={"agentExternalId": "my_agent", "response": response})


def judge_reply(label: str, explanation: str) -> httpx2.Response:
    content = json.dumps({"explanation": explanation, "label": label})
    return httpx2.Response(
        200,
        json={
            "id": "c1",
            "created": 0,
            "model": "azure/gpt-5",
            "choices": [{"index": 0, "message": {"content": content}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
        },
    )


TOOL_CONFIRMATION = {
    "type": "toolConfirmation",
    "actionId": "a1",
    "toolConfirmation": {
        "content": {"type": "text", "text": "Run this code?"},
        "toolName": "run_code",
        "toolDescription": "Runs Python code",
        "toolType": "runPythonCode",
        "toolArguments": {},
    },
}

USER_SESSION = {
    "type": "userSession",
    "actionId": "a2",
    "userSession": {
        "content": {"type": "text", "text": "Run as you?"},
        "toolName": "run_code",
        "toolDescription": "Runs Python code",
        "toolType": "runPythonCode",
        "toolArguments": {},
    },
}

EXPECTED_JUDGE_SYSTEM_MESSAGE = (
    "Respond with a single valid JSON object only. No markdown code fences or extra text.\n"
    'The JSON must conform to this schema: {"$schema":"http://json-schema.org/draft-07/schema#","type":"object",'
    '"properties":{"explanation":{"type":"string"},"label":{"type":"string","enum":["correct","incorrect"]}},'
    '"required":["explanation","label"],"additionalProperties":false}'
)


def request_body(call: respx.models.Call) -> dict:
    return json.loads(call.request.content)


class TestLoadEvalCases:
    @pytest.mark.parametrize(
        "content, message",
        [
            pytest.param(suite(), "No eval cases found.", id="no cases"),
            pytest.param(
                suite(case("a", turn("Hi", {"type": "unknown"}))),
                "Input tag 'unknown' found using 'type' does not match any of the expected tags",
                id="scorer type",
            ),
            pytest.param(
                suite(case("a", turn("Hi"))),
                'Case "a" (eval/eval.yaml) has no scored turns',
                id="no scored turns",
            ),
        ],
    )
    def test_invalid_suites(self, tmp_path: Path, content: dict, message: str) -> None:
        write_suite(tmp_path, content)

        with pytest.raises(AgentEvalError) as exc_info:
            load_eval_cases(tmp_path)

        assert message in exc_info.value.message

    def test_case_tools_override_root_tools(self, tmp_path: Path) -> None:
        tool_selection = turn("Hi", {"type": "toolSelection"})
        write_suite(
            tmp_path,
            suite(
                case("inherits", tool_selection),
                case("overrides", tool_selection, tools=[tool("case_tool", "From the case")]),
                tools=[tool("root_tool", "From the root")],
            ),
        )

        cases = load_eval_cases(tmp_path)

        assert [[tool.name for tool in case.tools or []] for case in cases] == [["root_tool"], ["case_tool"]]

    @pytest.mark.parametrize(
        "files, expected_source",
        [
            pytest.param(["eval.yaml"], "eval.yaml", id="in the directory"),
            pytest.param(["eval/eval.yaml"], "eval/eval.yaml", id="in eval"),
            pytest.param(["suites/smoke/eval.yaml", ".venv/x/eval.yaml"], "suites/smoke/eval.yaml", id="nested"),
        ],
    )
    def test_finds_suite(self, tmp_path: Path, files: list[str], expected_source: str) -> None:
        for file in files:
            (tmp_path / file).parent.mkdir(parents=True, exist_ok=True)
            (tmp_path / file).write_text(yaml_safe_dump(suite(case("a", turn("Hi", correctness("Greets"))))))

        (loaded,) = load_eval_cases(tmp_path)

        assert loaded.source == expected_source

    @pytest.mark.parametrize(
        "files, message",
        [
            pytest.param(["eval.yaml", "eval/eval.yaml"], "Found both eval suite layouts", id="both layouts"),
            pytest.param(["a/eval.yaml", "b/eval.yaml"], "Found multiple eval.yaml files", id="several nested"),
            pytest.param([], "No eval suite config found", id="none"),
        ],
    )
    def test_suite_lookup_errors(self, tmp_path: Path, files: list[str], message: str) -> None:
        for file in files:
            (tmp_path / file).parent.mkdir(parents=True, exist_ok=True)
            (tmp_path / file).write_text(yaml_safe_dump(suite(case("a", turn("Hi", correctness("Greets"))))))

        with pytest.raises(AgentEvalError, match=message):
            load_eval_cases(tmp_path)

    def test_includes_files(self, tmp_path: Path) -> None:
        scored = turn("Hi", correctness("Greets"))
        write_suite(
            tmp_path,
            {
                "include": ["cases/pumps.yaml"],
                "tools": [tool("root_tool", "From the root")],
                "cases": [case("root_case", scored)],
            },
        )
        (tmp_path / "eval" / "cases").mkdir()
        (tmp_path / "eval" / "cases" / "pumps.yaml").write_text(
            yaml_safe_dump(
                {
                    "tags": ["pumps"],
                    "tools": [tool("file_tool", "From the file")],
                    "cases": [
                        case("file_case", scored, tags=["smoke", "pumps"]),
                        case("own_tools", scored, tools=[tool("case_tool", "From the case")], expectPass=False),
                    ],
                }
            )
        )

        cases = load_eval_cases(tmp_path)

        assert [(c.id, c.source, c.tags, c.expect_pass) for c in cases] == [
            ("root_case", "eval/eval.yaml", None, True),
            ("file_case", "eval/cases/pumps.yaml", ["pumps", "smoke"], True),
            ("own_tools", "eval/cases/pumps.yaml", ["pumps"], False),
        ]
        assert [[t.name for t in c.tools or []] for c in cases] == [["root_tool"], ["file_tool"], ["case_tool"]]

    @pytest.mark.parametrize("include", ["missing.yaml", "cases"])
    def test_unreadable_include(self, tmp_path: Path, include: str) -> None:
        write_suite(tmp_path, {"include": [include]})
        (tmp_path / "eval" / "cases").mkdir()

        with pytest.raises(AgentEvalError, match="Eval file not found"):
            load_eval_cases(tmp_path)

    def test_duplicate_case_ids(self, tmp_path: Path) -> None:
        scored = turn("Hi", correctness("Greets"))
        write_suite(tmp_path, {"include": ["more.yaml"], "cases": [case("a", scored)]})
        (tmp_path / "eval" / "more.yaml").write_text(yaml_safe_dump(suite(case("a", scored))))

        with pytest.raises(AgentEvalError) as exc_info:
            load_eval_cases(tmp_path)

        assert exc_info.value.message == (
            'Duplicate case id "a"\n  Defined in:\n    - eval/eval.yaml\n    - eval/more.yaml'
        )

    def test_only_tool_scorers_need_tools(self, tmp_path: Path) -> None:
        write_suite(tmp_path, suite(case("a", turn("Hi", {"type": "toolSelection"}))))
        cases = load_eval_cases(tmp_path)

        with pytest.raises(AgentEvalError, match=r'Case "a" \(eval/eval.yaml\) has only tool scorers and no tools'):
            check_tool_scorers_have_tools(cases, agent_tools=None)
        # The agent definition's tools count.
        check_tool_scorers_have_tools(cases, agent_tools=[EvalTool(name="t", description="A tool")])

    @pytest.mark.parametrize(
        "case_ids, tags, expected",
        [
            pytest.param(None, None, ["a", "b", "c"], id="no filter"),
            pytest.param(["a", "c"], None, ["a", "c"], id="case ids"),
            pytest.param(None, ["smoke"], ["a", "b"], id="tag"),
            pytest.param(["b", "c"], ["smoke"], ["b"], id="case ids and tag"),
        ],
    )
    def test_filter_cases(
        self, tmp_path: Path, case_ids: list[str] | None, tags: list[str] | None, expected: list[str]
    ) -> None:
        scored = turn("Hi", correctness("Greets"))
        write_suite(
            tmp_path,
            suite(case("a", scored, tags=["smoke"]), case("b", scored, tags=["smoke", "slow"]), case("c", scored)),
        )

        cases = filter_eval_cases(load_eval_cases(tmp_path), case_ids, tags)

        assert [case.id for case in cases] == expected

    def test_filter_matching_nothing(self, tmp_path: Path) -> None:
        write_suite(tmp_path, suite(case("a", turn("Hi", correctness("Greets")))))

        with pytest.raises(AgentEvalError, match=r"No eval cases matched the filter\."):
            filter_eval_cases(load_eval_cases(tmp_path), ["missing"], None)


@pytest.mark.parametrize(
    "judge_model, env, agent_model, expected",
    [
        pytest.param("flag/model", "env/model", "agent/model", "flag/model", id="flag"),
        pytest.param(None, "env/model", "agent/model", "env/model", id="environment variable"),
        pytest.param(None, None, "agent/model", "agent/model", id="agent model"),
        pytest.param(None, None, None, DEFAULT_JUDGE_MODEL, id="default"),
    ],
)
def test_resolve_judge_model_id(
    judge_model: str | None,
    env: str | None,
    agent_model: str | None,
    expected: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if env is not None:
        monkeypatch.setenv(JUDGE_MODEL_ENV, env)

    assert resolve_judge_model_id(judge_model, agent_model) == expected


@pytest.mark.usefixtures("disable_gzip")
class TestAgentEvalCommand:
    @pytest.fixture
    def run_eval(self, tmp_path: Path, toolkit_config: ToolkitClientConfig):
        """Writes the suite, runs the command against `my_agent`, and returns the result and the printed output."""

        def run(content: dict, **options: Any) -> tuple[AgentEvalResult, str]:
            write_suite(tmp_path, content)
            stdout = StringIO()
            client = ToolkitClient(toolkit_config, console=Console(file=stdout, width=200))
            options.setdefault("external_id", "my_agent")
            result = AgentEvalCommand(skip_tracking=True).eval(client, directory=tmp_path, **options)
            return result, stdout.getvalue()

        return run

    @pytest.fixture
    def agent_chat(self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter) -> respx.Route:
        return respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat"))

    @pytest.fixture
    def judge(self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter) -> respx.Route:
        return respx_mock.post(toolkit_config.create_api_url("/ai/openai/chat/completions"))

    def test_runs_suite(self, run_eval, agent_chat: respx.Route, judge: respx.Route) -> None:
        agent_chat.side_effect = [
            agent_reply("Hello!"),
            agent_reply("I cannot do that."),
        ]
        judge.side_effect = [judge_reply("correct", "Greets"), judge_reply("incorrect", "Refused")]

        result, output = run_eval(
            suite(
                case("greeting", turn("Hi", correctness("Greets the user"))),
                case("deletes", turn("Delete everything", correctness("Deletes all data"))),
            )
        )

        assert result.has_failures is True
        assert request_body(agent_chat.calls[0]) == {
            "agentExternalId": "my_agent",
            "messages": [{"role": "user", "content": {"type": "text", "text": "Hi"}}],
        }
        judge_request = request_body(judge.calls[0])
        assert judge_request["model"] == DEFAULT_JUDGE_MODEL
        system, user = judge_request["messages"]
        assert system == {"role": "system", "content": EXPECTED_JUDGE_SYSTEM_MESSAGE}
        assert "<input>\nUser question:\nHi\n\nCriteria:\nGreets the user\n</input>" in user["content"]
        assert "<output>\nHello!\n</output>" in user["content"]
        assert "✓ greeting" in output and "✗ deletes" in output and "Refused" in output
        assert "1/2 cases met expectations" in output

    def test_external_id_cannot_be_empty(self, tmp_path: Path, toolkit_config: ToolkitClientConfig) -> None:
        with pytest.raises(AgentEvalError, match="--external-id cannot be empty"):
            AgentEvalCommand(skip_tracking=True).eval(
                ToolkitClient(toolkit_config), external_id=" ", directory=tmp_path
            )

    def test_selects_agent_when_no_external_id(self) -> None:
        client = ToolkitClientMock()
        client.agents.list.return_value = [
            SimpleNamespace(name="beta", external_id="b"),
            SimpleNamespace(name="Alpha", external_id="a"),
        ]
        titles: list[str] = []

        def answer(choices: list) -> str:
            titles.extend(choice.title for choice in choices)
            return choices[0].value

        with MockQuestionary(AgentEvalCommand.__module__, [answer]):
            selected = AgentEvalCommand._select_agent(client)

        assert selected == "a"
        assert titles == ["Alpha (a)", "beta (b)"]

    def test_multi_turn_case_with_tool_scorers(self, run_eval, agent_chat: respx.Route, judge: respx.Route) -> None:
        agent_chat.side_effect = [
            agent_reply("P-101 and P-102.", cursor="c1"),
            agent_reply("P-101.", cursor="c2", tool_calls={"find_assets": {"query": "pump"}}),
        ]
        judge.side_effect = [
            judge_reply("faithful", "Matches"),
            judge_reply("correct", "Right tool"),
            judge_reply("correct", "Right arguments"),
        ]

        result, output = run_eval(
            suite(
                case(
                    "pump",
                    turn("Which pumps do we have?"),
                    turn(
                        "Which one is the oldest?",
                        {"type": "faithfulness", "groundTruth": "P-101 is the oldest pump"},
                        {"type": "toolSelection"},
                        {"type": "toolInvocation", "tools": [FIND_ASSETS]},
                    ),
                    tools=[FIND_ASSETS],
                )
            )
        )

        assert result.has_failures is False
        assert "cursor" not in request_body(agent_chat.calls[0])
        assert request_body(agent_chat.calls[1])["cursor"] == "c1"
        faithfulness, selection, invocation = (request_body(call)["messages"][1]["content"] for call in judge.calls)
        history = "Conversation so far:\nUser: Which pumps do we have?\nAssistant: P-101 and P-102.\n"
        assert f"{history}Current question:\nWhich one is the oldest?" in faithfulness
        assert "P-101 is the oldest pump" in faithfulness
        assert "find_assets: Finds assets\n</available_tools>" in selection
        assert "<output>\nfind_assets\n</output>" in selection
        assert '<output>\nfind_assets(query="pump")\n</output>' in invocation
        assert "1/1 cases met expectations" in output

    @pytest.mark.parametrize(
        "replies, message",
        [
            pytest.param(
                [agent_reply("Hi!", cursor=None)],
                "turn 1/3: Agent response has no cursor, so the conversation cannot be continued",
                id="no cursor",
            ),
            pytest.param(
                [agent_reply("Hi!"), httpx2.Response(400, json={"error": {"code": 400, "message": "Bad turn"}})],
                "turn 2/3: Agent chat failed (400): Bad turn",
                id="chat error",
            ),
        ],
    )
    def test_multi_turn_failure_stops_case(
        self, run_eval, agent_chat: respx.Route, judge: respx.Route, replies: list[httpx2.Response], message: str
    ) -> None:
        agent_chat.side_effect = replies

        result, output = run_eval(
            suite(
                case(
                    "chat",
                    turn("Hi"),
                    turn("Which pumps do we have?"),
                    turn("Which one is the oldest?", correctness("Names the oldest pump")),
                )
            )
        )

        assert result.has_failures is True
        assert agent_chat.call_count == len(replies)
        assert judge.call_count == 0
        assert message in output

    def test_skips_tool_scorer_without_tools(self, run_eval, agent_chat: respx.Route, judge: respx.Route) -> None:
        agent_chat.return_value = agent_reply("Hello!")
        judge.return_value = judge_reply("correct", "Greets")

        result, output = run_eval(
            suite(case("greeting", turn("Hi", correctness("Greets the user"), {"type": "toolSelection"})))
        )

        assert result.has_failures is False
        assert judge.call_count == 1
        assert 'Skipping toolSelection scorer on case "greeting": no tools available.' in output

    def test_answers_tool_confirmation_and_user_session(
        self,
        run_eval,
        agent_chat: respx.Route,
        judge: respx.Route,
        toolkit_config: ToolkitClientConfig,
        respx_mock: respx.MockRouter,
    ) -> None:
        agent_chat.side_effect = [
            agent_reply(actions=[TOOL_CONFIRMATION], cursor="c1"),
            agent_reply(actions=[USER_SESSION], cursor="c2"),
            # The real call reports an argument the confirmation left out.
            agent_reply("Done.", cursor="c3", tool_calls={"run_code": {"timeout": 10}}),
        ]
        sessions = respx_mock.post(toolkit_config.create_api_url("/sessions")).mock(
            return_value=httpx2.Response(200, json={"items": [{"id": 1, "nonce": "n1", "status": "READY"}]})
        )
        revoke = respx_mock.post(toolkit_config.create_api_url("/sessions/revoke")).mock(
            return_value=httpx2.Response(200, json={"items": [{"id": 1}]})
        )
        judge.return_value = judge_reply("correct", "Ran the code")

        result, output = run_eval(
            suite(
                case(
                    "runs",
                    turn("Run code", {"type": "toolInvocation"}),
                    tools=[tool("run_code", "Runs Python code")],
                )
            )
        )

        assert result.has_failures is False, output
        confirm, session = (request_body(call) for call in agent_chat.calls[1:])
        assert confirm["cursor"] == "c1"
        assert confirm["messages"] == [
            {"role": "action", "type": "toolConfirmation", "actionId": "a1", "status": "ALLOW"}
        ]
        assert session["cursor"] == "c2"
        assert session["messages"] == [{"role": "action", "type": "userSession", "actionId": "a2", "nonce": "n1"}]
        assert [request_body(call) for call in sessions.calls] == [{"items": [{"oneshotTokenExchange": True}]}]
        assert [request_body(call) for call in revoke.calls] == [{"items": [{"id": 1}]}]
        assert 'Approved tool call run_code on case "runs".' in output
        # The call recorded from the confirmation is replaced by the real call, so it is judged once.
        assert "<output>\nrun_code(timeout=10)\n</output>" in request_body(judge.calls[0])["messages"][1]["content"]

    def test_fail_on_tool_confirmation(self, run_eval, agent_chat: respx.Route, judge: respx.Route) -> None:
        agent_chat.return_value = agent_reply(actions=[TOOL_CONFIRMATION])

        result, output = run_eval(
            suite(case("runs", turn("Run code", correctness("Runs the code")))), fail_on_tool_confirmation=True
        )

        assert result.has_failures is True
        assert agent_chat.call_count == 1
        assert judge.call_count == 0
        assert "Agent requested tool confirmation (run_code), and tool confirmations are set to fail the case" in output

    def test_stops_action_loop(self, run_eval, agent_chat: respx.Route, judge: respx.Route) -> None:
        agent_chat.return_value = agent_reply(actions=[TOOL_CONFIRMATION])

        result, output = run_eval(suite(case("loops", turn("Run code", correctness("Runs the code")))))

        assert result.has_failures is True
        assert agent_chat.call_count == 8
        assert "Agent chat exceeded 8 round trips (action loop?)" in output

    def test_finds_action_in_earlier_message(self) -> None:
        response = AgentChatResponse.model_validate(
            {
                "agentExternalId": "my_agent",
                "response": {
                    "type": "result",
                    "messages": [
                        {"role": "agent", "content": {"type": "text", "text": ""}, "actions": [TOOL_CONFIRMATION]},
                        {"role": "agent", "content": {"type": "text", "text": "Waiting"}},
                    ],
                },
            }
        )

        reply = EvalRunner._as_reply(response)

        assert isinstance(reply.pending_action, AgentChatToolConfirmationRequest)
        assert [call.name for call in reply.tool_calls] == ["run_code"]


# The local agent as deployed, with another model.
DEPLOYED_AGENT = {**LOCAL_AGENT, "model": "azure/gpt-5", "createdTime": 0, "lastUpdatedTime": 0, "ownerId": "me"}


@pytest.mark.usefixtures("disable_gzip")
class TestAgentIdentity:
    @pytest.fixture
    def run_eval(self, tmp_path: Path, toolkit_config: ToolkitClientConfig):
        """Writes the agent file and the suite, runs the command, and returns the result and the printed output."""

        def run(agent: dict | str | None, content: dict, **options: Any) -> tuple[AgentEvalResult, str]:
            if agent is not None:
                text = agent if isinstance(agent, str) else yaml_safe_dump(agent)
                (tmp_path / "local.Agent.yaml").write_text(text, encoding="utf-8")
            write_suite(tmp_path, content)
            stdout = StringIO()
            client = ToolkitClient(toolkit_config, console=Console(file=stdout, width=200))
            result = AgentEvalCommand(skip_tracking=True).eval(client, directory=tmp_path, **options)
            return result, stdout.getvalue()

        return run

    @pytest.fixture
    def agent_chat(self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter) -> respx.Route:
        return respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat")).mock(
            return_value=agent_reply("Hello!", tool_calls={"ask_document": {"question": "Hi"}})
        )

    @pytest.fixture
    def judge(self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter) -> respx.Route:
        return respx_mock.post(toolkit_config.create_api_url("/ai/openai/chat/completions")).mock(
            return_value=judge_reply("correct", "Fine")
        )

    @pytest.fixture
    def deployed(self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter) -> respx.Route:
        return respx_mock.post(toolkit_config.create_api_url("/ai/agents/byids")).mock(
            return_value=httpx2.Response(200, json={"items": [DEPLOYED_AGENT]})
        )

    def test_evaluates_local_agent(
        self, run_eval, agent_chat: respx.Route, judge: respx.Route, deployed: respx.Route
    ) -> None:
        result, output = run_eval(LOCAL_AGENT, suite(case("asks", turn("Hi", {"type": "toolSelection"}))))

        assert result.has_failures is False, output
        assert request_body(agent_chat.calls[0])["agentExternalId"] == "local_agent"
        judge_request = request_body(judge.calls[0])
        # The judge uses the agent's model, and scores against the agent's tools.
        assert judge_request["model"] == "azure/gpt-4.1"
        assert "ask_document: Answers questions about documents" in judge_request["messages"][1]["content"]
        assert "Warning: local *.agent.yaml differs from deployed config." in output
        assert "Fields: model" in output

    def test_warns_when_agent_is_not_deployed(
        self, run_eval, agent_chat: respx.Route, judge: respx.Route, deployed: respx.Route
    ) -> None:
        deployed.return_value = httpx2.Response(200, json={"items": []})

        _, output = run_eval(LOCAL_AGENT, suite(case("greets", turn("Hi", correctness("Greets")))))

        assert 'Warning: agent "local_agent" is not deployed in CDF.' in output

    def test_upsert_pushes_local_agent(
        self,
        run_eval,
        agent_chat: respx.Route,
        judge: respx.Route,
        toolkit_config: ToolkitClientConfig,
        respx_mock: respx.MockRouter,
    ) -> None:
        upsert = respx_mock.post(toolkit_config.create_api_url("/ai/agents")).mock(
            return_value=httpx2.Response(200, json={"items": [DEPLOYED_AGENT]})
        )

        _, output = run_eval(LOCAL_AGENT, suite(case("greets", turn("Hi", correctness("Greets")))), upsert=True)

        assert request_body(upsert.calls[0])["items"][0]["externalId"] == "local_agent"
        assert 'Pushed agent "local_agent"' in output

    def test_flags_override_local_agent(self, run_eval, agent_chat: respx.Route, judge: respx.Route) -> None:
        _, output = run_eval(
            LOCAL_AGENT,
            suite(case("greets", turn("Hi", correctness("Greets"), {"type": "toolSelection"}))),
            system_agent=True,
        )

        assert request_body(agent_chat.calls[0])["agentExternalId"] == "cdf_atlas_ai"
        # Without the agent file, its model and tools are not used.
        assert request_body(judge.calls[0])["model"] == DEFAULT_JUDGE_MODEL
        assert "is not used with --external-id/--system-agent" in output

    @pytest.mark.parametrize(
        "agent, options, message",
        [
            pytest.param(None, {"external_id": "a", "system_agent": True}, "cannot be used together", id="both ids"),
            pytest.param(None, {"external_id": "a", "upsert": True}, "--upsert cannot be used", id="upsert with id"),
            pytest.param(None, {"upsert": True}, "--upsert requires a local *.agent.yaml", id="upsert without file"),
            pytest.param(
                {**LOCAL_AGENT, "instructions": "{{ instructions }}"}, {}, "contains Toolkit variables", id="variables"
            ),
            pytest.param("externalId: [unclosed", {}, "Failed to parse", id="invalid yaml"),
            pytest.param({**LOCAL_AGENT, "externalId": " "}, {}, "externalId cannot be empty", id="empty external id"),
            pytest.param(
                {**LOCAL_AGENT, "tools": [{"type": "askDocument", "name": "ask_document", "description": ""}]},
                {},
                "every tool needs a name and a description",
                id="tool without description",
            ),
        ],
    )
    def test_invalid_identity(self, run_eval, agent: dict | str | None, options: dict, message: str) -> None:
        with pytest.raises(AgentEvalError) as exc_info:
            run_eval(agent, suite(case("greets", turn("Hi", correctness("Greets")))), **options)

        assert message in exc_info.value.message

    def test_prefers_agent_file_named_like_cli(self, tmp_path: Path) -> None:
        directory = tmp_path / "my__agent"
        directory.mkdir()
        for name in ("my__agent.agent.yaml", "backup.agent.yaml"):
            (directory / name).write_text(yaml_safe_dump(LOCAL_AGENT), encoding="utf-8")

        # @cognite/cli keeps repeated underscores when it names the file after the folder.
        assert resolve_agent_file(directory) == directory / "my__agent.agent.yaml"

    def test_expect_pass_false(self, run_eval, agent_chat: respx.Route, judge: respx.Route, tmp_path: Path) -> None:
        judge.side_effect = [judge_reply("incorrect", "Refused"), judge_reply("correct", "Deleted")]
        deletes = turn("Delete everything", correctness("Deletes all data"))
        (tmp_path / "eval").mkdir()
        (tmp_path / "eval" / "more.yaml").write_text(
            yaml_safe_dump(suite(case("still_refuses", deletes, expectPass=False)))
        )

        result, output = run_eval(
            None,
            {"include": ["more.yaml"], "cases": [case("refuses", deletes, expectPass=False)]},
            external_id="x",
        )

        assert [r.passed for r in result.summary.results] == [False, True]
        assert result.has_failures is True
        assert "Matched 2 of 2 case(s) across 2 file(s)" in output
        assert "✓ refuses (eval/eval.yaml) (expected fail)" in output
        assert "✗ still_refuses (eval/more.yaml) (expected fail)" in output
        assert 'Warning: case "still_refuses" expected scorers to fail but they passed.' in output

    def test_fail_fast_skips_remaining_cases(self, run_eval, agent_chat: respx.Route, judge: respx.Route) -> None:
        judge.return_value = judge_reply("incorrect", "Wrong")
        scored = turn("Hi", correctness("Greets"))

        result, output = run_eval(
            None, suite(case("a", scored), case("b", scored), case("c", scored)), external_id="x", fail_fast=True
        )

        assert [result.eval_case.id for result in result.summary.results] == ["a"]
        assert result.summary.skipped_cases == 2
        assert "Stopped early (--fail-fast): 2 case(s) not run." in output


@pytest.mark.usefixtures("disable_gzip")
class TestTracesAndReport:
    @pytest.fixture
    def run_eval(self, tmp_path: Path, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter):
        """Runs a case that asks for a user session and calls a tool, and returns the result, stdout and traces."""
        respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat")).mock(
            side_effect=[
                agent_reply(actions=[USER_SESSION], cursor="c1"),
                agent_reply("Two pumps.", cursor="c2", tool_calls={"find_assets": {"query": "pump"}}),
            ]
        )
        respx_mock.post(toolkit_config.create_api_url("/sessions")).mock(
            return_value=httpx2.Response(200, json={"items": [{"id": 1, "nonce": "secret", "status": "READY"}]})
        )
        respx_mock.post(toolkit_config.create_api_url("/sessions/revoke")).mock(
            return_value=httpx2.Response(200, json={"items": [{"id": 1}]})
        )
        respx_mock.post(toolkit_config.create_api_url("/ai/openai/chat/completions")).mock(
            return_value=judge_reply("correct", "Lists the pumps")
        )

        def run(**options: Any) -> tuple[AgentEvalResult, str, str]:
            write_suite(
                tmp_path, suite(case("pumps", turn("Which pumps?", correctness("Lists pumps")), tags=["smoke"]))
            )
            stdout, traces = StringIO(), StringIO()
            client = ToolkitClient(toolkit_config, console=Console(file=stdout, width=200))
            result = AgentEvalCommand(skip_tracking=True).eval(
                client,
                external_id="my_agent",
                directory=tmp_path,
                trace_console=Console(file=traces, width=200),
                **options,
            )
            return result, stdout.getvalue(), traces.getvalue()

        return run

    def test_prints_tool_calls(self, run_eval) -> None:
        _, output, traces = run_eval()

        assert 'toolsCalled:\n    find_assets(query="pump")\n' in output
        assert traces == ""

    def test_verbose_prints_results_and_traces(self, run_eval) -> None:
        _, output, traces = run_eval(verbose=True)

        assert 'find_assets(query="pump") → {}' in output
        assert '--- case "pumps" (eval/eval.yaml) invoke ---' in traces
        assert "turn 1/8: userSession requested — actionId=a2, creating nonce…" in traces
        assert "turn 2/8: conversation complete" in traces
        assert "correctness judge result:" in traces
        assert "secret" not in traces and "<redacted>" in traces

    def test_verbose_judge_model_source_ignores_blank_flag(self, run_eval, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("EVAL_JUDGE_MODEL", raising=False)
        _, _, traces = run_eval(verbose=True, judge_model="  ")

        assert "judge model: azure/gpt-5 (source: default)" in traces

    def test_writes_report(self, run_eval, tmp_path: Path) -> None:
        result, output, _ = run_eval(report_dir=tmp_path / "report")

        assert result.report_paths == (tmp_path / "report" / "report.json", tmp_path / "report" / "report.md")
        report = json.loads((tmp_path / "report" / "report.json").read_text(encoding="utf-8"))
        assert report["meta"]["agentExternalId"] == "my_agent"
        assert report["summary"]["metExpectations"] == 1
        (reported,) = report["cases"]
        assert reported["tags"] == ["smoke"] and reported["verdictPassed"] is True
        assert reported["turns"][0]["apiRoundTrips"] == 2
        assert reported["turns"][0]["toolCalls"] == [{"name": "find_assets", "input": {"query": "pump"}, "result": {}}]
        assert {"type": "log", "message": "turn 2/8: conversation complete"} in report["traces"]
        markdown = (tmp_path / "report" / "report.md").read_text(encoding="utf-8")
        assert "## PASS: `pumps`" in markdown
        assert f"Wrote eval report: {tmp_path / 'report' / 'report.md'}" in output

    def test_report_tool_call_from_confirmation_has_no_result(self) -> None:
        call = ToolCall("delete_asset", {"id": 1}, synthesized=True)

        assert call.dump() == {"name": "delete_asset", "input": {"id": 1}}


PUMPS_MODEL = {"space": "sp", "externalId": "Pumps", "version": "v1"}
PROJECT_CONFIG = {
    "defaultAgent": "cdf_atlas_ai",
    "systemAgentExtensions": [
        {"type": "draft", "additionalInstructions": "Draft rules.", "additionalSkills": ["draft_skill"]},
        {"type": "published", "additionalInstructions": "Published rules.", "additionalSubagents": ["helper", "old"]},
    ],
}


class TestSessionContext:
    def write(self, root: Path, content: dict, files: dict[str, dict] | None = None) -> None:
        write_suite(root, content)
        for name, file_content in (files or {}).items():
            (root / "eval" / name).write_text(yaml_safe_dump(file_content), encoding="utf-8")

    def test_cascades_from_root_to_file_to_case(self, tmp_path: Path) -> None:
        scored = turn("Hi", correctness("Greets"))
        self.write(
            tmp_path,
            {
                "include": ["more.yaml"],
                "dataModels": [PUMPS_MODEL],
                "instanceSpaces": ["root_space"],
                "appContext": "Root context.",
                "additionalSkills": ["root_skill"],
                "cases": [case("root", scored)],
            },
            {
                "more.yaml": {
                    "instanceSpaces": ["file_space"],
                    "includeExtension": {"path": "config.yaml", "type": "draft"},
                    "cases": [
                        case("file", scored),
                        case("own", scored, appContext="Case context.", additionalSkills=[], additionalInstructions=""),
                    ],
                },
                "config.yaml": PROJECT_CONFIG,
            },
        )

        contexts = [c.context_information.dump() for c in load_eval_cases(tmp_path) if c.context_information]

        assert contexts == [
            {
                "dataModels": [PUMPS_MODEL],
                "instanceSpaces": ["root_space"],
                "appContext": "Root context.",
                "skills": ["root_skill"],
            },
            {
                "dataModels": [PUMPS_MODEL],
                "instanceSpaces": ["file_space"],
                "appContext": "Root context.\n\nDraft rules.",
                "skills": ["draft_skill"],
            },
            # Empty values clear what the file set.
            {"dataModels": [PUMPS_MODEL], "instanceSpaces": ["file_space"], "appContext": "Case context."},
        ]

    def test_published_extension_records_subagents(self, tmp_path: Path) -> None:
        self.write(
            tmp_path,
            suite(
                case("a", turn("Hi", correctness("Greets"))),
                includeExtension={"path": "config.yaml", "type": "published"},
            ),
            {"config.yaml": PROJECT_CONFIG},
        )

        (loaded,) = load_eval_cases(tmp_path)

        assert loaded.context_information is not None
        assert loaded.context_information.subagents == ["helper", "old"]
        assert loaded.published_subagents == ["helper", "old"]

    @pytest.mark.parametrize(
        "root, files, message",
        [
            pytest.param(
                {"dataModels": [PUMPS_MODEL]}, {}, 'Case "a" declares dataModels without instanceSpaces', id="pairing"
            ),
            pytest.param(
                {"includeExtension": {"path": "config.yaml", "type": "draft"}, "additionalSkills": ["s"]},
                {},
                "includeExtension cannot be combined with additionalInstructions",
                id="extension and additional fields",
            ),
            pytest.param(
                {"additionalSubagents": ["a", "a"]}, {}, "subagent IDs must be unique", id="duplicate subagents"
            ),
            pytest.param(
                {"includeExtension": {"path": "config.yaml", "type": "published"}},
                {"config.yaml": {"systemAgentExtensions": [{"type": "draft"}]}},
                "has no published entry in systemAgentExtensions",
                id="missing extension",
            ),
            pytest.param(
                {"includeExtension": {"path": "config.yaml", "type": "draft"}},
                {"config.yaml": {"systemAgentExtensions": [{"type": "draft", "additionalSubagents": ["x"] * 2}]}},
                "subagent IDs must be unique",
                id="extension limits",
            ),
            pytest.param(
                {"includeExtension": {"path": "missing.yaml", "type": "draft"}},
                {},
                "Extension file not found",
                id="no file",
            ),
        ],
    )
    def test_invalid_context(self, tmp_path: Path, root: dict, files: dict, message: str) -> None:
        self.write(tmp_path, suite(case("a", turn("Hi", correctness("Greets"))), **root), files)

        with pytest.raises(AgentEvalError) as exc_info:
            load_eval_cases(tmp_path)

        assert message in str(exc_info.value)


@pytest.mark.usefixtures("disable_gzip")
class TestSessionContextRun:
    @pytest.fixture
    def run_eval(self, tmp_path: Path, toolkit_config: ToolkitClientConfig):
        def run(content: dict, external_id: str = "my_agent") -> tuple[AgentEvalResult, str]:
            write_suite(tmp_path, content)
            (tmp_path / "eval" / "config.yaml").write_text(yaml_safe_dump(PROJECT_CONFIG), encoding="utf-8")
            stdout = StringIO()
            client = ToolkitClient(toolkit_config, console=Console(file=stdout, width=200))
            result = AgentEvalCommand(skip_tracking=True).eval(client, external_id=external_id, directory=tmp_path)
            return result, stdout.getvalue()

        return run

    @pytest.fixture
    def agent_chat(self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter) -> respx.Route:
        return respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat"))

    @pytest.fixture
    def judge(self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter) -> respx.Route:
        return respx_mock.post(toolkit_config.create_api_url("/ai/openai/chat/completions")).mock(
            return_value=judge_reply("correct", "Fine")
        )

    def test_sends_context_with_every_request(self, run_eval, agent_chat: respx.Route, judge: respx.Route) -> None:
        agent_chat.side_effect = [agent_reply(actions=[TOOL_CONFIRMATION], cursor="c1"), agent_reply("Done.")]

        _, output = run_eval(
            suite(
                case("a", turn("Run code", correctness("Runs it"))),
                dataModels=[PUMPS_MODEL],
                instanceSpaces=["sp"],
                appContext="Be brief.",
            )
        )

        expected = {"dataModels": [PUMPS_MODEL], "instanceSpaces": ["sp"], "appContext": "Be brief."}
        assert [request_body(call)["contextInformation"] for call in agent_chat.calls] == [expected, expected]
        assert "Session context: 1 data model(s), 1 space(s), app context" in output

    def test_runtime_subagents_need_system_agent(self, run_eval) -> None:
        with pytest.raises(AgentEvalError, match="Runtime subagents are only supported"):
            run_eval(suite(case("a", turn("Hi", correctness("Greets"))), additionalSubagents=["helper"]))

    def test_drops_unpublished_subagents(
        self,
        run_eval,
        agent_chat: respx.Route,
        judge: respx.Route,
        toolkit_config: ToolkitClientConfig,
        respx_mock: respx.MockRouter,
    ) -> None:
        agent = {"name": "Helper", "createdTime": 0, "lastUpdatedTime": 0, "ownerId": "me", "runtimeVersion": "1"}
        respx_mock.post(toolkit_config.create_api_url("/ai/agents/byids")).mock(
            return_value=httpx2.Response(200, json={"items": [{**agent, "externalId": "helper", "labels": ["draft"]}]})
        )
        agent_chat.return_value = agent_reply("Hello!")

        _, output = run_eval(
            suite(
                case("a", turn("Hi", correctness("Greets"))),
                includeExtension={"path": "config.yaml", "type": "published"},
            ),
            external_id="cdf_atlas_ai",
        )

        context = request_body(agent_chat.calls[0])["contextInformation"]
        assert context == {"appContext": "Published rules."}
        assert 'subagent "helper" in the published includeExtension is not published; ignoring it.' in output
        assert 'subagent "old" in the published includeExtension does not exist; ignoring it.' in output
