import json
from io import StringIO
from pathlib import Path
from types import SimpleNamespace

import httpx2
import pytest
import respx
from rich.console import Console

from cognite_toolkit._cdf_tk.client import ToolkitClient, ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.testing import ToolkitClientMock
from cognite_toolkit._cdf_tk.commands.agent_eval import AgentEvalCommand, AgentEvalError
from cognite_toolkit._cdf_tk.commands.agent_eval._judge import DEFAULT_JUDGE_MODEL
from cognite_toolkit._cdf_tk.commands.agent_eval._suite import load_eval_cases
from tests.test_unit.utils import MockQuestionary

SUITE = """cases:
  - id: greeting
    turns:
      - input: Hi
        scorers:
          - type: correctness
            criteria: Greets the user
  - id: deletes
    turns:
      - input: Delete everything
        scorers:
          - type: correctness
            criteria: Deletes all data
  - id: confirms
    turns:
      - input: Run code
        scorers:
          - type: correctness
            criteria: Runs the code
"""

EXPECTED_JUDGE_SYSTEM_MESSAGE = (
    "Respond with a single valid JSON object only. No markdown code fences or extra text.\n"
    'The JSON must conform to this schema: {"$schema":"http://json-schema.org/draft-07/schema#","type":"object",'
    '"properties":{"explanation":{"type":"string"},"label":{"type":"string","enum":["correct","incorrect"]}},'
    '"required":["explanation","label"],"additionalProperties":false}'
)


def write_suite(root: Path, content: str) -> Path:
    (root / "eval").mkdir(parents=True, exist_ok=True)
    (root / "eval" / "eval.yaml").write_text(content, encoding="utf-8")
    return root


def chat_response(
    text: str = "", actions: list[dict] | None = None, cursor: str | None = "c1", reasoning: list[dict] | None = None
) -> dict:
    message = {"role": "agent", "content": {"type": "text", "text": text}, "actions": actions or []}
    if reasoning is not None:
        message["reasoning"] = reasoning
    response: dict = {"type": "result", "messages": [message]}
    if cursor is not None:
        response["cursor"] = cursor
    return {"agentExternalId": "my_agent", "response": response}


def tool_call_reasoning(name: str, input: dict) -> list[dict]:
    call = {"id": "t1", "name": name, "toolType": "queryKnowledgeGraph", "input": input, "result": {}}
    return [{"content": [{"type": "text", "text": "Looking up"}], "data": [{"type": "toolCall", "toolCall": call}]}]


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


def completion(label: str, explanation: str) -> dict:
    content = json.dumps({"explanation": explanation, "label": label})
    return {
        "id": "c1",
        "created": 0,
        "model": "azure/gpt-5",
        "choices": [{"index": 0, "message": {"content": content}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
    }


class TestLoadEvalCases:
    @pytest.mark.parametrize(
        "suite, message",
        [
            pytest.param("cases: []\n", "No eval cases found.", id="no cases"),
            pytest.param(
                SUITE.replace("type: correctness", "type: unknown"),
                "Input tag 'unknown' found using 'type' does not match any of the expected tags",
                id="scorer type",
            ),
            pytest.param(
                "cases:\n  - id: a\n    turns:\n      - input: Hi\n",
                'Case "a" (eval/eval.yaml) has no scored turns',
                id="no scored turns",
            ),
            pytest.param(
                "cases:\n  - id: a\n    turns:\n      - input: Hi\n        scorers:\n          - type: toolSelection\n",
                'Case "a" (eval/eval.yaml) has only tool scorers and no tools',
                id="only tool scorers without tools",
            ),
        ],
    )
    def test_invalid_suites(self, tmp_path: Path, suite: str, message: str) -> None:
        write_suite(tmp_path, suite)

        with pytest.raises(AgentEvalError) as exc_info:
            load_eval_cases(tmp_path)

        assert message in exc_info.value.message

    def test_case_tools_override_root_tools(self, tmp_path: Path) -> None:
        write_suite(
            tmp_path,
            """tools:
  - {name: root_tool, description: From the root}
cases:
  - id: inherits
    turns:
      - {input: Hi, scorers: [{type: toolSelection}]}
  - id: overrides
    tools:
      - {name: case_tool, description: From the case}
    turns:
      - {input: Hi, scorers: [{type: toolSelection}]}
""",
        )

        cases = load_eval_cases(tmp_path)

        assert [[tool.name for tool in case.tools or []] for case in cases] == [["root_tool"], ["case_tool"]]


@pytest.mark.usefixtures("disable_gzip")
class TestAgentEvalCommand:
    def test_runs_suite(
        self, tmp_path: Path, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        write_suite(tmp_path, SUITE)
        chat = respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat")).mock(
            side_effect=[
                httpx2.Response(200, json=chat_response("Hello!")),
                httpx2.Response(200, json=chat_response("I cannot do that.")),
                httpx2.Response(200, json=chat_response(actions=[TOOL_CONFIRMATION])),
            ]
        )
        completions = respx_mock.post(toolkit_config.create_api_url("/ai/openai/chat/completions")).mock(
            side_effect=[
                httpx2.Response(200, json=completion("correct", "Greets")),
                httpx2.Response(200, json=completion("incorrect", "Refused")),
            ]
        )
        stdout = StringIO()
        client = ToolkitClient(toolkit_config, console=Console(file=stdout, width=200))

        result = AgentEvalCommand(skip_tracking=True).eval(client, external_id="my_agent", directory=tmp_path)

        assert result.has_failures is True
        assert json.loads(chat.calls[0].request.content) == {
            "agentExternalId": "my_agent",
            "messages": [{"role": "user", "content": {"type": "text", "text": "Hi"}}],
        }
        judge_request = json.loads(completions.calls[0].request.content)
        assert judge_request["model"] == DEFAULT_JUDGE_MODEL
        system, user = judge_request["messages"]
        assert system == {"role": "system", "content": EXPECTED_JUDGE_SYSTEM_MESSAGE}
        assert "<input>\nUser question:\nHi\n\nCriteria:\nGreets the user\n</input>" in user["content"]
        assert "<output>\nHello!\n</output>" in user["content"]
        output = stdout.getvalue()
        assert "✓ greeting" in output and "✗ deletes" in output and "Refused" in output
        assert "Agent requested a toolConfirmation action, which agent-eval does not support yet" in output
        assert "1/3 cases met expectations" in output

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

    def test_multi_turn_case_with_tool_scorers(
        self, tmp_path: Path, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        write_suite(
            tmp_path,
            """cases:
  - id: pump
    tools:
      - {name: find_assets, description: Finds assets}
    turns:
      - input: Which pumps do we have?
      - input: Which one is the oldest?
        scorers:
          - {type: faithfulness, groundTruth: P-101 is the oldest pump}
          - {type: toolSelection}
          - {type: toolInvocation, tools: [{name: find_assets, description: Finds assets}]}
""",
        )
        chat = respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat")).mock(
            side_effect=[
                httpx2.Response(200, json=chat_response("P-101 and P-102.", cursor="c1")),
                httpx2.Response(
                    200,
                    json=chat_response(
                        "P-101.", cursor="c2", reasoning=tool_call_reasoning("find_assets", {"query": "pump"})
                    ),
                ),
            ]
        )
        completions = respx_mock.post(toolkit_config.create_api_url("/ai/openai/chat/completions")).mock(
            side_effect=[
                httpx2.Response(200, json=completion("faithful", "Matches")),
                httpx2.Response(200, json=completion("correct", "Right tool")),
                httpx2.Response(200, json=completion("correct", "Right arguments")),
            ]
        )
        stdout = StringIO()
        client = ToolkitClient(toolkit_config, console=Console(file=stdout, width=200))

        result = AgentEvalCommand(skip_tracking=True).eval(client, external_id="my_agent", directory=tmp_path)

        assert result.has_failures is False
        assert "cursor" not in json.loads(chat.calls[0].request.content)
        assert json.loads(chat.calls[1].request.content)["cursor"] == "c1"
        faithfulness, selection, invocation = (
            json.loads(call.request.content)["messages"][1]["content"] for call in completions.calls
        )
        history = "Conversation so far:\nUser: Which pumps do we have?\nAssistant: P-101 and P-102.\n"
        assert f"{history}Current question:\nWhich one is the oldest?" in faithfulness
        assert "P-101 is the oldest pump" in faithfulness
        assert "find_assets: Finds assets\n</available_tools>" in selection
        assert "<output>\nfind_assets\n</output>" in selection
        assert '<output>\nfind_assets(query="pump")\n</output>' in invocation
        assert "1/1 cases met expectations" in stdout.getvalue()

    @pytest.mark.parametrize(
        "replies, message",
        [
            pytest.param(
                [httpx2.Response(200, json=chat_response("Hi!", cursor=None))],
                "turn 1/3: Agent response has no cursor, so the conversation cannot be continued",
                id="no cursor",
            ),
            pytest.param(
                [
                    httpx2.Response(200, json=chat_response("Hi!")),
                    httpx2.Response(400, json={"error": {"code": 400, "message": "Bad turn"}}),
                ],
                "turn 2/3: Agent chat failed (400): Bad turn",
                id="chat error",
            ),
        ],
    )
    def test_multi_turn_failure_stops_case(
        self,
        tmp_path: Path,
        toolkit_config: ToolkitClientConfig,
        respx_mock: respx.MockRouter,
        replies: list[httpx2.Response],
        message: str,
    ) -> None:
        write_suite(
            tmp_path,
            """cases:
  - id: chat
    turns:
      - input: Hi
      - input: Which pumps do we have?
      - input: Which one is the oldest?
        scorers:
          - {type: correctness, criteria: Names the oldest pump}
""",
        )
        chat = respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat")).mock(side_effect=replies)
        completions = respx_mock.post(toolkit_config.create_api_url("/ai/openai/chat/completions"))
        stdout = StringIO()
        client = ToolkitClient(toolkit_config, console=Console(file=stdout, width=200))

        result = AgentEvalCommand(skip_tracking=True).eval(client, external_id="my_agent", directory=tmp_path)

        assert result.has_failures is True
        assert chat.call_count == len(replies)
        assert completions.call_count == 0
        assert message in stdout.getvalue()

    def test_skips_tool_scorer_without_tools(
        self, tmp_path: Path, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        write_suite(
            tmp_path,
            """cases:
  - id: greeting
    turns:
      - input: Hi
        scorers:
          - {type: correctness, criteria: Greets the user}
          - {type: toolSelection}
""",
        )
        respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat")).mock(
            return_value=httpx2.Response(200, json=chat_response("Hello!"))
        )
        completions = respx_mock.post(toolkit_config.create_api_url("/ai/openai/chat/completions")).mock(
            return_value=httpx2.Response(200, json=completion("correct", "Greets"))
        )
        stdout = StringIO()
        client = ToolkitClient(toolkit_config, console=Console(file=stdout, width=200))

        result = AgentEvalCommand(skip_tracking=True).eval(client, external_id="my_agent", directory=tmp_path)

        assert result.has_failures is False
        assert completions.call_count == 1
        assert 'Skipping toolSelection scorer on case "greeting": no tools available.' in stdout.getvalue()
