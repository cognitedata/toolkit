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


def chat_response(text: str = "", actions: list[dict] | None = None) -> dict:
    message = {"role": "agent", "content": {"type": "text", "text": text}, "actions": actions or []}
    return {"agentExternalId": "my_agent", "response": {"type": "result", "cursor": "c1", "messages": [message]}}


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
                SUITE.replace("type: correctness", "type: faithfulness"),
                "cases[1].turns[1].scorers[1].type: Expected 'correctness'. Got 'faithfulness'.",
                id="scorer type",
            ),
        ],
    )
    def test_invalid_suites(self, tmp_path: Path, suite: str, message: str) -> None:
        write_suite(tmp_path, suite)

        with pytest.raises(AgentEvalError) as exc_info:
            load_eval_cases(tmp_path)

        assert message in exc_info.value.message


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
