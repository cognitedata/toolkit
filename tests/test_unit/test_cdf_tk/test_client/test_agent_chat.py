import json

import httpx2
import pytest
import respx

from cognite_toolkit._cdf_tk.client import ToolkitClient, ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import (
    AgentChatRequest,
    ChatTextContent,
    UserChatMessage,
)

CHAT_RESPONSE = {
    "agentExternalId": "my_agent",
    "response": {
        "type": "result",
        "cursor": "c1",
        "messages": [{"role": "agent", "content": {"type": "text", "text": "Hello"}, "futureField": 1}],
    },
}


@pytest.mark.usefixtures("disable_gzip")
class TestAgentChat:
    def test_chat_posts_camel_case_body(
        self, toolkit_config: ToolkitClientConfig, respx_mock: respx.MockRouter
    ) -> None:
        route = respx_mock.post(toolkit_config.create_api_url("/ai/agents/chat")).mock(
            return_value=httpx2.Response(200, json=CHAT_RESPONSE)
        )
        request = AgentChatRequest(
            agent_external_id="my_agent", cursor="c0", messages=[UserChatMessage(content=ChatTextContent(text="Hi"))]
        )

        response = ToolkitClient(toolkit_config).agents.chat(request)

        assert json.loads(route.calls[0].request.content) == {
            "agentExternalId": "my_agent",
            "cursor": "c0",
            "messages": [{"role": "user", "content": {"type": "text", "text": "Hi"}}],
        }
        assert route.calls[0].request.headers["cdf-version"] == "20230101-alpha"
        assert response.response is not None and response.response.cursor == "c1"
        assert response.dump() == CHAT_RESPONSE
