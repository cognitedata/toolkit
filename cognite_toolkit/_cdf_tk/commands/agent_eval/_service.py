"""Runs eval cases against an agent: chats with the agent turn by turn and scores the answers.

The chat loop, the parsing of agent responses and the pass/fail rules match `cognite agents eval`
in @cognite/cli.
"""

from typing import Protocol

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import (
    AgentChatResponse,
    AgentChatUserMessage,
)
from cognite_toolkit._cdf_tk.client.resource_classes.openai import ChatCompletionRequest, ChatCompletionResponse

from ._errors import AgentEvalError


class EvalChatService(Protocol):
    """The calls the runner and the judge make. `EvalService` implements them against CDF."""

    def post_agent_chat(self, messages: list[AgentChatUserMessage], cursor: str | None = None) -> AgentChatResponse: ...

    def post_chat_completions(self, request: ChatCompletionRequest) -> ChatCompletionResponse: ...


class EvalService:
    """The CDF calls made during an eval: agent chat and chat completions (the judge)."""

    def __init__(self, client: ToolkitClient, agent_external_id: str) -> None:
        self.client = client
        self.agent_external_id = agent_external_id

    def post_agent_chat(self, messages: list[AgentChatUserMessage], cursor: str | None = None) -> AgentChatResponse:
        try:
            return self.client.agents.chat(self.agent_external_id, messages, cursor=cursor)
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Agent chat") from error

    def post_chat_completions(self, request: ChatCompletionRequest) -> ChatCompletionResponse:
        try:
            return self.client.openai.chat_completions(request)
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Chat completions") from error


def wrap_api_error(error: ToolkitAPIError, label: str) -> AgentEvalError:
    detail = error.response.error.message if error.response is not None else error.message
    suffix = f": {detail}" if detail else ""
    return AgentEvalError(f"{label} failed ({error.code}){suffix}")
