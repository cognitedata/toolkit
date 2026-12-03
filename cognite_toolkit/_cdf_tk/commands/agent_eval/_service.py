"""The CDF calls made during an eval: agent chat, chat completions and sessions, with API errors as
`AgentEvalError`."""

from collections.abc import Sequence

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import AgentChatMessage, AgentChatResponse
from cognite_toolkit._cdf_tk.client.resource_classes.openai import ChatCompletionRequest, ChatCompletionResponse
from cognite_toolkit._cdf_tk.client.resource_classes.session import (
    OneshotTokenExchangeSessionRequest,
    SessionCreateRequest,
    TokenExchangeSessionRequest,
)

from ._errors import AgentEvalError


class EvalService:
    """The CDF calls made during an eval: agent chat, chat completions (the judge), and sessions for the agent's
    `userSession` actions."""

    def __init__(self, client: ToolkitClient, agent_external_id: str) -> None:
        self.client = client
        self.agent_external_id = agent_external_id

    def post_agent_chat(self, messages: Sequence[AgentChatMessage], cursor: str | None = None) -> AgentChatResponse:
        try:
            return self.client.agents.chat(self.agent_external_id, messages, cursor=cursor)
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Agent chat") from error

    def post_chat_completions(self, request: ChatCompletionRequest) -> ChatCompletionResponse:
        try:
            return self.client.openai.chat_completions(request)
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Chat completions") from error

    def create_session_nonce(self) -> str:
        """Create a session for a `userSession` action and return its nonce.

        Tries a one-shot token exchange first and falls back to a token exchange session if the project's
        identity provider rejects it, as the CLI does.
        """
        try:
            return self._create_session_nonce(OneshotTokenExchangeSessionRequest())
        except ToolkitAPIError as error:
            if error.code not in (400, 401, 403):
                raise wrap_api_error(error, "Session creation") from error
        try:
            return self._create_session_nonce(TokenExchangeSessionRequest())
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Session creation") from error

    def _create_session_nonce(self, request: SessionCreateRequest) -> str:
        created = self.client.sessions.create([request])
        if not created:
            raise AgentEvalError(
                "Session creation returned no nonce",
                hint="Retry, or check the identity provider configuration of the project.",
            )
        return created[0].nonce


def wrap_api_error(error: ToolkitAPIError, label: str) -> AgentEvalError:
    detail = error.response.error.message if error.response is not None else error.message
    suffix = f": {detail}" if detail else ""
    return AgentEvalError(f"{label} failed ({error.code}){suffix}")
