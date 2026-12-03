"""The CDF calls made during an eval (agent chat, chat completions, sessions), with API errors as `AgentEvalError`."""

from collections.abc import Sequence

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import InternalId
from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import AgentChatMessage, AgentChatResponse
from cognite_toolkit._cdf_tk.client.resource_classes.openai import ChatCompletionRequest, ChatCompletionResponse
from cognite_toolkit._cdf_tk.client.resource_classes.session import SessionCreateResponse, TokenExchangeSessionRequest

from ._errors import AgentEvalError


class EvalService:
    """The CDF calls made during an eval: agent chat, chat completions (the judge) and `userSession` sessions."""

    def __init__(self, client: ToolkitClient, agent_external_id: str) -> None:
        self.client = client
        self.agent_external_id = agent_external_id
        # Sessions created for `userSession` actions, revoked when the case is done.
        self._session_ids: list[int] = []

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
            return self._track(self.client.sessions.create_one_shot_token_exchange_session())
        except ToolkitAPIError as error:
            if error.code not in (400, 401, 403):
                raise wrap_api_error(error, "Session creation") from error
        try:
            return self._track(self.client.sessions.create_single(TokenExchangeSessionRequest()))
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Session creation") from error

    def revoke_sessions(self) -> None:
        """Revoke the sessions created by `create_session_nonce` since the last call."""
        if not self._session_ids:
            return
        ids, self._session_ids = self._session_ids, []
        try:
            self.client.sessions.revoke([InternalId(id=id_) for id_ in ids])
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Session revocation") from error

    def _track(self, session: SessionCreateResponse) -> str:
        self._session_ids.append(session.id)
        return session.nonce


def wrap_api_error(error: ToolkitAPIError, label: str) -> AgentEvalError:
    detail = error.response.error.message if error.response is not None else error.message
    suffix = f": {detail}" if detail else ""
    return AgentEvalError(f"{label} failed ({error.code}){suffix}")
