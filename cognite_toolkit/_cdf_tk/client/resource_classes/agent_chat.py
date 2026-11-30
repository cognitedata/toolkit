"""Request and response classes for the Atlas AI agent chat and chat completions endpoints.

Based on the API specification at:
https://api-docs.cognite.com/20230101-alpha/tag/Agents

The request and response shapes mirror what `cognite agents eval` in @cognite/cli sends and reads.

Note: These are alpha APIs and may change in future releases. The response classes allow extra fields
so that new fields returned by the API are kept.
"""

from typing import Literal

from pydantic import Field

from cognite_toolkit._cdf_tk.client._resource_base import BaseModelObject


class ChatTextContent(BaseModelObject):
    type: Literal["text"] = "text"
    text: str


class UserChatMessage(BaseModelObject):
    role: Literal["user"] = "user"
    content: ChatTextContent


class AgentChatRequest(BaseModelObject):
    agent_external_id: str
    cursor: str | None = None
    messages: list[UserChatMessage]


class AgentReasoningContent(BaseModelObject):
    text: str | None = None


class AgentReasoning(BaseModelObject):
    content: list[AgentReasoningContent] | None = None


class AgentMessageContent(BaseModelObject):
    type: str | None = None
    text: str | None = None


class AgentAction(BaseModelObject):
    type: str | None = None


class AgentResponseMessage(BaseModelObject):
    role: str | None = None
    content: AgentMessageContent | None = None
    reasoning: list[AgentReasoning] | None = None
    actions: list[AgentAction] | None = None


class AgentChatResult(BaseModelObject):
    type: str | None = None
    cursor: str | None = None
    messages: list[AgentResponseMessage] | None = None


class AgentChatResponse(BaseModelObject):
    agent_external_id: str | None = None
    response: AgentChatResult | None = None


class ChatCompletionMessage(BaseModelObject):
    role: Literal["system", "user", "assistant"]
    content: str


class ChatCompletionRequest(BaseModelObject):
    model: str
    messages: list[ChatCompletionMessage]
    stream: bool = False
    temperature: float | None = None
    max_tokens: int | None = None


class ChatCompletionResponseMessage(BaseModelObject):
    role: str | None = None
    content: str | None = None


class ChatCompletionChoice(BaseModelObject):
    message: ChatCompletionResponseMessage | None = None
    finish_reason: str | None = None


class ChatCompletionResponse(BaseModelObject):
    model: str | None = None
    choices: list[ChatCompletionChoice] = Field(default_factory=list)

    def first_content(self) -> str:
        if not self.choices or self.choices[0].message is None:
            return ""
        return self.choices[0].message.content or ""
