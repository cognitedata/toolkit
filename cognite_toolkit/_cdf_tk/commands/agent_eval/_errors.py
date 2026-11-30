from cognite_toolkit._cdf_tk.exceptions import ToolkitError


class AgentEvalError(ToolkitError):
    """An error raised by `cdf dev run agent-eval`.

    The message and hint are kept apart so that they can be printed separately, the same way as
    `cognite agents eval` in @cognite/cli does.
    """

    def __init__(self, message: str, hint: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.hint = hint

    def __str__(self) -> str:
        if self.hint:
            return f"{self.message}\nHint: {self.hint}"
        return self.message
