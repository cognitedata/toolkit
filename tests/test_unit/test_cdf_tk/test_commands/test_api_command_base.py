import pytest

from cognite_toolkit._cdf_tk.client.http_client import ErrorDetails, FailedResponse, ToolkitAPIError
from cognite_toolkit._cdf_tk.commands.api_commands._base import APICommand
from cognite_toolkit._cdf_tk.exceptions import ToolkitError, ToolkitUserAPIError


class TestAPICommand:
    def test_run_returns_result(self) -> None:
        cmd = APICommand(skip_tracking=True, silent=True)

        assert cmd.run(lambda x: x + 1, 1) == 2

    def test_run_converts_api_error_and_prints_response(self, capsys: pytest.CaptureFixture[str]) -> None:
        response = FailedResponse(
            status_code=400,
            body='{"error": {"code": 400, "message": "Invalid view"}}',
            error=ErrorDetails(code=400, message="Invalid view"),
        )

        api_error = ToolkitAPIError("Invalid view", code=400, response=response)

        def execute() -> None:
            raise api_error

        cmd = APICommand(skip_tracking=True, silent=True)
        with pytest.raises(ToolkitUserAPIError, match="Invalid view") as exc_info:
            cmd.run(execute)

        assert isinstance(exc_info.value, ToolkitError)
        assert exc_info.value.__cause__ is api_error

        captured = capsys.readouterr()
        assert '"statusCode": 400' in captured.out
        assert '"message": "Invalid view"' in captured.out
        assert captured.err == ""

    def test_run_converts_api_error_without_response(self, capsys: pytest.CaptureFixture[str]) -> None:
        def execute() -> None:
            raise ToolkitAPIError("Connection failed")

        cmd = APICommand(skip_tracking=True, silent=True)
        with pytest.raises(ToolkitUserAPIError, match="Connection failed") as exc_info:
            cmd.run(execute)

        assert isinstance(exc_info.value.__cause__, ToolkitAPIError)

        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err == ""
