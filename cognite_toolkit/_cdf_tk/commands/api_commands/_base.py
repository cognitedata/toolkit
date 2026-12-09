import json
from collections.abc import Callable
from typing import Any

from rich import print
from rich.json import JSON

from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand
from cognite_toolkit._cdf_tk.exceptions import ToolkitUserAPIError


class APICommand(ToolkitCommand):
    def run(self, execute: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        try:
            return super().run(execute, *args, **kwargs)
        except ToolkitAPIError as e:
            if e.response:
                response = e.response.model_dump(exclude_unset=True, by_alias=True)
                body: dict[str, Any] | None = None
                # The body is typically json, so we parse it for nicer user output.
                try:
                    body = json.loads(e.response.body)
                except ValueError:
                    ...
                if body:
                    response["body"] = body
                print(JSON.from_data(response))
            raise ToolkitUserAPIError(str(e)) from e
