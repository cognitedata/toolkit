from unittest.mock import MagicMock

from cognite_toolkit._cdf_tk.client.cdf_client import PagedResponse
from cognite_toolkit._cdf_tk.client.resource_classes.raw import RAWDatabaseResponse
from cognite_toolkit._cdf_tk.commands.api_commands.raw import RawCommand


class TestRawCommand:
    def test_list_databases_makes_single_call(self) -> None:
        client = MagicMock()
        database = RAWDatabaseResponse(name="my_db", created_time=1)
        client.raw.databases.paginate.return_value = PagedResponse[RAWDatabaseResponse](items=[database])
        cmd = RawCommand(skip_tracking=True, silent=True)

        result = cmd.list_databases(client, limit=10)

        assert result == [database]
        client.raw.databases.paginate.assert_called_once_with(limit=10)
        client.raw.databases.list.assert_not_called()
