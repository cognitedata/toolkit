from unittest.mock import MagicMock

from cognite_toolkit._cdf_tk.client.cdf_client import PagedResponse
from cognite_toolkit._cdf_tk.client.resource_classes.raw import RAWDatabaseResponse, RAWTableResponse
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

    def test_list_tables_makes_single_call(self) -> None:
        client = MagicMock()
        table = RAWTableResponse(db_name="my_db", name="my_table", created_time=1)
        client.raw.tables.paginate.return_value = PagedResponse[RAWTableResponse](items=[table])
        cmd = RawCommand(skip_tracking=True, silent=True)

        result = cmd.list_tables(client, db_name="my_db", limit=10)

        assert result == [table]
        client.raw.tables.paginate.assert_called_once_with(db_name="my_db", limit=10)
        client.raw.tables.list.assert_not_called()
