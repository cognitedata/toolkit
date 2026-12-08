from unittest.mock import MagicMock

import pytest

from cognite_toolkit._cdf_tk.client.cdf_client import PagedResponse
from cognite_toolkit._cdf_tk.client.identifiers import RawRowId
from cognite_toolkit._cdf_tk.client.resource_classes.raw import RAWDatabaseResponse, RAWRowResponse, RAWTableResponse
from cognite_toolkit._cdf_tk.commands.api_commands.raw import RawCommand
from cognite_toolkit._cdf_tk.exceptions import ToolkitMissingResourceError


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

    def test_list_rows_makes_single_call(self) -> None:
        client = MagicMock()
        row = RAWRowResponse(db_name="db", table_name="tbl", key="a", columns={"x": 1}, last_updated_time=1)
        client.raw.tables.rows.paginate.return_value = PagedResponse[RAWRowResponse](items=[row])
        cmd = RawCommand(skip_tracking=True, silent=True)

        result = cmd.list_rows(
            client, "db", "tbl", limit=10, columns=["x"], min_last_updated_time=1, max_last_updated_time=2
        )

        assert result == [row]
        client.raw.tables.rows.paginate.assert_called_once_with(
            db_name="db",
            table_name="tbl",
            limit=10,
            columns=["x"],
            min_last_updated_time=1,
            max_last_updated_time=2,
        )

    def test_retrieve_row(self) -> None:
        client = MagicMock()
        row = RAWRowResponse(db_name="db", table_name="tbl", key="a", last_updated_time=1)
        client.raw.tables.rows.retrieve.return_value = [row]
        cmd = RawCommand(skip_tracking=True, silent=True)

        assert cmd.retrieve_row(client, "db", "tbl", "a") == row
        client.raw.tables.rows.retrieve.assert_called_once_with(
            [RawRowId(db_name="db", table_name="tbl", key="a")], ignore_unknown_ids=True
        )

    def test_retrieve_missing_row(self) -> None:
        client = MagicMock()
        client.raw.tables.rows.retrieve.return_value = []
        cmd = RawCommand(skip_tracking=True, silent=True)

        with pytest.raises(ToolkitMissingResourceError, match="does not exist"):
            cmd.retrieve_row(client, "db", "tbl", "missing")
