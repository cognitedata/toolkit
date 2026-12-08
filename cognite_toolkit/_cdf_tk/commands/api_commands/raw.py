from rich.json import JSON

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.identifiers import RawRowId
from cognite_toolkit._cdf_tk.client.resource_classes.raw import RAWDatabaseResponse, RAWRowResponse, RAWTableResponse
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand
from cognite_toolkit._cdf_tk.exceptions import ToolkitMissingResourceError


class RawCommand(ToolkitCommand):
    """Commands for working with the CDF RAW API directly."""

    def list_databases(self, client: ToolkitClient, limit: int = 25) -> list[RAWDatabaseResponse]:
        """List RAW databases.

        Makes a single call to the list databases endpoint.

        Args:
            client: Toolkit client used to call CDF.
            limit: Maximum number of databases to return.

        Returns:
            The databases as returned by CDF.
        """
        databases = client.raw.databases.paginate(limit=limit).items
        client.console.print(JSON.from_data([database.dump() for database in databases]))
        return databases

    def list_tables(self, client: ToolkitClient, db_name: str, limit: int = 25) -> list[RAWTableResponse]:
        """List the tables in a RAW database.

        Makes a single call to the list tables endpoint.

        Args:
            client: Toolkit client used to call CDF.
            db_name: Name of the database to list tables from.
            limit: Maximum number of tables to return.

        Returns:
            The tables as returned by CDF.
        """
        tables = client.raw.tables.paginate(db_name=db_name, limit=limit).items
        client.console.print(JSON.from_data([table.dump() for table in tables]))
        return tables

    def list_rows(
        self,
        client: ToolkitClient,
        db_name: str,
        table_name: str,
        limit: int = 25,
        columns: list[str] | None = None,
        min_last_updated_time: int | None = None,
        max_last_updated_time: int | None = None,
    ) -> list[RAWRowResponse]:
        """List the rows in a RAW table.

        Makes a single call to the list rows endpoint.

        Args:
            client: Toolkit client used to call CDF.
            db_name: Name of the database that contains the table.
            table_name: Name of the table to list rows from.
            limit: Maximum number of rows to return.
            columns: Columns to return. Omit to return every column.
            min_last_updated_time: Exclusive lower bound on lastUpdatedTime, in epoch milliseconds.
            max_last_updated_time: Inclusive upper bound on lastUpdatedTime, in epoch milliseconds.

        Returns:
            The rows as returned by CDF.
        """
        rows = client.raw.tables.rows.paginate(
            db_name=db_name,
            table_name=table_name,
            limit=limit,
            columns=columns or None,
            min_last_updated_time=min_last_updated_time,
            max_last_updated_time=max_last_updated_time,
        ).items
        client.console.print(JSON.from_data([row.dump() for row in rows]))
        return rows

    def retrieve_row(self, client: ToolkitClient, db_name: str, table_name: str, row_key: str) -> RAWRowResponse:
        """Retrieve a single row from a RAW table.

        Args:
            client: Toolkit client used to call CDF.
            db_name: Name of the database that contains the table.
            table_name: Name of the table that contains the row.
            row_key: Key of the row to retrieve.

        Returns:
            The row as returned by CDF.
        """
        rows = client.raw.tables.rows.retrieve(
            [RawRowId(db_name=db_name, table_name=table_name, key=row_key)], ignore_unknown_ids=True
        )
        if not rows:
            raise ToolkitMissingResourceError(
                f"Row with key {row_key!r} does not exist in table {table_name!r} in database {db_name!r}."
            )
        row = rows[0]
        client.console.print(JSON.from_data(row.dump()))
        return row
