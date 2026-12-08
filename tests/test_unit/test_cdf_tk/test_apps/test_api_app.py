import typer
from typer.testing import CliRunner

from cognite_toolkit._cdf_tk.apps._api_app import RawDatabaseApp


class TestRawDatabaseApp:
    def test_limit_before_subcommand_is_rejected(self) -> None:
        # standalone_mode=False surfaces the exception instead of Rich-rendered (wrapped, colored) output.
        result = CliRunner().invoke(RawDatabaseApp(), ["--limit", "1", "list"], standalone_mode=False)

        assert isinstance(result.exception, typer.BadParameter)
        assert "--limit must be given after the subcommand" in str(result.exception)
