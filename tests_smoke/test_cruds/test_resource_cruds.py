import string
from typing import get_args

import pytest

from cognite_toolkit._cdf_tk.client import ToolkitClient, ToolkitClientConfig
from cognite_toolkit._cdf_tk.client._resource_base import Identifier
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.resource_ios import RESOURCE_IO_LIST, ResourceIO
from tests.test_unit.utils import FakeCogniteResourceGenerator


def _rulesets_or_dataproducts_api_disabled(exc: ToolkitAPIError) -> bool:
    """CDF returns 403 when Rule Sets / Data products is not enabled on the project."""
    if exc.code != 403 and "403" not in str(exc):
        return False
    msg = str(exc)
    return "Rule Sets API is not enabled" in msg or "Data products service" in msg


def _simulator_on_orangefield(exc: ToolkitAPIError, config: ToolkitClientConfig) -> bool:
    if (
        exc.code == 404
        and exc.request
        and "simulator" in exc.request.endpoint_url
        and config.attempt_to_get_cdf_cluster() == "orangefield"
    ):
        return True
    return False


def _resource_io_generic_args(resource_io_cls: type[ResourceIO]) -> tuple[type, ...]:
    """Return ResourceIO type parameters, walking unparameterized subclasses."""
    for cls in resource_io_cls.__mro__:
        for base in getattr(cls, "__orig_bases__", ()):
            args = get_args(base)
            if args:
                return args
    return ()


class TestResourceCRUD:
    @pytest.mark.parametrize("resource_io_cls", RESOURCE_IO_LIST)
    def test_retrieve_non_existing_works(
        self, toolkit_client: ToolkitClient, resource_io_cls: type[ResourceIO]
    ) -> None:
        """Test that retrieving a non-existing resource does not raise an error."""
        # Get the identifier class from the generic parameters of the resource_io class
        classes = _resource_io_generic_args(resource_io_cls)
        assert classes, f"{resource_io_cls} does not have ResourceIO generic parameters"
        assert len(classes) == 4, f"{resource_io_cls} should have 4 generic parameters, but has {len(classes)}"
        identifier_cls = classes[0]
        if not (isinstance(identifier_cls, type) and issubclass(identifier_cls, Identifier)):
            raise AssertionError(f"{resource_io_cls} identifier parameter is not an Identifier")
        if not identifier_cls.model_fields:
            pytest.skip(f"{resource_io_cls.__name__} is a singleton resource, there is no non-existing identifier.")

        non_existing_id = FakeCogniteResourceGenerator(
            seed=37, sample_from_string=string.ascii_letters, min_string_length=3, max_string_length=20
        ).create_instance(identifier_cls)

        resource_io = resource_io_cls(toolkit_client)

        try:
            retrieved = resource_io.retrieve([non_existing_id])
        except ToolkitAPIError as e:
            if _rulesets_or_dataproducts_api_disabled(e) or _simulator_on_orangefield(e, toolkit_client.config):
                pytest.skip(str(e))
            raise AssertionError(
                f"Retrieving non-existing resource id in {resource_io.display_name} raised an error: {e}"
            ) from e
        except Exception as e:
            raise AssertionError(
                f"Retrieving non-existing resource id in {resource_io.display_name} raised an error: {e}"
            )
        if len(retrieved) != 0:
            raise AssertionError(
                f"Expected to retrieve 0 resources, but retrieved {len(retrieved)} in {resource_io.display_name}"
            )
