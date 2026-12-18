import logging
import random
import time
from collections import deque
from collections.abc import Generator, Iterable, MutableMapping, Sequence, Set
from typing import Literal, Self, TypeVar

import httpx2
from cognite.client import global_config
from rich.console import Console

from cognite_toolkit._cdf_tk.client.config import ToolkitClientConfig
from cognite_toolkit._cdf_tk.client.http_client._credential_provider import NoCredentials
from cognite_toolkit._cdf_tk.client.http_client._data_classes import (
    BaseRequestMessage,
    ErrorDetails,
    FailedRequest,
    FailedResponse,
    HTTPResult,
    RequestMessage,
    SuccessResponse,
)
from cognite_toolkit._cdf_tk.client.http_client._item_classes import (
    ItemsFailedRequest,
    ItemsFailedResponse,
    ItemsRequest,
    ItemsResultList,
    ItemsResultMessage,
    ItemsSuccessResponse,
)
from cognite_toolkit._cdf_tk.tk_warnings import HighSeverityWarning
from cognite_toolkit._cdf_tk.utils.auxiliary import get_current_toolkit_version, get_user_agent

log = logging.getLogger(__name__)

_T_Request_Message = TypeVar("_T_Request_Message", bound=BaseRequestMessage)


class HTTPClient:
    """An HTTP client.

    This class handles rate limiting, retries, and error handling for HTTP requests.

    Args:
        config (ToolkitClientConfig): Configuration for the Toolkit client.
        pool_connections (int): The number of connection pools to cache. Default is 10.
        pool_maxsize (int): The maximum number of connections to save in the pool. Default
            is 20.
        max_retries (int): The maximum number of retries for a request. Default is 10.
        retry_status_codes (frozenset[int]): HTTP status codes that should trigger a retry.
            Default is {408, 429, 502, 503, 504}.
        split_items_status_codes (frozenset[int]): In the case of ItemRequest with multiple
            items, these status codes will trigger splitting the request into smaller batches.
        console (Console | None): Optional Rich Console for printing warnings.

    """

    def __init__(
        self,
        config: ToolkitClientConfig,
        max_retries: int = 10,
        pool_connections: int = 10,
        pool_maxsize: int = 20,
        retry_status_codes: Set[int] = frozenset({408, 429, 502, 503, 504}),
        split_items_status_codes: Set[int] = frozenset({400, 404, 408, 409, 422, 502, 503, 504}),
        console: Console | None = None,
    ):
        self.config = config
        self._max_retries = max_retries
        self._pool_connections = pool_connections
        self._pool_maxsize = pool_maxsize
        self._retry_status_codes = retry_status_codes
        self._split_items_status_codes = split_items_status_codes
        self._console = console

        # Thread-safe session for connection pooling
        self.session = self._create_thread_safe_session()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc_value: BaseException | None, traceback: object | None
    ) -> Literal[False]:
        """Close the session when exiting the context."""
        self.session.close()
        return False  # Do not suppress exceptions

    def _create_thread_safe_session(self) -> httpx2.Client:
        return httpx2.Client(
            limits=httpx2.Limits(
                max_connections=self._pool_maxsize,
                max_keepalive_connections=self._pool_connections,
            ),
            timeout=self.config.timeout,
        )

    def _create_id_and_auth_headers(
        self,
        api_version: str | None = None,
        accept: str = "application/json",
    ) -> MutableMapping[str, str]:
        headers: MutableMapping[str, str] = {
            "User-Agent": f"httpx2/{httpx2.__version__} {get_user_agent()}",
            "accept": accept,
            "x-cdp-sdk": f"CogniteToolkit:{get_current_toolkit_version()}",
            "x-cdp-app": self.config.client_name,
            "cdf-version": api_version or self.config.api_subversion,
        }
        if not isinstance(self.config.credentials, NoCredentials):
            auth_name, auth_value = self.config.credentials.authorization_header()
            headers[auth_name] = auth_value
        return headers

    def create_headers(
        self,
        api_version: str | None = None,
        content_type: str = "application/json",
        accept: str = "application/json",
        content_length: int | None = None,
        disable_gzip: bool = False,
    ) -> MutableMapping[str, str]:
        headers = self._create_id_and_auth_headers(api_version=api_version, accept=accept)
        headers["Content-Type"] = content_type
        if content_length is not None:
            headers["Content-Length"] = str(content_length)
        if not global_config.disable_gzip and content_length is None and not disable_gzip:
            headers["Content-Encoding"] = "gzip"
        return headers

    @staticmethod
    def _get_retry_after_in_header(response: httpx2.Response) -> float | None:
        if "Retry-After" not in response.headers:
            return None
        try:
            return float(response.headers["Retry-After"])
        except ValueError:
            # Ignore invalid Retry-After header
            return None

    @staticmethod
    def _backoff_time(attempts: int) -> float:
        backoff_time = 0.5 * (2**attempts)
        return min(backoff_time, global_config.max_retry_backoff) * random.uniform(0, 1.0)

    def request_single(self, message: RequestMessage) -> RequestMessage | HTTPResult:
        """Send an HTTP request and return the response.

        Args:
            message (RequestMessage): The request message to send.
        Returns:
            RequestMessage2 | HTTPResult: The response message.
        """
        try:
            response = self._make_request(message)
            result = self._handle_response_single(response, message)
        except Exception as e:
            result = self._handle_error_single(e, message)
        return result

    def request_single_retries(self, message: RequestMessage) -> HTTPResult:
        """Send an HTTP request and handle retries.

        This method will keep retrying the request until it either succeeds or
        exhausts the maximum number of retries.

        Note this method will use the current thread to process all request, thus
        it is blocking.

        Args:
            message (RequestMessage): The request message to send.
        Returns:
            HTTPMessage2: The final response message, which can be either successful response or failed request.
        """
        if message.total_attempts > 0:
            raise RuntimeError(f"RequestMessage has already been attempted {message.total_attempts} times.")
        current_request = message
        while True:
            result = self.request_single(current_request)
            if isinstance(result, RequestMessage):
                current_request = result
            elif isinstance(result, HTTPResult):
                return result
            else:
                raise TypeError(f"Unexpected result type: {type(result)}")

    def _make_request(self, message: BaseRequestMessage) -> httpx2.Response:
        headers = self.create_headers(
            message.api_version,
            message.content_type,
            message.accept,
            content_length=message.content_length,
            disable_gzip=message.disable_gzip,
        )
        return self.session.request(
            method=message.method,
            url=message.endpoint_url,
            content=message.content,
            headers=headers,
            params=message.parameters,
            timeout=message.client_timeout or self.config.timeout,
            follow_redirects=False,
        )

    def _handle_response_single(
        self, response: httpx2.Response, request: RequestMessage
    ) -> RequestMessage | HTTPResult:
        if 200 <= response.status_code < 300:
            return SuccessResponse(
                status_code=response.status_code,
                body=response.text,
                content=response.content,
            )
        error_details = ErrorDetails.from_response(response)
        if retry_request := self._retry_request(response, request, error_details):
            return retry_request
        else:
            # Permanent failure
            return FailedResponse(
                status_code=response.status_code,
                body=response.text,
                error=error_details,
            )

    def _retry_request(
        self, response: httpx2.Response, request: _T_Request_Message, error_details: ErrorDetails
    ) -> _T_Request_Message | None:
        retry_after = self._get_retry_after_in_header(response)
        if retry_after is not None and response.status_code == 429 and request.status_attempt < self._max_retries:
            if self._console is not None:
                short_url = request.endpoint_url.removeprefix(self.config.base_api_url)
                HighSeverityWarning(
                    f"Rate limit exceeded for the {short_url!r} endpoint. Retrying after {retry_after} seconds.\n"
                    "This is automatically handled by Toolkit, but it will take longer than normal to complete "
                    "the request(s)."
                ).print_warning(console=self._console)
            request.status_attempt += 1
            request.retried_status_codes.append(response.status_code)
            time.sleep(retry_after)
            return request

        retry_status_codes = (
            self._retry_status_codes if request.retry_status_codes is None else request.retry_status_codes
        )
        should_retry = response.status_code in retry_status_codes or error_details.is_auto_retryable is True
        if request.status_attempt < self._max_retries and should_retry:
            request.status_attempt += 1
            request.retried_status_codes.append(response.status_code)
            time.sleep(self._backoff_time(request.total_attempts))
            return request
        return None

    def _handle_error_single(self, e: Exception, request: RequestMessage) -> RequestMessage | HTTPResult:
        if isinstance(e, httpx2.ReadTimeout | httpx2.TimeoutException | httpx2.ReadError):
            error_type = "read"
            request.read_attempt += 1
            attempts = request.read_attempt
        elif isinstance(e, ConnectionError | httpx2.ConnectError | httpx2.ConnectTimeout):
            error_type = "connect"
            request.connect_attempt += 1
            attempts = request.connect_attempt
        else:
            error_msg = f"Unexpected exception: {e!s}"
            return FailedRequest(error=error_msg)

        if attempts <= self._max_retries:
            time.sleep(self._backoff_time(request.total_attempts))
            return request
        else:
            # We have already incremented the attempt count, so we subtract 1 here
            error_msg = f"RequestException after {request.total_attempts - 1} attempts ({error_type} error): {e!s}"

            return FailedRequest(error=error_msg)

    def _execute_raw_with_retries(
        self,
        method: Literal["GET", "POST", "PUT", "DELETE"],
        url: str,
        max_retries: int,
        content: bytes | Iterable[bytes] | None = None,
        files: dict[str, tuple[str, bytes, str]] | None = None,
        data: dict[str, str] | None = None,
        headers: MutableMapping[str, str] | None = None,
    ) -> SuccessResponse | FailedResponse:
        attempt = 0
        last_error_code: int = -1
        while attempt <= max_retries:
            try:
                response = self.session.request(
                    method=method,
                    url=url,
                    content=content,
                    files=files,
                    data=data,
                    headers=headers,
                    follow_redirects=False,
                )
                if 200 <= response.status_code < 300:
                    return SuccessResponse(
                        status_code=response.status_code,
                        body=response.text,
                        content=response.content,
                    )
                last_error_code = response.status_code
                # Check if we should retry based on status code
                if response.status_code in self._retry_status_codes:
                    retry_after = self._get_retry_after_in_header(response)
                    time.sleep(retry_after if retry_after is not None else self._backoff_time(attempt))
                    attempt += 1
                    continue
                return FailedResponse(
                    status_code=response.status_code,
                    body=response.text,
                    error=ErrorDetails.from_response(response),
                )
            except (
                httpx2.ReadTimeout,
                httpx2.TimeoutException,
                ConnectionError,
                httpx2.ConnectError,
                httpx2.ConnectTimeout,
            ) as e:
                attempt += 1
                if attempt <= max_retries:
                    time.sleep(self._backoff_time(attempt))
                    continue
                return FailedResponse(
                    status_code=last_error_code,
                    body=f"Request failed after {attempt} attempts: {e!s}",
                    error=ErrorDetails(
                        code=last_error_code,
                        message=f"Request failed after {attempt} attempts: {e!s}",
                    ),
                )

        # Should not reach here, but just in case
        return FailedResponse(
            status_code=last_error_code,
            body=f"Request failed after {attempt} attempts.",
            error=ErrorDetails(code=last_error_code, message=f"Request failed after {attempt} attempts."),
        )

    def request_raw_retries(
        self,
        method: Literal["GET", "POST", "PUT", "DELETE"],
        url: str,
        content: bytes | Iterable[bytes],
        headers: dict[str, str] | None = None,
        max_retries: int | None = None,
    ) -> SuccessResponse | FailedResponse:
        """Send a raw HTTP request with retry logic but without authentication headers.

        This is useful for uploading to signed URLs (e.g., GCS signed URLs) where
        authentication is embedded in the URL and adding auth headers would cause errors.
        """
        retries = max_retries if max_retries is not None else self._max_retries
        return self._execute_raw_with_retries(method, url, retries, content=content, headers=headers)

    def request_multipart_retries(
        self,
        url: str,
        files: dict[str, tuple[str, bytes, str]],
        form_fields: dict[str, str],
        api_version: str | None = None,
    ) -> SuccessResponse | FailedResponse:
        """POST multipart/form-data to a CDF endpoint with auth headers and retry logic.

        Uses httpx2's native multipart encoder — Content-Type (with boundary) and
        Content-Length are set automatically. Unlike request_raw_retries, CDF auth
        headers are included because this method targets CDF endpoints, not signed URLs.
        """
        # Content-Type is intentionally absent — httpx2 sets it from the multipart body (including boundary).
        headers = self._create_id_and_auth_headers(api_version=api_version, accept="application/json")
        return self._execute_raw_with_retries(
            "POST", url, self._max_retries, files=files, data=form_fields, headers=headers
        )

    def stream_events(self, message: RequestMessage) -> Generator[str, None, None]:
        """Send a request and yield the data of each server-sent event as it arrives.

        The request is sent when iteration starts, and it is not retried, as that could repeat events.

        Args:
            message: The request message. Its accept header should be "text/event-stream".

        Yields:
            The data payload of each event, with multi-line data joined by newlines.
        """
        headers = self.create_headers(
            message.api_version, message.content_type, message.accept, disable_gzip=message.disable_gzip
        )
        with self.session.stream(
            message.method,
            message.endpoint_url,
            content=message.content,
            headers=headers,
            timeout=message.client_timeout or self.config.timeout,
            follow_redirects=False,
        ) as response:
            if not 200 <= response.status_code < 300:
                response.read()
                FailedResponse(
                    status_code=response.status_code,
                    body=response.text,
                    error=ErrorDetails.from_response(response),
                ).get_success_or_raise(message)
            data_lines: list[str] = []
            for line in response.iter_lines():
                if line.startswith("data:"):
                    data_lines.append(line.removeprefix("data:").removeprefix(" "))
                elif not line and data_lines:
                    yield "\n".join(data_lines)
                    data_lines = []
            if data_lines:
                yield "\n".join(data_lines)

    def request_items(self, message: ItemsRequest) -> Sequence[ItemsRequest | ItemsResultMessage]:
        """Send an HTTP request with multiple items and return the response.

        Args:
            message (ItemsRequest): The request message to send.
        Returns:
            Sequence[ItemsRequest2 | ItemsResultMessage]: The response message(s). This can also
                include ItemsRequest2(s) to be retried or split.
        """
        if message.tracker and message.tracker.limit_reached():
            return [
                ItemsFailedRequest(
                    ids=[str(item) for item in message.items],
                    error_message=message.parent_error_message
                    or f"Aborting further splitting of requests after {message.tracker.failed_split_count} failed attempts.",
                )
            ]
        try:
            response = self._make_request(message)
            results = self._handle_items_response(response, message)
        except Exception as e:
            results = self._handle_items_error(e, message)
        return results

    def request_items_retries(self, message: ItemsRequest) -> ItemsResultList:
        """Send an HTTP request with multiple items and handle retries.

        This method will keep retrying the request until it either succeeds or
        exhausts the maximum number of retries.

        Note this method will use the current thread to process all request, thus
        it is blocking.

        Args:
            message (ItemsRequest): The request message to send.
        Returns:
            Sequence[ItemsResultMessage]: The final response message, which can be either successful response or failed request.
        """
        if message.total_attempts > 0:
            raise RuntimeError(f"ItemsRequest2 has already been attempted {message.total_attempts} times.")
        pending_requests: deque[ItemsRequest] = deque()
        pending_requests.append(message)
        final_responses = ItemsResultList([])
        while pending_requests:
            current_request = pending_requests.popleft()
            results = self.request_items(current_request)

            for result in results:
                if isinstance(result, ItemsRequest):
                    pending_requests.append(result)
                elif isinstance(result, ItemsResultMessage):
                    final_responses.append(result)
                else:
                    raise TypeError(f"Unexpected result type: {type(result)}")

        return final_responses

    def _handle_items_response(
        self, response: httpx2.Response, request: ItemsRequest
    ) -> Sequence[ItemsRequest | ItemsResultMessage]:
        if 200 <= response.status_code < 300:
            return [
                ItemsSuccessResponse(
                    ids=[str(item) for item in request.items],
                    status_code=response.status_code,
                    body=response.text,
                    content=response.content,
                )
            ]
        elif len(request.items) > 1 and response.status_code in self._split_items_status_codes:
            # 4XX: Status there is at least one item that is invalid, split the batch to get all valid items processed
            # 5xx: Server error, split to reduce the number of items in each request, and count as a status attempt
            error_details = ErrorDetails.from_response(response)
            status_attempts = request.status_attempt
            if 500 <= response.status_code < 600:
                status_attempts += 1
                request.retried_status_codes.append(response.status_code)
            splits = request.split(status_attempts=status_attempts, error_message=error_details.message)
            if splits[0].tracker and splits[0].tracker.limit_reached():
                return [
                    ItemsFailedResponse(
                        ids=[str(item) for item in request.items],
                        status_code=response.status_code,
                        body=response.text,
                        error=error_details,
                    )
                ]
            return splits

        error_details = ErrorDetails.from_response(response)
        if retry_request := self._retry_request(response, request, error_details):
            return [retry_request]
        else:
            # Permanent failure
            return [
                ItemsFailedResponse(
                    ids=[str(item) for item in request.items],
                    status_code=response.status_code,
                    body=response.text,
                    error=error_details,
                )
            ]

    def _handle_items_error(self, e: Exception, request: ItemsRequest) -> Sequence[ItemsRequest | ItemsResultMessage]:
        if isinstance(e, httpx2.ReadTimeout | httpx2.TimeoutException | httpx2.ReadError):
            error_type = "read"
            request.read_attempt += 1
            attempts = request.read_attempt
        elif isinstance(e, ConnectionError | httpx2.ConnectError | httpx2.ConnectTimeout):
            error_type = "connect"
            request.connect_attempt += 1
            attempts = request.connect_attempt
        else:
            error_msg = f"Unexpected exception: {e!s}"
            return [
                ItemsFailedRequest(
                    ids=[str(item) for item in request.items],
                    error_message=error_msg,
                )
            ]

        if attempts <= self._max_retries:
            time.sleep(self._backoff_time(request.total_attempts))
            return [request]
        else:
            # We have already incremented the attempt count, so we subtract 1 here
            error_msg = f"RequestException after {request.total_attempts - 1} attempts ({error_type} error): {e!s}"

            return [
                ItemsFailedRequest(
                    ids=[str(item) for item in request.items],
                    error_message=error_msg,
                )
            ]
