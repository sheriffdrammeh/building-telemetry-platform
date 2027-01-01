"""The endpoints. All of them only read."""

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractContextManager, asynccontextmanager
from datetime import datetime, timedelta
from itertools import islice
from typing import Annotated, Any, Literal, Protocol

from fastapi import APIRouter, Depends, FastAPI, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from psycopg import errors
from pydantic import BaseModel, ConfigDict, Field, ValidationInfo, field_validator
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse, Response

from telemetry_api import authorization, cursors, queries
from telemetry_api.auth import Caller, PermissionMissing, TokenRefused, Verifier
from telemetry_api.authorization import DeviceNotFound
from telemetry_api.cached_lists import CachedLists, ListsUnavailable
from telemetry_api.cursors import InvalidCursor
from telemetry_api.jwks import KeysUnavailable
from telemetry_api.problems import openapi_responses, problem
from telemetry_api.request_log import RequestLog
from telemetry_core.models import DeviceId, UtcTimestamp
from telemetry_pipeline.database import RETRYABLE_ERRORS, Connection

MAX_PAGE = 1000
# Each row of the history can be on a page of its own on the disk. Without any cache, this
# many take less than 2 seconds on the planned disk. ADR 005 has the calculation.
MAX_HISTORY_PAGE = 100
# Twice as many: the beginning and the end of an alert are two rows.
MAX_ALERTS_PAGE = 50
MAX_MEASUREMENTS_RANGE = timedelta(days=31)
# A little more than the 90 days that alerts are kept.
MAX_ALERTS_RANGE = timedelta(days=92)

_RETRY_AFTER = {"Retry-After": "5"}


class Database(Protocol):
    """The part of psycopg_pool.ConnectionPool that is used here."""

    def connection(self) -> AbstractContextManager[Connection]: ...


# Parameters


class _Parameters(BaseModel):
    model_config = ConfigDict(extra="forbid")  # A misspelled name is an error.

    cursor: Annotated[str | None, Field(max_length=cursors.MAX_LENGTH)] = None


class DevicesPage(_Parameters):
    limit: Annotated[int, Field(ge=1, le=MAX_PAGE)] = MAX_PAGE


class Page(_Parameters):
    limit: Annotated[int, Field(ge=1, le=MAX_PAGE)] = 100


def _check_range(end: datetime, info: ValidationInfo, longest: timedelta) -> datetime:
    start = info.data.get("start")  # Missing if it is invalid itself.
    if start is not None and end <= start:
        raise ValueError("must be later than from")
    if start is not None and end - start > longest:
        raise ValueError(f"must be at most {longest.days} days after from")
    return end


class _Range(Page):
    start: Annotated[UtcTimestamp, Field(alias="from")]
    end: Annotated[UtcTimestamp, Field(alias="to", description="Not included.")]


class MeasurementsRange(_Range):
    limit: Annotated[int, Field(ge=1, le=MAX_HISTORY_PAGE)] = MAX_HISTORY_PAGE

    @field_validator("end")
    @classmethod
    def _check(cls, end: datetime, info: ValidationInfo) -> datetime:
        return _check_range(end, info, MAX_MEASUREMENTS_RANGE)


class AlertsRange(_Range):
    limit: Annotated[int, Field(ge=1, le=MAX_ALERTS_PAGE)] = MAX_ALERTS_PAGE

    @field_validator("end")
    @classmethod
    def _check(cls, end: datetime, info: ValidationInfo) -> datetime:
        return _check_range(end, info, MAX_ALERTS_RANGE)


# Responses


class Measurement(BaseModel):
    measured_at: Annotated[datetime, Field(description="The clock of the device.")]
    enqueued_at: Annotated[datetime, Field(description="The clock of the platform.")]
    temperature: Annotated[float, Field(description="°C")]
    humidity: Annotated[float, Field(description="% relative humidity")]
    co2: Annotated[float, Field(description="ppm")]


class Device(BaseModel):
    device_id: str
    monitored: Annotated[
        bool | None,
        Field(description="False after decommissioning. Null if alerting has not seen it."),
    ]
    last_seen_at: Annotated[
        datetime | None,
        Field(description="Its last message of any kind, by the clock of the platform."),
    ]
    latest: Measurement


class Alert(BaseModel):
    device_id: str
    alert_type: Literal["co2_high", "offline"]
    opened_at: Annotated[datetime, Field(description="The clock of the platform.")]
    closed_at: Annotated[datetime | None, Field(description="Null while it is open.")]
    close_reason: Literal["recovered", "decommissioned"] | None
    condition_since: Annotated[
        datetime | None,
        Field(description="The clock of the device for co2_high, else of the platform."),
    ]
    co2: Annotated[float | None, Field(description="ppm when the alert opened")]


class _List(BaseModel):
    next_cursor: Annotated[
        str | None,
        Field(description="Repeat the request with it for the next page. Null at the end."),
    ]


class _CachedList(_List):
    as_of: Annotated[
        datetime,
        Field(description="When this was read. Normally seconds ago, at most 5 minutes."),
    ]


class Devices(_CachedList):
    items: list[Device]


class Measurements(_List):
    items: list[Measurement]


class Alerts(_List):
    items: list[Alert]


class OpenAlerts(_CachedList):
    items: list[Alert]


# Endpoints. Not async: a query blocks its thread, and the pool limits how many run.


def _authenticate(
    request: Request,
    credentials: Annotated[
        HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))
    ],
) -> Caller:
    if credentials is None:
        raise TokenRefused("missing-token")
    verifier: Verifier = request.app.state.verifier
    caller = verifier.verify(credentials.credentials)
    request.state.caller_id = caller.id
    return caller


def _database(request: Request) -> Database:
    database: Database = request.app.state.database
    return database


def _cached_lists(request: Request) -> CachedLists:
    lists: CachedLists = request.app.state.lists
    return lists


AuthenticatedCaller = Annotated[Caller, Depends(_authenticate)]
RequestDatabase = Annotated[Database, Depends(_database)]
RequestLists = Annotated[CachedLists, Depends(_cached_lists)]
RequestedDevice = Annotated[DeviceId, Path()]

# The dependency of the router runs first, so nobody can probe parameters without a token.
api = APIRouter(
    prefix="/api/v1",
    dependencies=[Depends(_authenticate)],
    responses=openapi_responses(401, 403, 404, 422, 500, 503),
)
health = APIRouter(prefix="/health", include_in_schema=False)


def _page(
    rows: list[dict[str, Any]],
    limit: int,
    position: Callable[[dict[str, Any]], str],
) -> tuple[list[dict[str, Any]], str | None]:
    """Remove the extra row, which shows that there is another page."""
    if len(rows) <= limit:
        return rows, None
    return rows[:limit], position(rows[limit - 1])


@api.get("/devices", summary="The latest values of every device")
def get_devices(
    caller: AuthenticatedCaller,
    lists: RequestLists,
    query: Annotated[DevicesPage, Query()],
) -> Devices:
    after = cursors.decode(cursors.DEVICES, query.cursor)
    access = authorization.authorize(caller)
    snapshot = lists.current()
    [last] = after or ("",)  # Every id sorts after the empty text.
    matching = (
        dict(row)
        for row in snapshot.devices
        if row["device_id"] > last and access.allows(row["device_id"])
    )
    rows, following = _page(
        list(islice(matching, query.limit + 1)),
        query.limit,
        lambda row: cursors.encode(cursors.DEVICES, (row["device_id"],)),
    )
    items = [Device(**row, latest=Measurement(**row)) for row in rows]
    return Devices(as_of=snapshot.as_of, items=items, next_cursor=following)


@api.get("/devices/{device_id}/measurements", summary="The history of one device")
def get_measurements(
    caller: AuthenticatedCaller,
    database: RequestDatabase,
    device_id: RequestedDevice,
    query: Annotated[MeasurementsRange, Query()],
) -> Measurements:
    after = cursors.decode(cursors.MEASUREMENTS, query.cursor)
    access = authorization.authorize(caller, device_id)
    with database.connection() as connection:
        rows = queries.measurements(
            connection, access, query.start, query.end, after, query.limit + 1
        )
        if not rows and not queries.device_exists(connection, access):
            raise DeviceNotFound
    rows, following = _page(
        rows,
        query.limit,
        lambda row: cursors.encode(
            cursors.MEASUREMENTS,
            (row["measured_at"], row["sequence_number"], row["boot_id"]),
        ),
    )
    return Measurements(items=[Measurement(**row) for row in rows], next_cursor=following)


def _alert_position(row: dict[str, Any]) -> str:
    return cursors.encode(cursors.ALERTS, (row["opened_at"], row["id"]))


@api.get("/alerts/open", summary="The open alerts of every device")
def get_open_alerts(
    caller: AuthenticatedCaller,
    lists: RequestLists,
    query: Annotated[Page, Query()],
) -> OpenAlerts:
    after = cursors.decode(cursors.ALERTS, query.cursor)
    access = authorization.authorize(caller)
    snapshot = lists.current()
    matching = (
        dict(row)
        for row in snapshot.open_alerts
        if (after is None or (row["opened_at"], row["id"]) < after)
        and access.allows(row["device_id"])
    )
    rows, following = _page(
        list(islice(matching, query.limit + 1)), query.limit, _alert_position
    )
    items = [Alert(**row) for row in rows]
    return OpenAlerts(as_of=snapshot.as_of, items=items, next_cursor=following)


@api.get(
    "/devices/{device_id}/alerts",
    summary="The alerts of one device that were open at some time in the range",
)
def get_alerts(
    caller: AuthenticatedCaller,
    database: RequestDatabase,
    device_id: RequestedDevice,
    query: Annotated[AlertsRange, Query()],
) -> Alerts:
    after = cursors.decode(cursors.ALERTS, query.cursor)
    access = authorization.authorize(caller, device_id)
    with database.connection() as connection:
        rows = queries.alerts(
            connection, access, query.start, query.end, after, query.limit + 1
        )
        if not rows and not queries.device_exists(connection, access):
            raise DeviceNotFound
    rows, following = _page(rows, query.limit, _alert_position)
    return Alerts(items=[Alert(**row) for row in rows], next_cursor=following)


@api.get("/openapi.json", include_in_schema=False)
def get_openapi(request: Request) -> dict[str, Any]:
    app: FastAPI = request.app
    return app.openapi()


# Async, so that they answer even when every thread waits for the database.


@health.get("/live")
async def live() -> dict[str, str]:
    return {"status": "alive"}


@health.get("/ready")
async def ready(request: Request) -> Response:
    if not request.app.state.is_ready():
        return problem(request, 503, "not-ready", "Not ready", headers=_RETRY_AFTER)
    return JSONResponse({"status": "ready"})


# Errors


async def _token_refused(request: Request, exc: Exception) -> Response:
    assert isinstance(exc, TokenRefused)
    return problem(
        request,
        401,
        "unauthorized",
        "A valid bearer token is required",
        reason=exc.reason,
        headers={"WWW-Authenticate": "Bearer"},
    )


async def _permission_missing(request: Request, exc: Exception) -> Response:
    assert isinstance(exc, PermissionMissing)
    request.state.caller_id = exc.caller.id
    return problem(
        request,
        403,
        "forbidden",
        "The token does not allow reading",
        headers={"WWW-Authenticate": 'Bearer error="insufficient_scope"'},
    )


async def _keys_unavailable(request: Request, exc: Exception) -> Response:
    return _unavailable(request, "token-keys-unavailable")


async def _lists_unavailable(request: Request, exc: Exception) -> Response:
    return _unavailable(request, "lists-unavailable")


async def _database_error(request: Request, exc: Exception) -> Response:
    timeout = isinstance(exc, errors.QueryCanceled)
    return _unavailable(request, "query-timeout" if timeout else "database-unavailable")


def _unavailable(request: Request, reason: str) -> Response:
    return problem(
        request,
        503,
        "unavailable",
        "Temporarily unavailable",
        reason=reason,
        headers=_RETRY_AFTER,
    )


async def _device_not_found(request: Request, exc: Exception) -> Response:
    return problem(
        request, 404, "not-found", "There is no such device", reason="unknown-device"
    )


async def _http_error(request: Request, exc: Exception) -> Response:
    """From the framework: an unknown path or a method that is not allowed."""
    assert isinstance(exc, HTTPException)
    code, title = {
        404: ("not-found", "There is no such path"),
        405: ("method-not-allowed", "This method is not allowed"),
    }.get(exc.status_code, ("http-error", "The request failed"))
    return problem(request, exc.status_code, code, title, headers=exc.headers)


async def _invalid_cursor(request: Request, exc: Exception) -> Response:
    message = "is not a cursor of this list"
    return _invalid(request, [{"parameter": "cursor", "message": message}])


async def _invalid_parameters(request: Request, exc: Exception) -> Response:
    assert isinstance(exc, RequestValidationError)
    # Only the name and the message. Pydantic also reports the value that was sent.
    return _invalid(
        request,
        [
            {"parameter": str(error["loc"][-1])[:64], "message": error["msg"]}
            for error in exc.errors()
        ],
    )


def _invalid(request: Request, found: list[dict[str, str]]) -> Response:
    return problem(
        request, 422, "invalid-parameter", "A parameter is not valid", errors=found
    )


def create_app(
    database: Database,
    lists: CachedLists,
    verifier: Verifier,
    *,
    is_ready: Callable[[], bool] = lambda: True,
    resources: Callable[[], AbstractContextManager[None]] | None = None,
) -> FastAPI:
    """`resources` is entered at startup and left at shutdown."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if resources is None:
            yield
        else:
            with resources():
                yield

    app = FastAPI(
        title="Building telemetry",
        version="1",
        # The pages with documentation load scripts from another site, and the description
        # needs a token like everything else.
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        redirect_slashes=False,
        lifespan=lifespan,
    )
    app.state.database = database
    app.state.lists = lists
    app.state.verifier = verifier
    app.state.is_ready = is_ready
    app.include_router(api)
    app.include_router(health)
    app.add_exception_handler(TokenRefused, _token_refused)
    app.add_exception_handler(PermissionMissing, _permission_missing)
    app.add_exception_handler(KeysUnavailable, _keys_unavailable)
    app.add_exception_handler(ListsUnavailable, _lists_unavailable)
    app.add_exception_handler(DeviceNotFound, _device_not_found)
    app.add_exception_handler(InvalidCursor, _invalid_cursor)
    app.add_exception_handler(RequestValidationError, _invalid_parameters)
    app.add_exception_handler(HTTPException, _http_error)
    for error in RETRYABLE_ERRORS:
        app.add_exception_handler(error, _database_error)
    app.add_middleware(RequestLog)
    return app
