"""One log line per request, and what every response has in common.

The line never contains the token, the real path or the query string: they can identify a
person, or a room and so the people in it.
"""

import json
import logging
import time
import traceback
import uuid

from fastapi import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from telemetry_api.problems import problem

COMMON_HEADERS = [
    # Data about rooms does not belong in a shared cache.
    (b"cache-control", b"no-store"),
    (b"x-content-type-options", b"nosniff"),
    (b"content-security-policy", b"default-src 'none'; frame-ancestors 'none'"),
]

log = logging.getLogger("telemetry_api.requests")


class RequestLog:
    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        state = scope.setdefault("state", {})
        state["request_id"] = str(uuid.uuid4())
        started = time.perf_counter()
        status: int | None = None

        async def send_with_headers(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                message["headers"] = [*message.get("headers", []), *COMMON_HEADERS]
            await send(message)

        try:
            await self._app(scope, receive, send_with_headers)
        except Exception as exc:
            # Without the message of the exception: it can quote a value.
            frames = "".join(traceback.format_tb(exc.__traceback__))
            log.error(
                json.dumps(
                    {
                        "request_id": state["request_id"],
                        "error": type(exc).__name__,
                        "traceback": frames,
                    }
                )
            )
            if status is None:
                request = Request(scope, receive)
                response = problem(
                    request, 500, "internal-error", "Internal server error"
                )
                await response(scope, receive, send_with_headers)
        finally:
            self._write(scope, status, time.perf_counter() - started)

    def _write(self, scope: Scope, status: int | None, seconds: float) -> None:
        path = getattr(scope.get("route"), "path", None)
        if path is not None and path.startswith("/health/") and status == 200:
            return  # Several per minute and pod, and they say nothing.
        state = scope["state"]
        line = {
            "request_id": state["request_id"],
            "method": scope["method"],
            "path": path,  # The template. Null if there is no such path.
            "status": status,  # Null if the client went away.
            "duration_ms": round(seconds * 1000, 1),
            "caller": state.get("caller_id"),
        }
        if "reason" in state:
            line["reason"] = state["reason"]
        log.info(json.dumps(line))
