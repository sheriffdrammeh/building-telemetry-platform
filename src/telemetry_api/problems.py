"""Every error as problem details, RFC 9457, without internal details."""

from collections.abc import Mapping
from typing import Any

from fastapi import Request
from starlette.responses import JSONResponse

MEDIA_TYPE = "application/problem+json"

# For OpenAPI only.
SCHEMA = {
    "type": "object",
    "required": ["type", "title", "status", "instance"],
    "properties": {
        "type": {"type": "string", "example": "urn:telemetry:problem:not-found"},
        "title": {"type": "string"},
        "status": {"type": "integer"},
        "instance": {"type": "string", "description": "The id of this request."},
        "errors": {
            "type": "array",
            "description": "Only for invalid parameters.",
            "items": {
                "type": "object",
                "properties": {
                    "parameter": {"type": "string"},
                    "message": {"type": "string"},
                },
            },
        },
    },
}


def openapi_responses(*statuses: int) -> dict[int | str, dict[str, Any]]:
    content = {MEDIA_TYPE: {"schema": SCHEMA}}
    return {status: {"description": "", "content": content} for status in statuses}


def problem_body(request_id: str, status: int, code: str, title: str) -> dict[str, Any]:
    return {
        "type": f"urn:telemetry:problem:{code}",
        "title": title,
        "status": status,
        "instance": f"urn:uuid:{request_id}",
    }


def problem(
    request: Request,
    status: int,
    code: str,
    title: str,
    *,
    reason: str | None = None,
    headers: Mapping[str, str] | None = None,
    errors: list[dict[str, str]] | None = None,
) -> JSONResponse:
    """`reason` only goes to the log."""
    request.state.reason = reason or code
    body = problem_body(request.state.request_id, status, code, title)
    if errors is not None:
        body["errors"] = errors
    return JSONResponse(body, status, headers=headers, media_type=MEDIA_TYPE)
