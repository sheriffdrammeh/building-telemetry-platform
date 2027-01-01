"""uvicorn's HTTP protocol with a real limit on the size of the headers.

The limit of h11 only applies while a request is incomplete, so headers of up to 256 KB
were accepted if they arrived in one read. Requests that are refused here never reach the
application, so this also writes their log line and problem details.
"""

import json
import re
import uuid
from typing import Any

import h11
from uvicorn.protocols.http.h11_impl import H11Protocol

from telemetry_api.problems import MEDIA_TYPE, problem_body
from telemetry_api.request_log import COMMON_HEADERS, log

# The request line, all headers and the empty line after them, as received. More than any
# real token needs.
MAX_HEAD_BYTES = 16 * 1024

_END_OF_HEAD = re.compile(rb"\n\r?\n")  # What h11 looks for.


class _LimitedConnection(h11.Connection):
    head_too_large = False

    def next_event(self) -> Any:
        if self.their_state is h11.IDLE:  # The next bytes are the head of a request.
            received, _ = self.trailing_data
            end = _END_OF_HEAD.search(received)
            if (end.end() if end else len(received)) > MAX_HEAD_BYTES:
                self.head_too_large = True
                raise h11.RemoteProtocolError("head too large", error_status_hint=431)
        return super().next_event()


class LimitedH11Protocol(H11Protocol):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.conn = _LimitedConnection(h11.SERVER, MAX_HEAD_BYTES)

    def send_400_response(self, msg: str) -> None:
        """Called by uvicorn for every request that h11 refuses."""
        status, code, title = 400, "bad-request", "This is not a valid HTTP request"
        if self.conn.head_too_large:
            status, code = 431, "headers-too-large"
            title = f"The request headers are larger than {MAX_HEAD_BYTES} bytes"
        if self.conn.our_state not in (h11.IDLE, h11.SEND_RESPONSE):
            self.transport.close()  # An answer has already begun.
            return
        request_id = str(uuid.uuid4())
        line = {"request_id": request_id, "status": status, "reason": code}
        log.info(json.dumps(line))
        body = json.dumps(problem_body(request_id, status, code, title)).encode()
        headers = [
            (b"content-type", MEDIA_TYPE.encode()),
            (b"content-length", str(len(body)).encode()),
            (b"connection", b"close"),
            *COMMON_HEADERS,
        ]
        for event in (
            h11.Response(status_code=status, headers=headers),
            h11.Data(data=body),
            h11.EndOfMessage(),
        ):
            self.transport.write(self.conn.send(event) or b"")
        self.transport.close()
