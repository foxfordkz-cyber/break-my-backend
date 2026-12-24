"""Request body limits, strict JSON content type and security headers, as one ASGI middleware."""

import asyncio
import json

from fastapi import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

# The API returns JSON only, so nothing may be loaded, framed or sniffed from it.
# /docs and /redoc load Swagger and ReDoc from a CDN, so they don't get the CSP.
HEADERS = [
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
    (b"referrer-policy", b"no-referrer"),
    (b"strict-transport-security", b"max-age=31536000"),
]
CSP = (b"content-security-policy", b"default-src 'none'; frame-ancestors 'none'")
DOC_PATHS = ("/docs", "/redoc")


def is_json(content_type: str) -> bool:
    return content_type.split(";")[0].strip().lower() == "application/json"


class Guard:
    def __init__(
        self,
        app: ASGIApp,
        max_body_bytes: int,
        max_body_s: float,
        json_paths: frozenset[str],
        behind_proxy: bool,
    ) -> None:
        self.app = app
        self.max_body_bytes = max_body_bytes
        self.max_body_s = max_body_s
        self.json_paths = json_paths
        self.behind_proxy = behind_proxy

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        extra = HEADERS if scope["path"].startswith(DOC_PATHS) else [*HEADERS, CSP]

        async def send_secured(message: Message) -> None:
            if message["type"] == "http.response.start":
                names = {name.lower() for name, _ in message["headers"]}
                headers = [*message["headers"], *extra]
                if b"cache-control" not in names:
                    headers.append((b"cache-control", b"no-store"))  # payments must not be cached
                message["headers"] = headers
            await send(message)

        async def reject(status: int, detail: str) -> None:
            body = json.dumps({"detail": detail}).encode()
            await send_secured(
                {
                    "type": "http.response.start",
                    "status": status,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode()),
                    ],
                }
            )
            await send_secured({"type": "http.response.body", "body": body})

        headers = dict(scope["headers"])
        if self.behind_proxy and headers.get(b"x-forwarded-proto") == b"https":
            scope["scheme"] = "https"  # the proxy ends TLS; a redirect must not lead to http
        length = headers.get(b"content-length", b"")
        if length.isdigit() and int(length) > self.max_body_bytes:
            await reject(413, f"Request body is larger than {self.max_body_bytes} bytes")
            return
        takes_json = scope["method"] == "POST" and scope["path"] in self.json_paths
        if takes_json and not is_json(headers.get(b"content-type", b"").decode("latin-1")):
            await reject(415, "Content-Type must be application/json")
            return

        received = 0
        # One deadline for the whole body, so a client can't buy time with single bytes. uvicorn
        # has no such limit: without it a request that never ends its body stays for ever.
        # Routes without a body are left alone; the stream waits in receive() for a disconnect.
        waiting_for_body = takes_json
        deadline = asyncio.get_running_loop().time() + self.max_body_s

        async def receive_limited() -> Message:
            # Content-Length can be missing (chunked upload) or wrong, so count what arrives.
            nonlocal received, waiting_for_body
            try:
                async with asyncio.timeout_at(deadline if waiting_for_body else None):
                    message = await receive()
            except TimeoutError:
                # The rest of the body may still come, so this connection can't be used again.
                raise HTTPException(
                    408,
                    f"Request body did not arrive within {self.max_body_s:g} s",
                    headers={"Connection": "close"},
                ) from None
            waiting_for_body = waiting_for_body and message.get("more_body", False)
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > self.max_body_bytes:
                    # Raised inside the handler's body read; FastAPI turns it into the response.
                    raise HTTPException(
                        413, f"Request body is larger than {self.max_body_bytes} bytes"
                    )
            return message

        await self.app(scope, receive_limited, send_secured)
