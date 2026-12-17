"""Work out who is calling: client IP behind the platform proxy, plus a session id."""

from __future__ import annotations

import hashlib
import ipaddress
import re
from dataclasses import dataclass

from starlette.requests import HTTPConnection

from .config import Settings

_SESSION = re.compile(r"^[A-Za-z0-9-]{8,64}$")


def _valid_ip(value: str) -> str | None:
    try:
        return str(ipaddress.ip_address(value.strip()))
    except ValueError:
        return None


def client_ip(conn: HTTPConnection, settings: Settings) -> str:
    if settings.client_ip_header:
        ip = _valid_ip(conn.headers.get(settings.client_ip_header, ""))
        if ip:
            return ip
    if settings.trusted_proxy_hops > 0:
        forwarded = [p for p in conn.headers.get("x-forwarded-for", "").split(",") if p.strip()]
        if forwarded:
            # Proxies append, so the entry our own proxy added sits `hops` from the right.
            index = max(0, len(forwarded) - settings.trusted_proxy_hops)
            ip = _valid_ip(forwarded[index])
            if ip:
                return ip
    return conn.client.host if conn.client else "unknown"


@dataclass(frozen=True)
class Visitor:
    ip: str
    session: str
    ip_key: str  # hashed, so raw IPs are never used as dictionary keys
    key: str  # hashed ip + session: scope for all demo state


def _h(text: str) -> str:
    return hashlib.blake2b(text.encode(), digest_size=8).hexdigest()


def visitor(conn: HTTPConnection, settings: Settings) -> Visitor:
    raw = conn.headers.get("x-chaos-session") or conn.query_params.get("session") or ""
    session = raw if _SESSION.fullmatch(raw) else "anon"
    ip = client_ip(conn, settings)
    return Visitor(ip=ip, session=session, ip_key=_h(ip), key=_h(f"{ip}|{session}"))
