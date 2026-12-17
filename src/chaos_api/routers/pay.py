from __future__ import annotations

import asyncio
import re
import uuid
from typing import Literal

from fastapi import APIRouter, Header, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from ..idempotency import IdempotencyConflict, fingerprint
from ..problems import problem
from ..services import svc, who

router = APIRouter(prefix="/chaos", tags=["3 · Idempotency & race guard"])

_KEY = re.compile(r"^[A-Za-z0-9_-]{8,128}$")


class Payment(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    amount_kzt: int = Field(ge=1, le=10_000_000, description="Whole tenge")
    customer: str = Field(min_length=1, max_length=64)
    note: str | None = Field(None, max_length=140)


@router.post(
    "/pay",
    status_code=201,
    summary="Charge once per Idempotency-Key, however many times you click",
    responses={
        400: {"description": "Idempotency-Key missing or malformed"},
        409: {"description": "Key reused with a different body"},
    },
)
async def pay(
    request: Request,
    payment: Payment,
    idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
    guard: Literal["on", "off"] = Query("on", description="`off` runs the naive check-then-act version"),
) -> JSONResponse:
    s = svc(request)
    visitor = who(request)
    if not idempotency_key:
        return problem(400, "idempotency-key-required", "Send an Idempotency-Key header, e.g. a UUID.", request)
    if not _KEY.fullmatch(idempotency_key):
        return problem(
            400, "idempotency-key-invalid", "Idempotency-Key must be 8-128 chars of A-Z a-z 0-9 _ -.", request
        )

    scoped_key = f"{visitor.key}:{guard}:{idempotency_key}"
    data = payment.model_dump()

    async def charge() -> tuple[int, dict]:
        await asyncio.sleep(s.settings.payment_processing_s)
        ledger = s.ledger(visitor.key)
        ledger.charges += 1
        ledger.total_kzt += payment.amount_kzt
        return 201, {
            "payment": {
                "id": f"pay_{uuid.uuid4().hex[:16]}",
                "status": "captured",
                "idempotency_key": idempotency_key,
                **data,
            }
        }

    runner = s.idempotency.run if guard == "on" else s.idempotency.run_unguarded
    try:
        record, replayed = await runner(scoped_key, fingerprint(data), charge)
    except IdempotencyConflict:
        return problem(
            409,
            "idempotency-key-reused",
            "This Idempotency-Key was already used with a different body. Nothing was charged.",
            request,
            ledger=s.ledger(visitor.key).as_dict(),
        )
    body = {
        **record.body,
        "replayed": replayed,
        "ledger": s.ledger(visitor.key).as_dict(),
        "guard": guard,
    }
    return JSONResponse(
        body,
        status_code=record.status_code,
        headers={"Idempotency-Replayed": "true" if replayed else "false"},
    )


@router.get("/pay/ledger", summary="How many charges really happened for you")
async def ledger(request: Request) -> dict:
    return svc(request).ledger(who(request).key).as_dict()
