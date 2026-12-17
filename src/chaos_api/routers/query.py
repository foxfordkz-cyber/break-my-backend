from __future__ import annotations

import time
from typing import Literal

from fastapi import APIRouter, Request
from pydantic import BaseModel, ConfigDict, Field

from ..catalog import looks_like_sqli
from ..services import add_timing, svc

router = APIRouter(prefix="/chaos", tags=["4 · Validation & injection hardening"])


class ProductQuery(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    q: str = Field(min_length=1, max_length=64, pattern=r"^[^\x00-\x1f\x7f]+$", description="Text to find in the name")
    category: Literal["electronics", "groceries", "clothing", "books", "home"] | None = None
    max_price_kzt: int | None = Field(None, ge=0, le=10_000_000)
    sort: Literal["name", "price_asc", "price_desc"] = "name"
    limit: int = Field(10, ge=1, le=50)


@router.post(
    "/query",
    summary="Search the catalogue with bound parameters only",
    responses={
        400: {"description": "Body is not valid JSON"},
        413: {"description": "Body over 8 KB"},
        415: {"description": "Body is not JSON"},
        422: {"description": "Body fails strict validation"},
    },
)
async def query(request: Request, body: ProductQuery) -> dict:
    catalog = svc(request).catalog
    sql, params = catalog.build(body.q, body.category, body.max_price_kzt, body.sort, body.limit)
    started = time.perf_counter()
    rows = catalog.search(sql, params)
    add_timing(request, "db", (time.perf_counter() - started) * 1000)
    return {
        "rows": rows,
        "count": len(rows),
        "statement": {"sql": sql, "params": params},
        "input_looked_like_sqli": looks_like_sqli(body.q),
    }
