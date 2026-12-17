import sqlite3

import pytest

from chaos_api.catalog import Catalog

pytestmark = pytest.mark.anyio


async def test_normal_search_uses_bound_parameters(client):
    r = await client.post("/chaos/query", json={"q": "чай", "sort": "price_asc"})
    assert r.status_code == 200
    body = r.json()
    assert body["count"] >= 1
    assert all("чай" in row["name"].lower() for row in body["rows"])
    assert body["statement"]["params"][0] == "%чай%"
    assert "?" in body["statement"]["sql"]
    assert body["input_looked_like_sqli"] is False
    assert "db;dur=" in r.headers["Server-Timing"]


async def test_sqli_in_a_value_is_just_text(client):
    r = await client.post("/chaos/query", json={"q": "' OR 1=1 --"})
    assert r.status_code == 200
    body = r.json()
    assert body["rows"] == []
    assert body["input_looked_like_sqli"] is True
    assert body["statement"]["params"][0] == "%' or 1=1 --%"


async def test_union_and_stacked_queries_return_nothing(client):
    for payload in ["x' UNION SELECT name, sql, 1, 1 FROM sqlite_master --", "tea'; DROP TABLE products; --"]:
        r = await client.post("/chaos/query", json={"q": payload})
        assert r.status_code == 200 and r.json()["rows"] == []
    r = await client.post("/chaos/query", json={"q": "a", "limit": 50})
    assert r.json()["count"] > 0  # table still there


async def test_sqli_in_sort_is_rejected_by_the_allowlist(client):
    r = await client.post("/chaos/query", json={"q": "a", "sort": "price; DROP TABLE products"})
    assert r.status_code == 422
    assert r.headers["content-type"].startswith("application/problem+json")
    assert r.json()["errors"][0]["loc"] == ["body", "sort"]


@pytest.mark.parametrize(
    "payload",
    [
        {"q": "a", "limit": "10"},
        {"q": "a", "limit": 1000},
        {"q": "a", "max_price_kzt": -5},
        {"q": "a", "category": "weapons"},
        {"q": "a", "extra": 1},
        {"q": ""},
        {"q": "x" * 65},
        {"q": "line\nbreak"},
        {},
        [],
    ],
)
async def test_bad_payloads_are_422(client, payload):
    r = await client.post("/chaos/query", json=payload)
    assert r.status_code == 422, r.text
    assert "errors" in r.json()


async def test_broken_json_is_400(client):
    r = await client.post("/chaos/query", content=b'{"q": "tea",', headers={"Content-Type": "application/json"})
    assert r.status_code == 400
    assert r.json()["type"].endswith(":malformed-json")


async def test_non_json_body_is_415(client):
    r = await client.post("/chaos/query", content=b"q=tea", headers={"Content-Type": "application/x-www-form-urlencoded"})
    assert r.status_code == 415


async def test_large_body_is_413(client):
    r = await client.post("/chaos/query", json={"q": "a" * 9000})
    assert r.status_code == 413


def test_catalog_connection_is_read_only():
    catalog = Catalog()
    try:
        with pytest.raises(sqlite3.OperationalError):
            catalog._db.execute("DELETE FROM products")
    finally:
        catalog.close()
