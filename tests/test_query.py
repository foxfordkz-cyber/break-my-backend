import httpx
import pytest

pytestmark = pytest.mark.anyio


async def search(client: httpx.AsyncClient, **body: object) -> httpx.Response:
    return await client.post("/chaos/query", json=body)


async def test_plain_search(client: httpx.AsyncClient) -> None:
    r = await search(client, name="KEYBOARD")
    assert r.status_code == 200
    assert [row["name"] for row in r.json()["rows"]] == ["Mechanical keyboard"]


@pytest.mark.parametrize(
    "attack",
    [
        "' OR 1=1 --",
        "x' UNION SELECT name, sql, 1 FROM sqlite_master --",
        "'; DROP TABLE products; --",
    ],
)
async def test_injection_strings_are_data(client: httpx.AsyncClient, attack: str) -> None:
    r = await search(client, name=attack)
    assert r.status_code == 200
    assert r.json()["rows"] == []
    assert r.json()["params"][0] == attack  # sent as a bound value, not spliced into SQL
    assert attack not in r.json()["sql"]
    assert len((await search(client, name="e")).json()["rows"]) > 0  # table still there


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"name": ""},
        {"name": 123},
        {"name": "a", "limit": 1000},
        {"name": "a", "min_price": -1},
        {"name": "a", "sql": "DROP TABLE products"},
    ],
)
async def test_bad_shape_is_422(client: httpx.AsyncClient, body: dict[str, object]) -> None:
    assert (await client.post("/chaos/query", json=body)).status_code == 422


async def test_contradictory_input_is_400(client: httpx.AsyncClient) -> None:
    r = await search(client, name="a", min_price=500, max_price=100)
    assert r.status_code == 400


SQLITE_MAX = 2**63 - 1


@pytest.mark.parametrize("field", ["min_price", "max_price"])
async def test_prices_too_big_for_sqlite_are_422(client: httpx.AsyncClient, field: str) -> None:
    # Python integers have no upper end, SQLite integers do: this was an OverflowError and a 500.
    prices = {"max_price": SQLITE_MAX, field: SQLITE_MAX + 1}
    r = await search(client, name="lamp", **prices)
    assert r.status_code == 422
    assert r.json()["detail"][0]["loc"] == ["body", field]


async def test_the_biggest_sqlite_price_still_works(client: httpx.AsyncClient) -> None:
    r = await search(client, name="lamp", max_price=SQLITE_MAX)
    assert r.status_code == 200
    assert [row["name"] for row in r.json()["rows"]] == ["Desk lamp"]
