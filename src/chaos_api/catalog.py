"""Read-only SQLite product catalogue queried with bound parameters only."""

from __future__ import annotations

import os
import re
import sqlite3
import tempfile
from typing import Any

PRODUCTS: list[tuple[str, str, int]] = [
    ("Наушники беспроводные", "electronics", 18990),
    ("Power bank 20 000 мАч", "electronics", 12490),
    ("USB-C кабель 1 м", "electronics", 1990),
    ("Клавиатура механическая", "electronics", 32900),
    ("Смарт-часы", "electronics", 45990),
    ("Чай казахстанский, 250 г", "groceries", 1490),
    ("Курт, 200 г", "groceries", 990),
    ("Мёд горный, 500 г", "groceries", 3490),
    ("Баурсаки замороженные, 1 кг", "groceries", 2290),
    ("Кумыс, 1 л", "groceries", 1890),
    ("Худи оверсайз", "clothing", 14990),
    ("Шапка из шерсти", "clothing", 6990),
    ("Кроссовки беговые", "clothing", 39990),
    ("Абай. Слова назидания", "books", 3990),
    ("Чистый код", "books", 9490),
    ("Designing Data-Intensive Applications", "books", 21990),
    ("Термос 1 л", "home", 7490),
    ("Пиала керамическая", "home", 1290),
    ("Настольная лампа", "home", 11990),
    ("Кесе набор, 6 шт", "home", 5990),
    ("Tea infuser", "home", 1590),
    ("Green tea, 100 g", "groceries", 2190),
]

# ORDER BY can't take a bound parameter, so the only way in is this allowlist.
SORTS: dict[str, str] = {
    "name": "name COLLATE NOCASE ASC, id",
    "price_asc": "price_kzt ASC, id",
    "price_desc": "price_kzt DESC, id",
}

_SQLI_HINT = re.compile(r"('|--|;|/\*|\*/|\bunion\b|\bselect\b|\bor\b\s+\S+\s*=|\bdrop\b)", re.I)


def looks_like_sqli(text: str) -> bool:
    """Display hint for the demo only. Safety comes from binding, not from this."""
    return bool(_SQLI_HINT.search(text))


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class Catalog:
    def __init__(self) -> None:
        fd, self.path = tempfile.mkstemp(prefix="catalog-", suffix=".sqlite3")
        os.close(fd)
        with sqlite3.connect(self.path) as db:
            db.execute(
                "CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT NOT NULL,"
                " name_fold TEXT NOT NULL, category TEXT NOT NULL, price_kzt INTEGER NOT NULL)"
            )
            # SQLite's LIKE only folds ASCII case, so a casefolded copy makes "чай" find "Чай".
            db.executemany(
                "INSERT INTO products (name, name_fold, category, price_kzt) VALUES (?, ?, ?, ?)",
                [(name, name.casefold(), category, price) for name, category, price in PRODUCTS],
            )
        # Every query from here on goes through a read-only connection.
        self._db = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, check_same_thread=False)
        self._db.execute("PRAGMA query_only = ON")
        self._db.row_factory = sqlite3.Row

    def build(
        self, q: str, category: str | None, max_price_kzt: int | None, sort: str, limit: int
    ) -> tuple[str, list[Any]]:
        where = ["name_fold LIKE ? ESCAPE '\\'"]
        params: list[Any] = [f"%{_escape_like(q.casefold())}%"]
        if category is not None:
            where.append("category = ?")
            params.append(category)
        if max_price_kzt is not None:
            where.append("price_kzt <= ?")
            params.append(max_price_kzt)
        order = SORTS[sort]  # KeyError is impossible after validation, and fails closed anyway
        sql = (
            "SELECT id, name, category, price_kzt FROM products WHERE "
            + " AND ".join(where)
            + f" ORDER BY {order} LIMIT ?"
        )
        params.append(limit)
        return sql, params

    def search(self, sql: str, params: list[Any]) -> list[dict[str, Any]]:
        return [dict(row) for row in self._db.execute(sql, params).fetchall()]

    def close(self) -> None:
        self._db.close()
        try:
            os.remove(self.path)
        except OSError:
            pass
