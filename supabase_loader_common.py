from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

import psycopg
from psycopg import sql


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            os.environ[key] = value


def normalize_connection_string(conn_str: str) -> str:
    value = conn_str.strip().strip('"').strip("'")
    if not value:
        return value
    if value.startswith("postgres://"):
        value = "postgresql://" + value[len("postgres://") :]

    # If credentials include special characters (e.g. "@") without URL-encoding,
    # libpq can parse the hostname incorrectly. Re-encode user/password safely.
    if not value.startswith("postgresql://"):
        return value

    scheme = "postgresql://"
    rest = value[len(scheme) :]
    query = ""
    if "?" in rest:
        rest, query = rest.split("?", 1)
        query = "?" + query

    path = ""
    if "/" in rest:
        authority, path_part = rest.split("/", 1)
        path = "/" + path_part
    else:
        authority = rest

    if "@" not in authority:
        return value

    userinfo, hostport = authority.rsplit("@", 1)
    if ":" not in userinfo:
        return value

    user, password = userinfo.split(":", 1)
    user_enc = quote(unquote(user), safe="")
    password_enc = quote(unquote(password), safe="")
    return f"{scheme}{user_enc}:{password_enc}@{hostport}{path}{query}"


def _normalize_name(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", text.lower())


def fetch_company_lookup(
    conn: psycopg.Connection,
) -> tuple[dict[str, int], dict[str, int], str, list[str]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = 'companies'
            ORDER BY ordinal_position
            """
        )
        cols = [row[0] for row in cur.fetchall()]

    if not cols:
        raise RuntimeError("public.companies has no columns or table does not exist")

    if "company_id" in cols:
        id_col = "company_id"
    elif "id" in cols:
        id_col = "id"
    else:
        id_candidates = [c for c in cols if c.endswith("_id")]
        id_col = id_candidates[0] if id_candidates else cols[0]

    preferred_name_cols = ["company_name", "name", "company", "companyname", "title"]
    name_cols = [c for c in preferred_name_cols if c in cols]
    if not name_cols:
        name_cols = [c for c in cols if "name" in c.lower() and c != id_col]
    if not name_cols:
        name_cols = [c for c in cols if c != id_col][:1]

    fields = [id_col, *name_cols]
    query = sql.SQL("SELECT {} FROM public.companies").format(
        sql.SQL(", ").join(sql.Identifier(c) for c in fields)
    )

    exact_map: dict[str, int] = {}
    simple_map: dict[str, int] = {}
    with conn.cursor() as cur:
        cur.execute(query)
        for row in cur.fetchall():
            company_id = row[0]
            for raw_name in row[1:]:
                if raw_name is None:
                    continue
                text = str(raw_name).strip()
                if not text:
                    continue
                key = text.lower()
                exact_map.setdefault(key, company_id)
                normalized = _normalize_name(text)
                if normalized:
                    simple_map.setdefault(normalized, company_id)

    return exact_map, simple_map, id_col, name_cols


def extract_candidates(payload: Any, fallback: str | None, keys: list[str]) -> list[str]:
    keyset = {k.lower() for k in keys}
    out: list[str] = []
    seen: set[str] = set()

    def add(candidate: Any) -> None:
        if candidate is None:
            return
        text = str(candidate).strip()
        if not text:
            return
        marker = text.lower()
        if marker in seen:
            return
        seen.add(marker)
        out.append(text)

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            for k, v in node.items():
                if str(k).lower() in keyset:
                    add(v)
                walk(v)
        elif isinstance(node, list):
            for item in node:
                walk(item)
        elif isinstance(node, str):
            maybe_json = node.strip()
            if maybe_json and maybe_json[0] in "{[":
                try:
                    walk(json.loads(maybe_json))
                except Exception:
                    pass

    walk(payload)
    add(fallback)
    return out


def resolve_company_id(
    candidates: list[str], exact_map: dict[str, int], simple_map: dict[str, int]
) -> int | None:
    for name in candidates:
        key = name.strip().lower()
        if not key:
            continue
        found = exact_map.get(key)
        if found is not None:
            return found

        normalized = _normalize_name(name)
        if not normalized:
            continue
        found = simple_map.get(normalized)
        if found is not None:
            return found
    return None
