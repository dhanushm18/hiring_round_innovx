from __future__ import annotations

import csv
import io
import json
import os
import re
from pathlib import Path
from typing import Any

import psycopg

from supabase_loader_common import (
    fetch_company_lookup,
    load_env_file,
    normalize_connection_string,
)


ROOT = Path(__file__).resolve().parent
ENV_FILE = ROOT / ".env"
CSV_FILE = ROOT / "PES Portal Data Master(Innovx ).csv"
TABLE_NAME = "company_innovx_json"
JSON_COLUMN = "innovx_data"


def ensure_schema(conn: psycopg.Connection) -> None:
    ddl = """
    CREATE TABLE IF NOT EXISTS public.company_innovx_json (
      innovx_id serial NOT NULL,
      company_id integer NOT NULL,
      innovx_data jsonb NOT NULL,
      CONSTRAINT company_innovx_json_pkey PRIMARY KEY (innovx_id),
      CONSTRAINT unique_company_innovx_json UNIQUE (company_id),
      CONSTRAINT fk_company_innovx_json FOREIGN KEY (company_id)
        REFERENCES public.companies (company_id) ON DELETE CASCADE
    ) TABLESPACE pg_default;
    """
    with conn.cursor() as cur:
        cur.execute(ddl)


def upsert_payload(conn: psycopg.Connection, company_id: int, payload: object) -> None:
    query = f"""
    INSERT INTO public.{TABLE_NAME} (company_id, {JSON_COLUMN})
    VALUES (%s, %s::jsonb)
    ON CONFLICT (company_id)
    DO UPDATE SET {JSON_COLUMN} = EXCLUDED.{JSON_COLUMN}
    """
    with conn.cursor() as cur:
        cur.execute(query, (company_id, json.dumps(payload, ensure_ascii=False)))


def parse_int(value: Any) -> int | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        try:
            f = float(text)
            if f.is_integer():
                return int(f)
        except ValueError:
            pass
        match = re.search(r"\d+", text)
        if match:
            return int(match.group(0))
        return None


def clean_row(row: dict[str, str]) -> dict[str, str]:
    return {k: v.strip() for k, v in row.items() if k and v and v.strip()}


def main() -> None:
    load_env_file(ENV_FILE)
    conn_str = os.getenv("CONNECTION_STRING")
    if not conn_str:
        raise RuntimeError("Missing CONNECTION_STRING in environment/.env")
    conn_str = normalize_connection_string(conn_str)

    if not CSV_FILE.exists():
        raise RuntimeError(f"CSV file not found: {CSV_FILE}")

    upserted = 0
    skipped = 0

    with psycopg.connect(conn_str) as conn:
        ensure_schema(conn)
        _, _, id_col, name_cols = fetch_company_lookup(conn)
        print(f"[INFO] companies id column: {id_col}")
        print(f"[INFO] companies name columns used: {', '.join(name_cols)}")

        with conn.cursor() as cur:
            cur.execute("SELECT company_id FROM public.companies")
            valid_company_ids = {row[0] for row in cur.fetchall()}
            cur.execute("SELECT innovx_id, company_id FROM public.company_innovx_json")
            innovx_to_company = {row[0]: row[1] for row in cur.fetchall()}

        raw_text = CSV_FILE.read_text(encoding="utf-8-sig")
        lines = raw_text.splitlines(keepends=True)
        while lines and not lines[0].strip():
            lines.pop(0)

        if not lines:
            raise RuntimeError(f"CSV file is empty: {CSV_FILE}")

        with io.StringIO("".join(lines)) as f:
            reader = csv.DictReader(f)
            for line_no, row in enumerate(reader, start=2):
                row_clean = clean_row(row)
                if not row_clean:
                    continue

                payload: object
                raw_json = row_clean.get("innovx_data")
                if raw_json:
                    try:
                        payload = json.loads(raw_json)
                    except json.JSONDecodeError as exc:
                        print(f"[SKIP] line {line_no}: invalid innovx_data JSON ({exc})")
                        skipped += 1
                        continue
                else:
                    print(f"[SKIP] line {line_no}: missing innovx_data JSON")
                    skipped += 1
                    continue

                company_id = None
                parsed_id_candidates: list[int] = []
                for key in ("company_id", "companyid"):
                    candidate = parse_int(row_clean.get(key))
                    if candidate is not None:
                        parsed_id_candidates.append(candidate)
                    if candidate in valid_company_ids:
                        company_id = candidate
                        break

                if company_id is None:
                    csv_innovx_id = parse_int(row_clean.get("innovx_id"))
                    mapped_company_id = innovx_to_company.get(csv_innovx_id) if csv_innovx_id is not None else None
                    if mapped_company_id in valid_company_ids:
                        company_id = mapped_company_id

                if company_id is None:
                    print(
                        f"[SKIP] line {line_no}: no valid company_id "
                        f"(parsed={parsed_id_candidates}, innovx_id={row_clean.get('innovx_id')})"
                    )
                    skipped += 1
                    continue

                if company_id not in valid_company_ids:
                    print(f"[SKIP] line {line_no}: company_id {company_id} not found in public.companies")
                    skipped += 1
                    continue

                try:
                    upsert_payload(conn, company_id, payload)
                    upserted += 1
                    print(f"[UPSERT] line {line_no} -> company_id={company_id}")
                except Exception as exc:
                    print(f"[FAIL] line {line_no}: company_id={company_id}, error={exc}")
                    skipped += 1

        conn.commit()

    print("\nDone")
    print(f"Upserted: {upserted}")
    print(f"Skipped: {skipped}")


if __name__ == "__main__":
    main()
