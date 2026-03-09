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
    extract_candidates,
    fetch_company_lookup,
    load_env_file,
    normalize_connection_string,
    resolve_company_id,
)


ROOT = Path(__file__).resolve().parent
ENV_FILE = ROOT / ".env"
CSV_FILE = ROOT / "PES Portal Data Master(Hiring Rounds).csv"
TABLE_NAME = "company_hiring_rounds_json"
JSON_COLUMN = "hiring_data"


def ensure_schema(conn: psycopg.Connection) -> None:
    ddl = """
    CREATE TABLE IF NOT EXISTS public.company_hiring_rounds_json (
      hiring_round_id serial NOT NULL,
      company_id integer NOT NULL,
      hiring_data jsonb NOT NULL,
      CONSTRAINT company_hiring_rounds_json_pkey PRIMARY KEY (hiring_round_id),
      CONSTRAINT unique_company_hiring_json UNIQUE (company_id),
      CONSTRAINT fk_company_hiring_json FOREIGN KEY (company_id)
        REFERENCES public.companies (company_id) ON DELETE CASCADE
    ) TABLESPACE pg_default;

    CREATE INDEX IF NOT EXISTS idx_company_hiring_company_id
      ON public.company_hiring_rounds_json USING btree (company_id) TABLESPACE pg_default;

    CREATE INDEX IF NOT EXISTS idx_company_hiring_json_gin
      ON public.company_hiring_rounds_json USING gin (hiring_data) TABLESPACE pg_default;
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
        exact_map, simple_map, id_col, name_cols = fetch_company_lookup(conn)
        print(f"[INFO] companies id column: {id_col}")
        print(f"[INFO] companies name columns used: {', '.join(name_cols)}")

        with conn.cursor() as cur:
            cur.execute("SELECT company_id FROM public.companies")
            valid_company_ids = {row[0] for row in cur.fetchall()}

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

                raw_json = row_clean.get("job_role_json")
                if not raw_json:
                    print(f"[SKIP] line {line_no}: missing job_role_json")
                    skipped += 1
                    continue

                try:
                    payload = json.loads(raw_json)
                except json.JSONDecodeError as exc:
                    print(f"[SKIP] line {line_no}: invalid job_role_json ({exc})")
                    skipped += 1
                    continue

                company_id = parse_int(row_clean.get("company_id"))
                parsed_company_id = company_id
                if company_id not in valid_company_ids:
                    candidates = extract_candidates(
                        payload,
                        row_clean.get("company_name") or row_clean.get("Companies_Alloted") or f"csv_line_{line_no}",
                        ["company_name"],
                    )
                    fallback_name = row_clean.get("Companies_Alloted")
                    if fallback_name:
                        candidates.append(fallback_name)
                    company_id = resolve_company_id(candidates, exact_map, simple_map)

                if company_id is None or company_id not in valid_company_ids:
                    display_name = row_clean.get("company_name") or row_clean.get("Companies_Alloted") or "unknown"
                    print(
                        f"[SKIP] line {line_no}: company not found ({display_name}), "
                        f"parsed_company_id={parsed_company_id}"
                    )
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
