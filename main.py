import json
import os
import re
from urllib import error, parse, request

import psycopg
import uvicorn
from fastapi import Body, FastAPI, HTTPException, Query, Request
from psycopg.types.json import Jsonb


DB_CONN_INFO = os.environ["DB_CONN_INFO"]
HERMES_API_BASE_URL = os.environ["HERMES_API_BASE_URL"].rstrip("/")
HERMES_API_KEY = os.environ.get("HERMES_API_KEY", "")
CRONJOB_ID_RE = re.compile(r"^[a-f0-9]{12}$")
PROFILE_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
MAX_BODY_BYTES = 256 * 1024
DEFAULT_CRONJOB_WATCHING = True

app = FastAPI(title="Sandbox Event Service")


def check_cronjob_id(cronjob_id: str) -> None:
    if not CRONJOB_ID_RE.fullmatch(cronjob_id):
        raise HTTPException(status_code=400, detail="invalid cronjob_id")


def check_profile(profile: str) -> None:
    if not PROFILE_RE.fullmatch(profile):
        raise HTTPException(status_code=400, detail="invalid profile")


def hermes_api_relay(
    path: str,
    params: dict | None = None,
    method: str = "GET",
    profile: str = "default",
) -> dict:
    check_profile(profile)
    query = parse.urlencode(params or {})
    url = f"{HERMES_API_BASE_URL}/p/{profile}{path}"
    if query:
        url = f"{url}?{query}"

    req = request.Request(
        url,
        headers={"Authorization": f"Bearer {HERMES_API_KEY}"},
        method=method,
    )
    try:
        with request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise HTTPException(status_code=exc.code, detail=detail)
    except (error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=502, detail=f"Hermes API request failed: {exc}")


def create_tables() -> None:
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS "EventGroupMsg" (
                profile TEXT NOT NULL DEFAULT 'default',
                target_id TEXT NOT NULL,
                target_type TEXT NOT NULL,
                watching BOOLEAN NOT NULL DEFAULT TRUE,
                unread BOOLEAN NOT NULL DEFAULT TRUE,
                last_msg_updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (profile, target_id)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS "EventMsg" (
                id SERIAL PRIMARY KEY,
                profile TEXT NOT NULL DEFAULT 'default',
                target_id TEXT NOT NULL,
                payload JSONB NOT NULL DEFAULT '{}'::jsonb,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                FOREIGN KEY (profile, target_id)
                    REFERENCES "EventGroupMsg"(profile, target_id) ON DELETE CASCADE
            )
            """
        )
        # Supports per-target message listing, retention, and cascade deletes.
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS "idx_EventMsg_target_latest"
            ON "EventMsg" (profile, target_id, created_at DESC, id DESC)
            """
        )


def count_unread_crons_by_profile(conn) -> dict[str, int]:
    rows = conn.execute(
        'SELECT profile, COUNT(*) FROM "EventGroupMsg" '
        "WHERE target_type = 'cronjob' AND unread "
        "GROUP BY profile"
    ).fetchall()
    return dict(rows)


@app.get("/api/v1/crons")
def list_crons(
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    include_paused: bool = Query(False),
    sort_by: str = Query("next_run_at"),
    sort_order: str = Query("asc"),
    profile: str = "default",
):
    response = hermes_api_relay(
        "/api/jobs",
        {"include_disabled": str(include_paused).lower()},
        profile=profile,
    )
    cronjobs = response["jobs"]
    cronjob_ids = [item["id"] for item in cronjobs]
    states = {}
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        unread_by_profile = count_unread_crons_by_profile(conn)
        if cronjob_ids:
            rows = conn.execute(
                """
                SELECT
                    g.target_id,
                    g.watching,
                    g.unread,
                    EXISTS(
                        SELECT 1 FROM "EventMsg" m
                        WHERE m.profile = g.profile AND m.target_id = g.target_id
                    )
                FROM "EventGroupMsg" g
                WHERE g.target_type = 'cronjob'
                  AND g.profile = %s
                  AND g.target_id = ANY(%s)
                """,
                (profile, cronjob_ids),
            ).fetchall()
            states = {row[0]: {"watching": row[1], "unread": row[2], "has_msgs": row[3]} for row in rows}

    for item in cronjobs:
        state = states.get(item["id"], {})
        item["watching"] = state.get("watching", DEFAULT_CRONJOB_WATCHING)
        item["read"] = not state.get("unread", False)
        item["has_msgs"] = state.get("has_msgs", False)
        item["profile"] = profile

    if sort_by in ["name", "next_run_at", "created_at", "state"]:
        reverse = sort_order == "desc"
        def get_sort_key(job):
            if sort_by == "next_run_at":
                return job.get("next_run_at") or ("0" if reverse else "9")
            if sort_by == "name":
                return (not job["read"] if reverse else job["read"], (job.get("name") or job["id"]).lower())
            return str(job.get(sort_by))
        cronjobs.sort(key=get_sort_key, reverse=reverse)

    page = cronjobs[offset : offset + limit]
    return {
        "data": page,
        "limit": limit,
        "offset": offset,
        "total": len(cronjobs),
        "unread_by_profile": unread_by_profile,
        "has_more": offset + limit < len(cronjobs),
    }


@app.get("/api/v1/crons/unread-total")
def get_crons_unread_total():
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        total_unread = sum(count_unread_crons_by_profile(conn).values())
    return {"total_unread": total_unread}


@app.post("/api/v1/crons/{cronjob_id}/watch")
def toggle_watch_cronjob(cronjob_id: str, profile: str = "default"):
    check_cronjob_id(cronjob_id)
    check_profile(profile)

    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        updated = conn.execute(
            """
            UPDATE "EventGroupMsg"
            SET watching = NOT watching
            WHERE profile = %s
              AND target_id = %s
              AND target_type = 'cronjob'
            RETURNING watching
            """,
            (profile, cronjob_id),
        ).fetchone()
        if updated is not None:
            return {"watching": updated[0]}

        row = conn.execute(
            """
            INSERT INTO "EventGroupMsg" (profile, target_id, target_type, watching, unread)
            VALUES (%s, %s, 'cronjob', %s, FALSE)
            RETURNING watching
            """,
            (profile, cronjob_id, not DEFAULT_CRONJOB_WATCHING),
        ).fetchone()
    return {"watching": row[0]}


@app.post("/api/v1/crons/{cronjob_id}/pause")
def pause_cronjob(cronjob_id: str, profile: str = "default"):
    check_cronjob_id(cronjob_id)
    return hermes_api_relay(
        f"/api/jobs/{cronjob_id}/pause", method="POST", profile=profile,
    )


@app.post("/api/v1/crons/{cronjob_id}/resume")
def resume_cronjob(cronjob_id: str, profile: str = "default"):
    check_cronjob_id(cronjob_id)
    return hermes_api_relay(
        f"/api/jobs/{cronjob_id}/resume", method="POST", profile=profile,
    )


@app.delete("/api/v1/crons/{cronjob_id}")
def delete_cronjob(cronjob_id: str, profile: str = "default"):
    check_cronjob_id(cronjob_id)
    result = hermes_api_relay(
        f"/api/jobs/{cronjob_id}", method="DELETE", profile=profile,
    )
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        conn.execute(
            """
            DELETE FROM "EventGroupMsg"
            WHERE profile = %s
              AND target_id = %s
              AND target_type = 'cronjob'
            """,
            (profile, cronjob_id),
        )
    return result


@app.delete("/api/v1/profiles")
def delete_stale_profiles(profiles: list[str] = Body(...)):
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        rows = conn.execute(
            """
            DELETE FROM "EventGroupMsg"
            WHERE NOT (profile = ANY(%s))
            RETURNING target_id
            """,
            (profiles,),
        ).fetchall()
    return {"deleted": len(rows)}


@app.get("/api/v1/crons/{cronjob_id}/msgs")
def list_cron_msgs(
    cronjob_id: str,
    limit: int = Query(3, ge=1, le=200),
    offset: int = Query(0, ge=0),
    profile: str = "default",
):
    check_cronjob_id(cronjob_id)
    check_profile(profile)
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT id, target_id, payload, created_at
            FROM (
                SELECT id, target_id, payload, created_at
                FROM "EventMsg"
                WHERE profile = %s
                  AND target_id = %s
                ORDER BY created_at DESC, id DESC
                LIMIT %s OFFSET %s
            ) latest
            ORDER BY created_at ASC, id ASC
            """,
            (profile, cronjob_id, limit, offset),
        ).fetchall()
    return {
        "data": [
            {
                "id": row[0],
                "target_id": row[1],
                "payload": row[2],
                "created_at": row[3],
            }
            for row in rows
        ],
        "limit": limit,
        "offset": offset,
    }


@app.post("/api/v1/event")
async def ingest_event(request: Request):
    body = await request.body()
    if len(body) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail="request body too large")
    event = json.loads(body)
    ev_type = event["event_type"]
    context = event["context"]

    if ev_type not in ("job:end", "job:thinking"):
        return {"inserted": 0, "errmsg": f"unsupported event_type: {ev_type}"}

    if ev_type == "job:thinking":
        session_id = context.get("session_id", "")
        parts = session_id.split("_")
        if len(parts) < 2:
            return {"inserted": 0, "errmsg": f"invalid session_id format: {session_id}"}
        cronjob_id = parts[1]
    elif ev_type == "job:end":
        cronjob_id = context["job_id"]
    else:
        raise NotImplementedError(f"Unsupported ev_type that bypassed check: {ev_type}")

    profile = event["profile"]
    check_cronjob_id(cronjob_id)
    check_profile(profile)

    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        row = conn.execute(
            """
            SELECT watching
            FROM "EventGroupMsg"
            WHERE profile = %s
              AND target_id = %s
              AND target_type = 'cronjob'
            """,
            (profile, cronjob_id),
        ).fetchone()
        watching = row[0] if row is not None else DEFAULT_CRONJOB_WATCHING
        if not watching:
            # Silently drop event payloads for unwatched cronjobs.
            return {"inserted": 0}

        conn.execute(
            """
            INSERT INTO "EventGroupMsg" (profile, target_id, target_type, unread, last_msg_updated_at)
            VALUES (%s, %s, 'cronjob', TRUE, now())
            ON CONFLICT (profile, target_id) DO UPDATE
            SET target_type = EXCLUDED.target_type,
                unread = TRUE,
                last_msg_updated_at = EXCLUDED.last_msg_updated_at
            """,
            (profile, cronjob_id),
        )
        conn.execute(
            """
            INSERT INTO "EventMsg" (profile, target_id, payload)
            VALUES (%s, %s, %s)
            """,
            (profile, cronjob_id, Jsonb(event)),
        )
        conn.execute(
            """
            DELETE FROM "EventMsg"
            WHERE profile = %s
              AND target_id = %s
              AND id NOT IN (
                SELECT id
                FROM "EventMsg"
                WHERE profile = %s
                  AND target_id = %s
                ORDER BY created_at DESC, id DESC
                LIMIT 3
              )
            """,
            (profile, cronjob_id, profile, cronjob_id),
        )

    return {"inserted": 1}


@app.post("/api/v1/crons/{cronjob_id}/read")
def toggle_cron_read(cronjob_id: str, profile: str = "default"):
    check_cronjob_id(cronjob_id)
    check_profile(profile)

    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        row = conn.execute(
            """
            UPDATE "EventGroupMsg"
            SET unread = NOT unread
            WHERE profile = %s
              AND target_id = %s
            RETURNING target_id, unread
            """,
            (profile, cronjob_id),
        ).fetchone()
        if row is None:
            row = conn.execute(
                """
                INSERT INTO "EventGroupMsg" (profile, target_id, target_type, unread)
                VALUES (%s, %s, 'cronjob', TRUE)
                RETURNING target_id, unread
                """,
                (profile, cronjob_id),
            ).fetchone()
    return {
        "target_id": row[0],
        "unread": row[1],
    }


@app.post("/api/v1/crons/read-all")
def mark_all_crons_read(profile: str = "default"):
    check_profile(profile)
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        rows = conn.execute(
            """
            UPDATE "EventGroupMsg"
            SET unread = FALSE
            WHERE profile = %s
              AND target_type = 'cronjob'
              AND unread
            RETURNING target_id
            """,
            (profile,),
        ).fetchall()
    return {"updated": len(rows), "unread_total": 0}


if __name__ == "__main__":
    create_tables()
    uvicorn.run(app, host="0.0.0.0", port=8000)
