import json
import os
import re
from urllib import error, parse, request

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request
from psycopg.types.json import Jsonb


DB_CONN_INFO = os.environ["DB_CONN_INFO"]
HERMES_API_BASE_URL = os.environ["HERMES_API_BASE_URL"].rstrip("/")
HERMES_API_KEY = os.environ.get("HERMES_API_KEY", "")
SANDBOX_MGR_API_BASE_URL = os.environ.get(
    "SANDBOX_MGR_API_BASE_URL", "http://sandbox_mgr:8000"
).rstrip("/")
CRONJOB_ID_RE = re.compile(r"^[a-f0-9]{12}$")
PROFILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
MAX_BODY_BYTES = 256 * 1024
DEFAULT_CRONJOB_WATCHING = True
TARGET_TYPE = "cronjob"

app = FastAPI(title="Sandbox Event Service")


def check_cronjob_id(cronjob_id: str) -> None:
    if not CRONJOB_ID_RE.fullmatch(cronjob_id):
        raise HTTPException(status_code=400, detail="invalid cronjob_id")


def check_profile(profile: str) -> None:
    if not isinstance(profile, str) or not PROFILE_RE.fullmatch(profile):
        raise HTTPException(status_code=400, detail="invalid profile")


def json_api_relay(
    base_url: str,
    path: str,
    params: dict | None = None,
    method: str = "GET",
    headers: dict | None = None,
) -> dict:
    query = parse.urlencode(params or {})
    url = f"{base_url}{path}"
    if query:
        url = f"{url}?{query}"
    req = request.Request(url, headers=headers or {}, method=method)
    try:
        with request.urlopen(req, timeout=10) as resp:
            body = resp.read()
            return json.loads(body.decode("utf-8")) if body else {}
    except error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise HTTPException(status_code=exc.code, detail=detail)
    except (error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=502, detail=f"upstream API request failed: {exc}")


def hermes_api_relay(path: str, params: dict | None = None, method: str = "GET") -> dict:
    return json_api_relay(
        HERMES_API_BASE_URL,
        path,
        params=params,
        method=method,
        headers={"Authorization": f"Bearer {HERMES_API_KEY}"},
    )


def list_profiles() -> list[dict]:
    response = json_api_relay(SANDBOX_MGR_API_BASE_URL, "/api/v1/agents")
    agents = response.get("agents")
    if not isinstance(agents, list):
        raise HTTPException(status_code=502, detail="invalid sandbox_mgr agents response")
    profiles = []
    seen = set()
    for agent in agents:
        if not isinstance(agent, dict) or not isinstance(agent.get("id"), str):
            raise HTTPException(status_code=502, detail="invalid sandbox_mgr agent")
        profile = agent["id"]
        check_profile(profile)
        if profile in seen:
            continue
        seen.add(profile)
        profiles.append(agent)
    return profiles


def require_profile(profile: str) -> dict:
    check_profile(profile)
    for item in list_profiles():
        if item["id"] == profile:
            return item
    raise HTTPException(status_code=404, detail="profile not found")


def hermes_jobs_path(profile: str, suffix: str = "") -> str:
    check_profile(profile)
    prefix = "" if profile == "default" else f"/p/{parse.quote(profile, safe='')}"
    return f"{prefix}/api/jobs{suffix}"


def create_tables() -> None:
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS "EventGroupMsg" (
                profile TEXT NOT NULL,
                target_type TEXT NOT NULL,
                target_id TEXT NOT NULL,
                watching BOOLEAN NOT NULL DEFAULT TRUE,
                unread BOOLEAN NOT NULL DEFAULT TRUE,
                last_msg_updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (profile, target_type, target_id)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS "EventMsg" (
                id SERIAL PRIMARY KEY,
                profile TEXT NOT NULL,
                target_type TEXT NOT NULL,
                target_id TEXT NOT NULL,
                payload JSONB NOT NULL DEFAULT '{}'::jsonb,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                FOREIGN KEY (profile, target_type, target_id)
                    REFERENCES "EventGroupMsg"(profile, target_type, target_id)
                    ON DELETE CASCADE
            )
            """
        )


def load_cron_states(identities: list[tuple[str, str]]) -> tuple[dict, int]:
    if not identities:
        return {}, 0
    profiles = [profile for profile, _ in identities]
    cronjob_ids = [cronjob_id for _, cronjob_id in identities]
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT g.profile, g.target_id, g.watching, g.unread,
                   EXISTS(
                       SELECT 1 FROM "EventMsg" m
                       WHERE m.profile = g.profile
                         AND m.target_type = g.target_type
                         AND m.target_id = g.target_id
                   )
            FROM "EventGroupMsg" g
            WHERE g.target_type = 'cronjob'
              AND (g.profile, g.target_id) IN (
                  SELECT * FROM unnest(%s::text[], %s::text[])
              )
            """,
            (profiles, cronjob_ids),
        ).fetchall()
    states = {
        (row[0], row[1]): {"watching": row[2], "unread": row[3], "has_msgs": row[4]}
        for row in rows
    }
    return states, sum(1 for row in rows if row[3])


def collect_crons(include_paused: bool) -> tuple[list[dict], dict]:
    cronjobs = []
    profile_errors = {}
    for profile_info in list_profiles():
        profile = profile_info["id"]
        try:
            response = hermes_api_relay(
                hermes_jobs_path(profile),
                {"include_disabled": str(include_paused).lower()},
            )
            jobs = response.get("jobs")
            if not isinstance(jobs, list):
                raise HTTPException(status_code=502, detail="invalid Hermes jobs response")
            for source_job in jobs:
                job = dict(source_job)
                job["profile"] = profile
                job["profile_display_name"] = profile_info.get("display_name") or profile
                job["key"] = f"{profile}:{job['id']}"
                cronjobs.append(job)
        except HTTPException as exc:
            profile_errors[profile] = {"status_code": exc.status_code, "detail": exc.detail}
    return cronjobs, profile_errors


def decorate_cron_states(cronjobs: list[dict]) -> int:
    identities = [(item["profile"], item["id"]) for item in cronjobs]
    states, total_unread = load_cron_states(identities)
    for item in cronjobs:
        state = states.get((item["profile"], item["id"]), {})
        item["watching"] = state.get("watching", DEFAULT_CRONJOB_WATCHING)
        item["read"] = not state.get("unread", False)
        item["has_msgs"] = state.get("has_msgs", False)
    return total_unread


@app.get("/api/v1/crons")
def list_crons(
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    include_paused: bool = Query(False),
    sort_by: str = Query("next_run_at"),
    sort_order: str = Query("asc"),
):
    cronjobs, profile_errors = collect_crons(include_paused)
    total_unread = decorate_cron_states(cronjobs)
    if sort_by in {"name", "next_run_at", "created_at", "state"}:
        reverse = sort_order == "desc"

        def get_sort_key(job):
            if sort_by == "next_run_at":
                return job.get("next_run_at") or ("0" if reverse else "9")
            if sort_by == "name":
                return (
                    not job["read"] if reverse else job["read"],
                    (job.get("name") or job["id"]).lower(),
                )
            return str(job.get(sort_by))

        cronjobs.sort(key=get_sort_key, reverse=reverse)
    page = cronjobs[offset : offset + limit]
    return {
        "data": page,
        "limit": limit,
        "offset": offset,
        "total": len(cronjobs),
        "total_unread": total_unread,
        "has_more": offset + limit < len(cronjobs),
        "profile_errors": profile_errors,
    }


@app.get("/api/v1/crons/unread-total")
def get_crons_unread_total(include_paused: bool = Query(True)):
    cronjobs, profile_errors = collect_crons(include_paused)
    total_unread = decorate_cron_states(cronjobs)
    return {"total_unread": total_unread, "profile_errors": profile_errors}


@app.post("/api/v1/profiles/{profile}/crons/{cronjob_id}/watch")
def toggle_watch_cronjob(profile: str, cronjob_id: str):
    require_profile(profile)
    check_cronjob_id(cronjob_id)
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        updated = conn.execute(
            """
            UPDATE "EventGroupMsg" SET watching = NOT watching
            WHERE profile = %s AND target_type = 'cronjob' AND target_id = %s
            RETURNING watching
            """,
            (profile, cronjob_id),
        ).fetchone()
        if updated is not None:
            return {"profile": profile, "watching": updated[0]}
        row = conn.execute(
            """
            INSERT INTO "EventGroupMsg" (profile, target_type, target_id, watching, unread)
            VALUES (%s, 'cronjob', %s, %s, FALSE)
            RETURNING watching
            """,
            (profile, cronjob_id, not DEFAULT_CRONJOB_WATCHING),
        ).fetchone()
    return {"profile": profile, "watching": row[0]}


def relay_cron_mutation(profile: str, cronjob_id: str, action: str, method: str = "POST"):
    require_profile(profile)
    check_cronjob_id(cronjob_id)
    return hermes_api_relay(
        hermes_jobs_path(profile, f"/{cronjob_id}/{action}"), method=method
    )


@app.post("/api/v1/profiles/{profile}/crons/{cronjob_id}/pause")
def pause_cronjob(profile: str, cronjob_id: str):
    return relay_cron_mutation(profile, cronjob_id, "pause")


@app.post("/api/v1/profiles/{profile}/crons/{cronjob_id}/resume")
def resume_cronjob(profile: str, cronjob_id: str):
    return relay_cron_mutation(profile, cronjob_id, "resume")


@app.post("/api/v1/profiles/{profile}/crons/{cronjob_id}/run")
def run_cronjob(profile: str, cronjob_id: str):
    return relay_cron_mutation(profile, cronjob_id, "run")


@app.delete("/api/v1/profiles/{profile}/crons/{cronjob_id}/delete")
def delete_cronjob(profile: str, cronjob_id: str):
    require_profile(profile)
    check_cronjob_id(cronjob_id)
    result = hermes_api_relay(
        hermes_jobs_path(profile, f"/{cronjob_id}"), method="DELETE"
    )
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        conn.execute(
            """
            DELETE FROM "EventGroupMsg"
            WHERE profile = %s AND target_type = 'cronjob' AND target_id = %s
            """,
            (profile, cronjob_id),
        )
    return result


@app.get("/api/v1/profiles/{profile}/crons/{cronjob_id}/msgs")
def list_cron_msgs(
    profile: str,
    cronjob_id: str,
    limit: int = Query(3, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    require_profile(profile)
    check_cronjob_id(cronjob_id)
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT id, profile, target_id, payload, created_at
            FROM (
                SELECT id, profile, target_id, payload, created_at
                FROM "EventMsg"
                WHERE profile = %s AND target_type = 'cronjob' AND target_id = %s
                ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s
            ) latest
            ORDER BY created_at ASC, id ASC
            """,
            (profile, cronjob_id, limit, offset),
        ).fetchall()
    return {
        "data": [
            {
                "id": row[0],
                "profile": row[1],
                "target_id": row[2],
                "payload": row[3],
                "created_at": row[4],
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
    try:
        event = json.loads(body)
        ev_type = event["event_type"]
        context = event["context"]
        profile = event["profile"]
    except (json.JSONDecodeError, KeyError, TypeError):
        raise HTTPException(status_code=400, detail="invalid event payload")
    check_profile(profile)
    if ev_type not in ("job:end", "job:thinking"):
        return {"inserted": 0, "errmsg": f"unsupported event_type: {ev_type}"}
    if ev_type == "job:thinking":
        session_id = context.get("session_id", "")
        parts = session_id.split("_")
        if len(parts) < 2:
            return {"inserted": 0, "errmsg": f"invalid session_id format: {session_id}"}
        cronjob_id = parts[1]
    else:
        cronjob_id = context["job_id"]
    check_cronjob_id(cronjob_id)
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        row = conn.execute(
            """
            SELECT watching FROM "EventGroupMsg"
            WHERE profile = %s AND target_type = 'cronjob' AND target_id = %s
            """,
            (profile, cronjob_id),
        ).fetchone()
        watching = row[0] if row is not None else DEFAULT_CRONJOB_WATCHING
        if not watching:
            return {"inserted": 0}
        conn.execute(
            """
            INSERT INTO "EventGroupMsg"
                (profile, target_type, target_id, unread, last_msg_updated_at)
            VALUES (%s, 'cronjob', %s, TRUE, now())
            ON CONFLICT (profile, target_type, target_id) DO UPDATE
            SET unread = TRUE, last_msg_updated_at = EXCLUDED.last_msg_updated_at
            """,
            (profile, cronjob_id),
        )
        conn.execute(
            """
            INSERT INTO "EventMsg" (profile, target_type, target_id, payload)
            VALUES (%s, 'cronjob', %s, %s)
            """,
            (profile, cronjob_id, Jsonb(event)),
        )
        conn.execute(
            """
            DELETE FROM "EventMsg"
            WHERE profile = %s AND target_type = 'cronjob' AND target_id = %s
              AND id NOT IN (
                  SELECT id FROM "EventMsg"
                  WHERE profile = %s AND target_type = 'cronjob' AND target_id = %s
                  ORDER BY created_at DESC, id DESC LIMIT 3
              )
            """,
            (profile, cronjob_id, profile, cronjob_id),
        )
    return {"inserted": 1}


@app.post("/api/v1/profiles/{profile}/crons/{cronjob_id}/read")
def toggle_cron_read(profile: str, cronjob_id: str):
    require_profile(profile)
    check_cronjob_id(cronjob_id)
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        row = conn.execute(
            """
            UPDATE "EventGroupMsg" SET unread = NOT unread
            WHERE profile = %s AND target_type = 'cronjob' AND target_id = %s
            RETURNING target_id, unread
            """,
            (profile, cronjob_id),
        ).fetchone()
        if row is None:
            row = conn.execute(
                """
                INSERT INTO "EventGroupMsg" (profile, target_type, target_id, unread)
                VALUES (%s, 'cronjob', %s, TRUE)
                RETURNING target_id, unread
                """,
                (profile, cronjob_id),
            ).fetchone()
    return {"profile": profile, "target_id": row[0], "unread": row[1]}


@app.post("/api/v1/profiles/{profile}/crons/read-all")
def mark_profile_crons_read(profile: str):
    require_profile(profile)
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        rows = conn.execute(
            """
            UPDATE "EventGroupMsg" SET unread = FALSE
            WHERE profile = %s AND target_type = 'cronjob' AND unread
            RETURNING target_id
            """,
            (profile,),
        ).fetchall()
    return {"profile": profile, "updated": len(rows), "unread_total": 0}


@app.post("/api/v1/crons/read-all")
def mark_all_crons_read():
    with psycopg.connect(DB_CONN_INFO, autocommit=True) as conn:
        rows = conn.execute(
            """
            UPDATE "EventGroupMsg" SET unread = FALSE
            WHERE target_type = 'cronjob' AND unread
            RETURNING target_id
            """
        ).fetchall()
    return {"updated": len(rows), "unread_total": 0}


if __name__ == "__main__":
    create_tables()
    uvicorn.run(app, host="0.0.0.0", port=8000)
