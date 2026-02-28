from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List
from uuid import uuid4
import json
import os

from celery import chain, chord, group
from celery.result import AsyncResult
from celery.result import GroupResult
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from redis import Redis
from redis.exceptions import RedisError

from celery_app import app as celery_app
from celery_app import (
    aggregate_user_results,
    backup_database,
    download_data,
    generate_report,
    parse_data,
    process_image,
    process_user_data,
    save_to_db,
    send_email,
    sync_external_data,
    system_health_check,
)


def now_ts() -> float:
    return datetime.now(tz=timezone.utc).timestamp()


def now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def serialize_result(value: Any) -> Any:
    try:
        json.dumps(value)
        return value
    except TypeError:
        return str(value)


def make_redis_client() -> Redis:
    redis_url = os.getenv("REDIS_META_URL", "redis://localhost:6379/2")
    return Redis.from_url(redis_url, decode_responses=True)


redis_client = make_redis_client()

TASK_RECORD_KEY = "ui:task:"
TASK_INDEX_KEY = "ui:tasks:index"
WORKFLOW_RECORD_KEY = "ui:workflow:"
WORKFLOW_INDEX_KEY = "ui:workflows:index"


def task_key(task_id: str) -> str:
    return f"{TASK_RECORD_KEY}{task_id}"


def workflow_key(workflow_id: str) -> str:
    return f"{WORKFLOW_RECORD_KEY}{workflow_id}"


def redis_set_json(key: str, data: Dict[str, Any]) -> None:
    redis_client.set(key, json.dumps(data, ensure_ascii=False))


def redis_get_json(key: str) -> Dict[str, Any] | None:
    raw = redis_client.get(key)
    if not raw:
        return None
    return json.loads(raw)


def save_task_record(record: Dict[str, Any]) -> None:
    redis_set_json(task_key(record["id"]), record)
    redis_client.zadd(TASK_INDEX_KEY, {record["id"]: record["created_ts"]})


def save_workflow_record(record: Dict[str, Any]) -> None:
    redis_set_json(workflow_key(record["workflow_id"]), record)
    redis_client.zadd(WORKFLOW_INDEX_KEY, {record["workflow_id"]: record["created_ts"]})


def get_task_record(task_id: str) -> Dict[str, Any] | None:
    return redis_get_json(task_key(task_id))


def get_workflow_record(workflow_id: str) -> Dict[str, Any] | None:
    return redis_get_json(workflow_key(workflow_id))


def recent_task_ids(limit: int = 200) -> List[str]:
    return [
        str(v) for v in redis_client.zrevrange(TASK_INDEX_KEY, 0, max(limit - 1, 0))
    ]


def recent_workflow_ids(limit: int = 100) -> List[str]:
    return [
        str(v) for v in redis_client.zrevrange(WORKFLOW_INDEX_KEY, 0, max(limit - 1, 0))
    ]


def get_task_status(task_id: str) -> Dict[str, Any]:
    res = AsyncResult(task_id, app=celery_app)
    info: Dict[str, Any] = {
        "id": task_id,
        "state": res.state,
    }
    try:
        if res.successful():
            info["result"] = serialize_result(res.result)
        elif res.failed():
            info["result"] = str(res.result)
    except Exception:
        info["result"] = None
    return info


def refresh_task_record(task_id: str) -> Dict[str, Any]:
    record = get_task_record(task_id)
    status = get_task_status(task_id)

    if not record:
        return {
            "id": task_id,
            "task_name": "unknown",
            "kind": "unknown",
            "created_at": None,
            "created_ts": 0.0,
            "state": status["state"],
            "result": status.get("result"),
        }

    record["state"] = status["state"]
    if "result" in status:
        record["result"] = status["result"]
    if record["state"] in {"SUCCESS", "FAILURE", "REVOKED"} and not record.get(
        "finished_at"
    ):
        record["finished_at"] = now_iso()

    save_task_record(record)
    return record


def compute_workflow_state(task_ids: List[str]) -> str:
    if not task_ids:
        return "PENDING"
    states = [AsyncResult(tid, app=celery_app).state for tid in task_ids]
    if any(state == "FAILURE" for state in states):
        return "FAILURE"
    if any(state == "REVOKED" for state in states):
        return "REVOKED"
    if all(state == "SUCCESS" for state in states):
        return "SUCCESS"
    if any(state in {"STARTED", "RETRY"} for state in states):
        return "RUNNING"
    return "PENDING"


def refresh_workflow_record(workflow_id: str) -> Dict[str, Any] | None:
    record = get_workflow_record(workflow_id)
    if not record:
        return None
    record["state"] = compute_workflow_state(record.get("task_ids", []))
    if record["state"] in {"SUCCESS", "FAILURE", "REVOKED"} and not record.get(
        "finished_at"
    ):
        record["finished_at"] = now_iso()
    save_workflow_record(record)
    return record


def build_single_task_record(
    task_id: str,
    task_name: str,
    args: List[Any],
    kwargs: Dict[str, Any],
    state: str,
    extra: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    record = {
        "id": task_id,
        "kind": "single",
        "task_name": task_name,
        "args": args,
        "kwargs": kwargs,
        "created_at": now_iso(),
        "created_ts": now_ts(),
        "state": state,
        "result": None,
    }
    if extra:
        record.update(extra)
    return record


def build_workflow_record(
    workflow_name: str,
    params: Dict[str, Any],
    task_ids: List[str],
) -> Dict[str, Any]:
    return {
        "workflow_id": str(uuid4()),
        "workflow_name": workflow_name,
        "params": params,
        "task_ids": task_ids,
        "created_at": now_iso(),
        "created_ts": now_ts(),
        "state": compute_workflow_state(task_ids),
        "finished_at": None,
    }


TASK_MAP = {
    "send_email": send_email,
    "process_image": process_image,
    "generate_report": generate_report,
    "download_data": download_data,
    "parse_data": parse_data,
    "save_to_db": save_to_db,
    "process_user_data": process_user_data,
    "backup_database": backup_database,
    "sync_external_data": sync_external_data,
    "system_health_check": system_health_check,
}

WORKFLOW_PRESETS = {
    "pipeline_chain": {
        "description": "下载 -> 解析 -> 入库",
        "params_schema": {"url": "string"},
    },
    "batch_group": {
        "description": "并行处理用户数据",
        "params_schema": {"user_ids": "number[]"},
    },
    "batch_chord": {
        "description": "并行处理用户数据并汇总",
        "params_schema": {"user_ids": "number[]"},
    },
}


def launch_workflow(workflow_name: str, params: Dict[str, Any]) -> Dict[str, Any]:
    task_ids: List[str] = []

    if workflow_name == "pipeline_chain":
        url = str(params.get("url") or "http://api.example.com/data")
        sig = chain(download_data.s(url), parse_data.s(), save_to_db.s())
        result = sig.apply_async()
        current: AsyncResult | None = result
        while current is not None:
            task_ids.append(current.id)
            current = current.parent
    elif workflow_name == "batch_group":
        user_ids = params.get("user_ids") or [1, 2, 3, 4, 5]
        if not isinstance(user_ids, list) or not user_ids:
            raise HTTPException(
                status_code=400, detail="user_ids must be a non-empty list"
            )
        header = group(process_user_data.s(int(uid)) for uid in user_ids)
        group_result = header.apply_async()
        task_ids = [res.id for res in group_result.results]
    elif workflow_name == "batch_chord":
        user_ids = params.get("user_ids") or [1, 2, 3, 4, 5]
        if not isinstance(user_ids, list) or not user_ids:
            raise HTTPException(
                status_code=400, detail="user_ids must be a non-empty list"
            )
        header = group(process_user_data.s(int(uid)) for uid in user_ids)
        callback = aggregate_user_results.s()
        final_result = chord(header)(callback)
        task_ids.append(final_result.id)
        parent = final_result.parent
        if isinstance(parent, GroupResult):
            task_ids.extend(res.id for res in parent.results)
    else:
        raise HTTPException(
            status_code=400, detail=f"unknown workflow: {workflow_name}"
        )

    workflow_record = build_workflow_record(
        workflow_name=workflow_name, params=params, task_ids=task_ids
    )
    save_workflow_record(workflow_record)

    for task_id in task_ids:
        if not get_task_record(task_id):
            task_record = {
                "id": task_id,
                "kind": "workflow",
                "task_name": "workflow_step",
                "workflow_id": workflow_record["workflow_id"],
                "workflow_name": workflow_name,
                "args": [],
                "kwargs": {},
                "created_at": workflow_record["created_at"],
                "created_ts": workflow_record["created_ts"],
                "state": AsyncResult(task_id, app=celery_app).state,
                "result": None,
            }
            save_task_record(task_record)

    return workflow_record


app = FastAPI(title="Celery Orchestration UI")
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    task_ids = recent_task_ids(limit=120)
    tasks = [refresh_task_record(tid) for tid in task_ids]

    workflow_ids = recent_workflow_ids(limit=80)
    workflows = [refresh_workflow_record(wid) for wid in workflow_ids]
    workflows = [w for w in workflows if w is not None]

    return templates.TemplateResponse(
        "index.html",
        {
            "request": request,
            "task_names": list(TASK_MAP.keys()),
            "workflow_names": list(WORKFLOW_PRESETS.keys()),
            "workflow_presets": WORKFLOW_PRESETS,
            "tasks": tasks,
            "workflows": workflows,
        },
    )


@app.get("/api/workflow-presets", response_class=JSONResponse)
async def workflow_presets():
    return {"workflow_presets": WORKFLOW_PRESETS}


@app.post("/api/tasks", response_class=JSONResponse)
async def create_task(payload: Dict[str, Any]):
    task_name = payload.get("task")
    if not task_name:
        raise HTTPException(status_code=400, detail="missing task")
    if task_name not in TASK_MAP:
        raise HTTPException(status_code=400, detail=f"unknown task: {task_name}")

    args = payload.get("args", []) or []
    kwargs = payload.get("kwargs", {}) or {}

    task_callable = TASK_MAP[task_name]
    async_result = task_callable.apply_async(args=args, kwargs=kwargs)

    task_record = build_single_task_record(
        task_id=async_result.id,
        task_name=task_name,
        args=args,
        kwargs=kwargs,
        state=async_result.state,
    )
    save_task_record(task_record)

    return {"task_id": async_result.id, "state": async_result.state}


@app.post("/api/workflows", response_class=JSONResponse)
async def create_workflow(payload: Dict[str, Any]):
    workflow_name = payload.get("workflow")
    if not workflow_name:
        raise HTTPException(status_code=400, detail="missing workflow")
    if workflow_name not in WORKFLOW_PRESETS:
        raise HTTPException(
            status_code=400, detail=f"unknown workflow: {workflow_name}"
        )

    params = payload.get("params", {}) or {}
    workflow_record = launch_workflow(workflow_name=workflow_name, params=params)
    return {
        "workflow_id": workflow_record["workflow_id"],
        "state": workflow_record["state"],
        "task_ids": workflow_record["task_ids"],
    }


@app.get("/api/tasks", response_class=JSONResponse)
async def list_tasks(limit: int = 120):
    ids = recent_task_ids(limit=limit)
    tasks = [refresh_task_record(task_id) for task_id in ids]
    return {"tasks": tasks}


@app.get("/api/tasks/{task_id}", response_class=JSONResponse)
async def get_task(task_id: str):
    return refresh_task_record(task_id)


@app.post("/api/tasks/{task_id}/revoke", response_class=JSONResponse)
async def revoke_task(task_id: str, payload: Dict[str, Any] | None = None):
    terminate = bool((payload or {}).get("terminate", False))
    result = AsyncResult(task_id, app=celery_app)
    result.revoke(terminate=terminate)

    record = get_task_record(task_id)
    if record:
        record["state"] = "REVOKED"
        record["management"] = {
            "action": "revoke",
            "terminate": terminate,
            "at": now_iso(),
        }
        save_task_record(record)

    return {"ok": True, "task_id": task_id, "terminate": terminate}


@app.post("/api/tasks/{task_id}/retry", response_class=JSONResponse)
async def retry_task(task_id: str):
    record = get_task_record(task_id)
    if not record:
        raise HTTPException(status_code=404, detail="task metadata not found in Redis")

    task_name = record.get("task_name")
    if task_name not in TASK_MAP:
        raise HTTPException(status_code=400, detail=f"task not retryable: {task_name}")

    args = record.get("args", [])
    kwargs = record.get("kwargs", {})
    new_result = TASK_MAP[task_name].apply_async(args=args, kwargs=kwargs)

    new_record = build_single_task_record(
        task_id=new_result.id,
        task_name=task_name,
        args=args,
        kwargs=kwargs,
        state=new_result.state,
        extra={"retried_from": task_id},
    )
    save_task_record(new_record)

    return {"ok": True, "old_task_id": task_id, "new_task_id": new_result.id}


@app.get("/api/workflows", response_class=JSONResponse)
async def list_workflows(limit: int = 80):
    ids = recent_workflow_ids(limit=limit)
    workflows = [refresh_workflow_record(workflow_id) for workflow_id in ids]
    workflows = [w for w in workflows if w is not None]
    return {"workflows": workflows}


@app.get("/api/workflows/{workflow_id}", response_class=JSONResponse)
async def get_workflow(workflow_id: str):
    workflow = refresh_workflow_record(workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail="workflow not found")
    return workflow


@app.post("/api/workflows/{workflow_id}/revoke", response_class=JSONResponse)
async def revoke_workflow(workflow_id: str):
    workflow = get_workflow_record(workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail="workflow not found")

    task_ids = workflow.get("task_ids", [])
    for task_id in task_ids:
        AsyncResult(task_id, app=celery_app).revoke(terminate=False)

    workflow["state"] = "REVOKED"
    workflow["management"] = {
        "action": "revoke_workflow",
        "at": now_iso(),
    }
    save_workflow_record(workflow)
    return {"ok": True, "workflow_id": workflow_id, "revoked_task_count": len(task_ids)}


@app.post("/api/workflows/{workflow_id}/retry", response_class=JSONResponse)
async def retry_workflow(workflow_id: str):
    workflow = get_workflow_record(workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail="workflow not found")

    workflow_name = workflow.get("workflow_name")
    if workflow_name not in WORKFLOW_PRESETS:
        raise HTTPException(status_code=400, detail="workflow preset not retryable")

    params = workflow.get("params", {})
    new_workflow = launch_workflow(workflow_name=workflow_name, params=params)
    new_workflow["retried_from"] = workflow_id
    save_workflow_record(new_workflow)

    return {
        "ok": True,
        "old_workflow_id": workflow_id,
        "new_workflow_id": new_workflow["workflow_id"],
        "task_ids": new_workflow["task_ids"],
    }


@app.get("/api/dashboard", response_class=JSONResponse)
async def dashboard(limit: int = 300):
    task_ids = recent_task_ids(limit=limit)
    states = {
        "PENDING": 0,
        "RUNNING": 0,
        "SUCCESS": 0,
        "FAILURE": 0,
        "REVOKED": 0,
    }

    for task_id in task_ids:
        state = AsyncResult(task_id, app=celery_app).state
        if state == "STARTED":
            states["RUNNING"] += 1
        elif state in states:
            states[state] += 1
        else:
            states["PENDING"] += 1

    workflow_ids = recent_workflow_ids(limit=120)
    workflow_states = {
        "PENDING": 0,
        "RUNNING": 0,
        "SUCCESS": 0,
        "FAILURE": 0,
        "REVOKED": 0,
    }
    for workflow_id in workflow_ids:
        record = refresh_workflow_record(workflow_id)
        if not record:
            continue
        state = record["state"]
        workflow_states[state if state in workflow_states else "PENDING"] += 1

    return {
        "task_stats": states,
        "workflow_stats": workflow_states,
        "task_total": len(task_ids),
        "workflow_total": len(workflow_ids),
    }


@app.get("/healthz", response_class=JSONResponse)
async def healthz():
    redis_ok = True
    redis_error = None
    try:
        redis_client.ping()
    except RedisError as exc:
        redis_ok = False
        redis_error = str(exc)

    return {
        "ok": redis_ok,
        "redis": "ok" if redis_ok else "error",
        "redis_error": redis_error,
    }


if __name__ == "__main__":
    print("Run with: uvicorn api:app --reload")
