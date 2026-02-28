# Public Skills for This Project

This document defines reusable public skills for contributors working on this Celery orchestration demo.

## Skill 1: run-project

### Goal

Start the project quickly and verify the service is healthy.

### Steps

1. Activate virtual environment and install dependencies.
2. Start FastAPI and Celery worker.
3. Call `GET /healthz` and verify status 200.

### Commands

```powershell
.\myenv\Scripts\Activate.ps1
pip install -r requirements.txt
powershell -ExecutionPolicy Bypass -File .\start-all.ps1
```

```bash
curl http://127.0.0.1:8000/healthz
```

## Skill 2: verify-quality

### Goal

Run all quality gates before commit or PR.

### Commands

```bash
python -m compileall api.py celery_app.py test.py test_api.py
python -m unittest -v
```

## Skill 3: debug-workflow

### Goal

Debug workflow execution for `chain`, `group`, and `chord`.

### Checklist

1. Ensure Redis is reachable.
2. Ensure Celery worker is running.
3. Submit workflow from UI or API.
4. Inspect task and workflow states via `/api/tasks` and `/api/workflows`.
5. Use retry/revoke actions from UI to validate management loop.

## Skill 4: release-readiness

### Goal

Confirm minimal release readiness for demo delivery.

### Checklist

1. Tests pass in local and CI.
2. Health endpoint returns OK.
3. UI can create and manage tasks/workflows.
4. README and operations docs are up to date.
