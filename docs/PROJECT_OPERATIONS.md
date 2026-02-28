# Project Operations Guide

## 1. Environment Setup

```bash
python -m venv myenv
# Windows PowerShell
.\myenv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## 2. Start Services

Recommended one-command startup on Windows:

```powershell
powershell -ExecutionPolicy Bypass -File .\start-all.ps1
```

Manual startup (if needed):

```powershell
# terminal 1
python -m uvicorn api:app --host 0.0.0.0 --port 8000 --reload

# terminal 2
python -m celery -A celery_app worker --loglevel=info --pool=threads --concurrency=4
```

Health check:

```bash
curl http://127.0.0.1:8000/healthz
```

## 3. Test and Validation

```bash
python -m compileall api.py celery_app.py test.py test_api.py
python -m unittest -v
```

## 4. Operational Notes

- Task and workflow metadata are persisted in Redis keyspace configured by `REDIS_META_URL` (default `redis://localhost:6379/2`).
- Unit tests run Celery in eager mode and do not require a running worker.
- For real queue integration checks, keep Redis and Celery worker running.

## 5. Suggested v1 Acceptance Criteria

- `GET /healthz` returns 200 with `{"ok": true}`.
- `python -m unittest -v` passes all tests.
- CI workflow `.github/workflows/ci.yml` passes on push/PR.
- UI can create/retry/revoke tasks and workflows.
