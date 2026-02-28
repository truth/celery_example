import json
import unittest

from fastapi.testclient import TestClient

import api
from celery_app import app as celery_app


class FakeRedis:
    def __init__(self):
        self.kv = {}
        self.zsets = {}

    def set(self, key, value):
        self.kv[key] = value

    def get(self, key):
        return self.kv.get(key)

    def zadd(self, key, mapping):
        if key not in self.zsets:
            self.zsets[key] = {}
        for member, score in mapping.items():
            self.zsets[key][str(member)] = float(score)

    def zrevrange(self, key, start, end):
        items = self.zsets.get(key, {})
        ordered = sorted(items.items(), key=lambda it: (-it[1], it[0]))
        members = [member for member, _ in ordered]
        if end < 0:
            return members[start:]
        return members[start : end + 1]

    def ping(self):
        return True


class ApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._old_eager = celery_app.conf.task_always_eager
        cls._old_store = celery_app.conf.task_store_eager_result
        celery_app.conf.task_always_eager = True
        celery_app.conf.task_store_eager_result = True

    @classmethod
    def tearDownClass(cls):
        celery_app.conf.task_always_eager = cls._old_eager
        celery_app.conf.task_store_eager_result = cls._old_store

    def setUp(self):
        self.fake_redis = FakeRedis()
        api.redis_client = self.fake_redis
        self.client = TestClient(api.app)

    def test_healthz(self):
        res = self.client.get("/healthz")
        self.assertEqual(res.status_code, 200)
        data = res.json()
        self.assertTrue(data["ok"])
        self.assertEqual(data["redis"], "ok")

    def test_create_and_list_task(self):
        payload = {
            "task": "system_health_check",
            "args": [],
            "kwargs": {},
        }
        create_res = self.client.post("/api/tasks", json=payload)
        self.assertEqual(create_res.status_code, 200)
        task_id = create_res.json()["task_id"]

        list_res = self.client.get("/api/tasks")
        self.assertEqual(list_res.status_code, 200)
        tasks = list_res.json()["tasks"]
        self.assertGreaterEqual(len(tasks), 1)
        self.assertTrue(any(t["id"] == task_id for t in tasks))

        record_raw = self.fake_redis.get(f"ui:task:{task_id}")
        self.assertIsNotNone(record_raw)
        record = json.loads(record_raw)
        self.assertEqual(record["task_name"], "system_health_check")

    def test_create_workflow_and_list(self):
        payload = {
            "workflow": "batch_group",
            "params": {"user_ids": [1, 2]},
        }
        create_res = self.client.post("/api/workflows", json=payload)
        self.assertEqual(create_res.status_code, 200)
        data = create_res.json()
        self.assertIn("workflow_id", data)
        self.assertGreaterEqual(len(data["task_ids"]), 2)

        list_res = self.client.get("/api/workflows")
        self.assertEqual(list_res.status_code, 200)
        workflows = list_res.json()["workflows"]
        self.assertTrue(any(w["workflow_id"] == data["workflow_id"] for w in workflows))


if __name__ == "__main__":
    unittest.main(verbosity=2)
