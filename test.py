import unittest

from celery import chain, chord, group

from celery_app import app


class CeleryTaskTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._old_eager = app.conf.task_always_eager
        cls._old_store = app.conf.task_store_eager_result
        app.conf.task_always_eager = True
        app.conf.task_store_eager_result = True

    @classmethod
    def tearDownClass(cls):
        app.conf.task_always_eager = cls._old_eager
        app.conf.task_store_eager_result = cls._old_store

    def test_send_email_task(self):
        task = app.tasks["celery_app.send_email"]
        result = task.apply_async(args=["user@example.com", "Hello", "Body"])
        self.assertIsNotNone(result)
        self.assertEqual(result.get(timeout=5)["status"], "success")

    def test_chain_workflow(self):
        workflow = chain(
            app.signature("celery_app.download_data", args=["http://example.com"]),
            app.signature("celery_app.parse_data"),
            app.signature("celery_app.save_to_db"),
        )
        async_result = workflow.apply_async()
        if async_result is None:
            self.fail("chain apply_async returned None")
        result = async_result.get(timeout=5)
        self.assertEqual(result, {"saved": True})

    def test_group_workflow(self):
        header = group(
            app.signature("celery_app.process_user_data", args=[uid])
            for uid in [1, 2, 3]
        )
        async_result = header.apply_async()
        self.assertIsNotNone(async_result)
        result = async_result.get(timeout=5)
        self.assertEqual(len(result), 3)
        self.assertTrue(all(item["processed"] for item in result))

    def test_chord_workflow(self):
        header = group(
            app.signature("celery_app.process_user_data", args=[uid])
            for uid in [10, 11]
        )
        final = chord(header)(app.signature("celery_app.aggregate_user_results"))
        self.assertIsNotNone(final)
        result = final.get(timeout=5)
        self.assertEqual(result["processed_count"], 2)
        self.assertEqual(result["user_ids"], [10, 11])


if __name__ == "__main__":
    unittest.main(verbosity=2)
