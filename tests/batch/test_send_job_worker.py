import unittest
from unittest.mock import Mock

import luigi.execution_summary

from b2luigi.batch.workers import SendJobWorker


class TestGetWorkResponseHistory(unittest.TestCase):
    """luigi's ``_get_work_response_history`` must not keep the running tasks of this worker."""

    def setUp(self):
        self.scheduler = Mock()
        self.worker = SendJobWorker(scheduler=self.scheduler, worker_processes=2000)
        self.own_running = [{"task_id": f"OwnTask_{i}", "worker": self.worker._id} for i in range(2000)]
        self.other_running = [{"task_id": "OtherTask_0", "worker": "other-worker"}]
        self.scheduler.get_work.return_value = {
            "task_id": None,
            "running_tasks": self.own_running + self.other_running,
            "n_pending_tasks": 0,
            "n_unique_pending": 0,
        }

    def test_own_running_tasks_are_not_stored(self):
        for _ in range(100):
            self.worker._get_work()

        history = self.worker._get_work_response_history
        self.assertEqual(len(history), 100)
        for response in history:
            self.assertEqual(response["running_tasks"], self.other_running)

    def test_response_still_contains_all_running_tasks(self):
        response = self.worker._get_work()
        self.assertEqual(len(response.running_tasks), len(self.own_running) + len(self.other_running))

    def test_execution_summary_is_unchanged(self):
        self.worker._scheduled_tasks["OtherTask_0"] = other_task = Mock()
        self.worker._scheduled_tasks["OwnTask_0"] = Mock()
        self.worker._get_work()

        external_workers = luigi.execution_summary._get_external_workers(self.worker)
        self.assertEqual(dict(external_workers), {"other-worker": {other_task}})


if __name__ == "__main__":
    unittest.main()
