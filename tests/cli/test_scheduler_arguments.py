import sys
from unittest import TestCase
from unittest.mock import patch

import b2luigi
from b2luigi.cli import process as process_module


class _DummyTask(b2luigi.Task):
    def output(self):
        return []


class TestSchedulerCommandLineArguments(TestCase):
    """``--scheduler-host``/``--scheduler-port`` on the command line must reach ``luigi.build``."""

    def setUp(self):
        # process() refuses to run twice per interpreter; reset its guard for each test.
        # (setattr with a string avoids name mangling of the double-underscore global inside a class.)
        setattr(process_module, "__has_run_already", False)
        self.addCleanup(setattr, process_module, "__has_run_already", False)

    def _process_with_argv(self, argv):
        # luigi.build is mocked so no scheduler is needed; runner.set_setting is mocked so that
        # run_local's global "batch_system = local" setting does not leak into other tests.
        with (
            patch.object(sys, "argv", ["my_tasks.py", *argv]),
            patch("b2luigi.cli.runner.set_setting"),
            patch("b2luigi.cli.runner.luigi.build") as mock_build,
        ):
            b2luigi.process([_DummyTask()])
        mock_build.assert_called_once()
        return mock_build.call_args.kwargs

    def test_scheduler_host_and_port_are_forwarded(self):
        kwargs = self._process_with_argv(["--scheduler-host", "localhost", "--scheduler-port", "1234"])

        self.assertEqual(kwargs.get("scheduler_host"), "localhost")
        self.assertEqual(kwargs.get("scheduler_port"), 1234)
        self.assertNotIn("local_scheduler", kwargs)

    def test_local_scheduler_without_arguments(self):
        kwargs = self._process_with_argv([])

        self.assertTrue(kwargs.get("local_scheduler"))
        self.assertNotIn("scheduler_host", kwargs)
        self.assertNotIn("scheduler_port", kwargs)
