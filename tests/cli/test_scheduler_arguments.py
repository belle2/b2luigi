import os
import sys
import tempfile
from unittest import TestCase
from unittest.mock import patch

from luigi.configuration import LuigiConfigParser

import b2luigi
from b2luigi.cli import process as process_module
from b2luigi.cli.runner import run_luigi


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


class TestSchedulerFromLuigiConfig(TestCase):
    """A central scheduler set in the ``[core]`` section of ``luigi.cfg`` must not be overridden by b2luigi."""

    def _run_luigi_with_config(self, config_text, kwargs=None):
        with tempfile.TemporaryDirectory() as tmp_dir:
            config_file = os.path.join(tmp_dir, "luigi.cfg")
            with open(config_file, "w") as f:
                f.write(config_text)
            config = LuigiConfigParser()
            config.read([config_file])

            with (
                patch("b2luigi.cli.runner.luigi.configuration.get_config", return_value=config),
                patch("b2luigi.cli.runner.luigi.build") as mock_build,
            ):
                run_luigi([_DummyTask()], dict(kwargs or {}))
        mock_build.assert_called_once()
        return mock_build.call_args.kwargs

    def test_config_scheduler_is_not_overridden(self):
        for host_key, port_key in [
            ("default-scheduler-host", "default-scheduler-port"),
            ("default_scheduler_host", "default_scheduler_port"),
            ("scheduler_host", "scheduler_port"),
        ]:
            with self.subTest(host_key=host_key, port_key=port_key):
                kwargs = self._run_luigi_with_config(f"[core]\n{host_key} = somehost\n{port_key} = 1234\n")
                # luigi.build reads the scheduler from the config itself; b2luigi must not force a local one.
                self.assertNotIn("local_scheduler", kwargs)

    def test_config_scheduler_url_is_not_overridden(self):
        kwargs = self._run_luigi_with_config("[core]\ndefault-scheduler-url = http://somehost:1234\n")
        self.assertNotIn("local_scheduler", kwargs)

    def test_local_scheduler_when_config_sets_no_scheduler(self):
        kwargs = self._run_luigi_with_config("[core]\nlog_level = INFO\n")
        self.assertTrue(kwargs.get("local_scheduler"))

    def test_explicit_arguments_take_precedence_over_config(self):
        kwargs = self._run_luigi_with_config(
            "[core]\ndefault-scheduler-host = somehost\ndefault-scheduler-port = 1234\n",
            kwargs={"scheduler_host": "otherhost", "scheduler_port": 5678},
        )
        self.assertEqual(kwargs.get("scheduler_host"), "otherhost")
        self.assertEqual(kwargs.get("scheduler_port"), 5678)
        self.assertNotIn("local_scheduler", kwargs)
