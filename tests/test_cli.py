import contextlib
import io
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from modules import cli
from modules.data_source.adjustment_factor.pipeline import parser as task_parser


class TaskDispatchTest(unittest.TestCase):
    def test_task_default_config_resolves_to_project_config(self):
        project = Path(__file__).resolve().parents[1]
        self.assertEqual(task_parser().parse_args(["build"]).config,
                         project / "config" / "quant_etl.toml")

    def test_independent_task_receives_arguments_and_exit_code(self):
        task = Mock()
        task.main.return_value = 7
        with patch.dict(cli.TASKS, {"other-task": ("example.other_task", "Other task")}), \
                patch.object(cli, "import_module", return_value=task) as loader:
            self.assertEqual(cli.main(["other-task", "build", "--config", "settings.toml"]), 7)
            loader.assert_called_once_with("example.other_task")
            task.main.assert_called_once_with(["build", "--config", "settings.toml"])

    def test_previous_command_remains_compatible(self):
        task = Mock()
        task.main.return_value = 0
        with patch.object(cli, "import_module", return_value=task):
            self.assertEqual(cli.main(["validate-adjustment-factors", "--config", "local.toml"]), 0)
            task.main.assert_called_once_with(["validate", "--config", "local.toml"])

    def test_task_help_is_delegated(self):
        with contextlib.redirect_stdout(io.StringIO()) as output:
            with self.assertRaises(SystemExit) as raised:
                cli.main(["adjustment-factors", "--help"])
        self.assertEqual(raised.exception.code, 0)
        self.assertIn("build", output.getvalue())
        self.assertIn("validate", output.getvalue())

    def test_unknown_task_does_not_load_business_code(self):
        with patch.object(cli, "import_module") as loader, \
                contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as raised:
                cli.main(["unknown-task"])
        self.assertEqual(raised.exception.code, 2)
        loader.assert_not_called()
