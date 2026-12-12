import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

from spark_history_mcp.api_client.models.stage_data import StageData
from spark_history_mcp.api_client.models.task_metrics_summary import TaskMetricsSummary
from spark_history_mcp.tools.tools import _skewed_metrics, get_job_bottlenecks

MB = 1024 * 1024


def _summary(duration_ms=None, shuffle_read=None, input_bytes=None):
    """A task summary at the quantiles get_job_bottlenecks asks for (0.5, 0.75, 1.0)."""
    data = {"quantiles": [0.5, 0.75, 1.0]}
    if duration_ms is not None:
        data["duration"] = duration_ms
    if shuffle_read is not None:
        data["shuffleReadMetrics"] = {"readBytes": shuffle_read}
    if input_bytes is not None:
        data["inputMetrics"] = {"bytesRead": input_bytes}
    return TaskMetricsSummary.from_dict(data)


def _stage(stage_id, seconds, tasks=200, attempt_id=0):
    start = datetime(2025, 8, 5)
    stage = MagicMock(spec=StageData)
    stage.stage_id = stage_id
    stage.attempt_id = attempt_id
    stage.name = f"stage {stage_id}"
    stage.status = "COMPLETE"
    stage.num_tasks = tasks
    stage.num_complete_tasks = tasks
    stage.num_failed_tasks = 0
    stage.submission_time = start
    stage.completion_time = start + timedelta(seconds=seconds)
    stage.memory_bytes_spilled = 0
    stage.disk_bytes_spilled = 0
    return stage


class TestSkewedMetrics(unittest.TestCase):
    def test_long_straggler_task_is_skewed(self):
        metrics = _skewed_metrics(
            _summary(duration_ms=[10_000, 12_000, 1_200_000]), 5.0
        )
        self.assertEqual(len(metrics), 1)
        self.assertEqual(metrics[0]["metric"], "duration_seconds")
        self.assertEqual(metrics[0]["median"], 10.0)
        self.assertEqual(metrics[0]["max"], 1200.0)
        self.assertEqual(metrics[0]["max_to_median"], 120.0)

    def test_even_tasks_are_not_skewed(self):
        summary = _summary(
            duration_ms=[60_000, 65_000, 80_000],
            shuffle_read=[500 * MB, 510 * MB, 600 * MB],
        )
        self.assertEqual(_skewed_metrics(summary, 5.0), [])

    def test_small_tasks_are_not_skewed_even_with_a_high_ratio(self):
        # 100x the median, but the largest task still runs only 10 seconds and reads 10 MB.
        summary = _summary(
            duration_ms=[100, 200, 10_000], shuffle_read=[MB / 10, MB, 10 * MB]
        )
        self.assertEqual(_skewed_metrics(summary, 5.0), [])

    def test_shuffle_read_skew(self):
        metrics = _skewed_metrics(
            _summary(shuffle_read=[20 * MB, 25 * MB, 4096 * MB]), 5.0
        )
        self.assertEqual([m["metric"] for m in metrics], ["shuffle_read_mb"])
        self.assertEqual(metrics[0]["max"], 4096.0)

    def test_input_skew(self):
        metrics = _skewed_metrics(
            _summary(input_bytes=[64 * MB, 64 * MB, 2048 * MB]), 5.0
        )
        self.assertEqual([m["metric"] for m in metrics], ["input_mb"])

    def test_empty_median_task_reports_no_ratio(self):
        metrics = _skewed_metrics(_summary(shuffle_read=[0, 0, 1024 * MB]), 5.0)
        self.assertEqual(len(metrics), 1)
        self.assertIsNone(metrics[0]["max_to_median"])

    def test_skew_factor_is_respected(self):
        summary = _summary(duration_ms=[30_000, 40_000, 120_000])  # 4x the median
        self.assertEqual(_skewed_metrics(summary, 5.0), [])
        self.assertEqual(len(_skewed_metrics(summary, 3.0)), 1)

    def test_missing_metrics_are_ignored(self):
        self.assertEqual(_skewed_metrics(_summary(), 5.0), [])


class TestGetJobBottlenecksSkew(unittest.TestCase):
    def setUp(self):
        self.ctx = MagicMock()
        self.client = MagicMock()
        self.client.list_jobs.return_value = []
        self.client.list_all_executors.return_value = []
        patcher = patch(
            "spark_history_mcp.tools.tools.get_client_or_default",
            return_value=self.client,
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_reports_skewed_stage_and_recommendation(self):
        self.client.list_stages.return_value = [_stage(1, 1300), _stage(2, 90)]
        summaries = {
            1: _summary(duration_ms=[10_000, 12_000, 1_200_000]),
            2: _summary(duration_ms=[4_000, 5_000, 6_000]),
        }
        self.client.get_stage_task_summary.side_effect = (
            lambda app_id, stage_id, attempt_id, quantiles: summaries[stage_id]
        )

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        skewed = result["performance_bottlenecks"]["skewed_stages"]
        self.assertEqual([s["stage_id"] for s in skewed], [1])
        self.assertEqual(skewed[0]["task_count"], 200)
        self.assertEqual(skewed[0]["skewed_metrics"][0]["metric"], "duration_seconds")
        skew_recs = [r for r in result["recommendations"] if r["type"] == "skew"]
        self.assertEqual(len(skew_recs), 1)
        self.assertIn("(1)", skew_recs[0]["issue"])
        self.client.get_stage_task_summary.assert_any_call(
            app_id="app-1", stage_id=1, attempt_id=0, quantiles="0.5,0.75,1.0"
        )

    def test_only_the_slowest_stages_are_checked(self):
        self.client.list_stages.return_value = [_stage(i, 100 + i) for i in range(10)]
        self.client.get_stage_task_summary.return_value = _summary(
            duration_ms=[1_000, 1_000, 1_000]
        )

        result = get_job_bottlenecks("app-1", top_n=3, ctx=self.ctx)

        self.assertEqual(result["performance_bottlenecks"]["skewed_stages"], [])
        checked = {
            c.kwargs["stage_id"]
            for c in self.client.get_stage_task_summary.call_args_list
        }
        self.assertEqual(checked, {7, 8, 9})

    def test_stages_with_few_tasks_are_skipped(self):
        self.client.list_stages.return_value = [_stage(1, 600, tasks=3)]

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        self.assertEqual(result["performance_bottlenecks"]["skewed_stages"], [])
        self.client.get_stage_task_summary.assert_not_called()

    def test_unreadable_task_summary_is_skipped(self):
        self.client.list_stages.return_value = [_stage(1, 1300), _stage(2, 900)]

        def summary(app_id, stage_id, attempt_id, quantiles):
            if stage_id == 1:
                raise RuntimeError("404")
            return _summary(duration_ms=[10_000, 12_000, 900_000])

        self.client.get_stage_task_summary.side_effect = summary

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        skewed = result["performance_bottlenecks"]["skewed_stages"]
        self.assertEqual([s["stage_id"] for s in skewed], [2])

    def test_no_skew_means_no_skew_recommendation(self):
        self.client.list_stages.return_value = [_stage(1, 100)]
        self.client.get_stage_task_summary.return_value = _summary(
            duration_ms=[50_000, 55_000, 60_000]
        )

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        self.assertEqual(result["performance_bottlenecks"]["skewed_stages"], [])
        self.assertFalse([r for r in result["recommendations"] if r["type"] == "skew"])

    def test_skew_factor_must_be_greater_than_one(self):
        with self.assertRaises(ValueError):
            get_job_bottlenecks("app-1", skew_factor=1, ctx=self.ctx)


if __name__ == "__main__":
    unittest.main()
