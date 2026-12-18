import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

from spark_history_mcp.api_client.models.stage_data import StageData
from spark_history_mcp.api_client.models.task_metrics_summary import TaskMetricsSummary
from spark_history_mcp.tools.tools import (
    _data_skew,
    _parse_spark_bytes,
    get_job_bottlenecks,
)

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


class TestDataSkew(unittest.TestCase):
    def test_a_long_task_alone_is_not_data_skew(self):
        """Duration can come from CPU contention, a slow node or GC."""
        summary = _summary(
            duration_ms=[10_000, 12_000, 1_200_000],
            shuffle_read=[500 * MB, 510 * MB, 520 * MB],
        )
        self.assertEqual(_data_skew(summary, 5.0), [])

    def test_even_tasks_are_not_skewed(self):
        summary = _summary(
            duration_ms=[60_000, 65_000, 80_000],
            shuffle_read=[500 * MB, 510 * MB, 600 * MB],
        )
        self.assertEqual(_data_skew(summary, 5.0), [])

    def test_small_tasks_are_not_skewed_even_with_a_high_ratio(self):
        # 100x the median, but the largest task still reads only 10 MB.
        summary = _summary(shuffle_read=[MB / 10, MB, 10 * MB])
        self.assertEqual(_data_skew(summary, 5.0), [])

    def test_a_large_task_below_the_ratio_is_not_skewed(self):
        # Over the 256 MB size, but only 4x the median.
        summary = _summary(shuffle_read=[100 * MB, 120 * MB, 400 * MB])
        self.assertEqual(_data_skew(summary, 5.0), [])

    def test_both_limits_are_strict_as_in_aqe(self):
        # Exactly 5x the median and exactly 256 MB is not skewed; AQE uses ">".
        at_limit = _summary(shuffle_read=[256 * MB / 5, 60 * MB, 256 * MB])
        self.assertEqual(_data_skew(at_limit, 5.0), [])
        self.assertEqual(_data_skew(at_limit, 4.9), [])
        self.assertEqual(_data_skew(at_limit, 5.0, min_task_mb=255.0), [])
        self.assertEqual(len(_data_skew(at_limit, 4.9, min_task_mb=255.0)), 1)

    def test_shuffle_read_skew(self):
        metrics = _data_skew(_summary(shuffle_read=[20 * MB, 25 * MB, 4096 * MB]), 5.0)
        self.assertEqual(
            metrics,
            [
                {
                    "metric": "shuffle_read_mb",
                    "median": 20.0,
                    "p75": 25.0,
                    "max": 4096.0,
                    "max_to_median": 204.8,
                }
            ],
        )

    def test_input_skew(self):
        metrics = _data_skew(_summary(input_bytes=[64 * MB, 64 * MB, 2048 * MB]), 5.0)
        self.assertEqual([m["metric"] for m in metrics], ["input_mb"])

    def test_empty_median_task_reports_no_ratio(self):
        metrics = _data_skew(_summary(shuffle_read=[0, 0, 1024 * MB]), 5.0)
        self.assertEqual(len(metrics), 1)
        self.assertIsNone(metrics[0]["max_to_median"])

    def test_skew_factor_is_respected(self):
        summary = _summary(shuffle_read=[100 * MB, 120 * MB, 400 * MB])  # 4x
        self.assertEqual(_data_skew(summary, 5.0), [])
        self.assertEqual(len(_data_skew(summary, 3.0)), 1)

    def test_missing_metrics_are_ignored(self):
        self.assertEqual(_data_skew(_summary(), 5.0), [])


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
            1: _summary(
                duration_ms=[10_000, 12_000, 1_200_000],
                shuffle_read=[20 * MB, 25 * MB, 4096 * MB],
            ),
            2: _summary(duration_ms=[4_000, 5_000, 6_000]),
        }
        self.client.get_stage_task_summary.side_effect = lambda stage_id, **_: (
            summaries[stage_id]
        )

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        skewed = result["performance_bottlenecks"]["skewed_stages"]
        self.assertEqual([s["stage_id"] for s in skewed], [1])
        self.assertEqual(skewed[0]["task_count"], 200)
        self.assertEqual(
            [m["metric"] for m in skewed[0]["data_skew"]], ["shuffle_read_mb"]
        )
        self.assertEqual(
            skewed[0]["duration_distribution"],
            {
                "median_seconds": 10.0,
                "p75_seconds": 12.0,
                "max_seconds": 1200.0,
                "max_to_median": 120.0,
            },
        )
        self.assertNotIn("straggler_stages", result["performance_bottlenecks"])
        skew_recs = [r for r in result["recommendations"] if r["type"] == "skew"]
        self.assertEqual(len(skew_recs), 1)
        self.assertIn("(1)", skew_recs[0]["issue"])
        self.client.get_stage_task_summary.assert_any_call(
            app_id="app-1",
            stage_id=1,
            attempt_id=0,
            quantiles="0.5,0.75,1.0",
            app_attempt_id=None,
        )

    def test_a_long_task_without_more_data_is_not_reported(self):
        self.client.list_stages.return_value = [_stage(1, 1300)]
        self.client.get_stage_task_summary.return_value = _summary(
            duration_ms=[10_000, 12_000, 1_200_000],
            shuffle_read=[500 * MB, 510 * MB, 520 * MB],
        )

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        self.assertEqual(result["performance_bottlenecks"]["skewed_stages"], [])
        self.assertNotIn("skew", [r["type"] for r in result["recommendations"]])

    def test_thresholds_come_from_the_application_config(self):
        self.client.list_stages.return_value = [_stage(1, 1300)]
        # 3x the median and 100 MB: skewed only under the app's own settings.
        self.client.get_stage_task_summary.return_value = _summary(
            shuffle_read=[30 * MB, 35 * MB, 100 * MB]
        )
        self._configure(
            [
                ["spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2"],
                ["spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64MB"],
            ]
        )

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        bottlenecks = result["performance_bottlenecks"]
        self.assertEqual([s["stage_id"] for s in bottlenecks["skewed_stages"]], [1])
        thresholds = bottlenecks["skew_thresholds"]
        self.assertEqual(thresholds["factor"], 2.0)
        self.assertEqual(thresholds["min_task_mb"], 64.0)
        self.assertEqual(
            thresholds["factor_source"],
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
        )

    def test_spark_defaults_apply_when_the_app_sets_nothing(self):
        self.client.list_stages.return_value = [_stage(1, 1300)]
        self.client.get_stage_task_summary.return_value = _summary(
            shuffle_read=[30 * MB, 35 * MB, 100 * MB]
        )
        self._configure([])

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        bottlenecks = result["performance_bottlenecks"]
        self.assertEqual(bottlenecks["skewed_stages"], [])
        self.assertEqual(bottlenecks["skew_thresholds"]["factor"], 5.0)
        self.assertEqual(bottlenecks["skew_thresholds"]["min_task_mb"], 256.0)
        self.assertEqual(
            bottlenecks["skew_thresholds"]["factor_source"], "spark default"
        )

    def test_an_explicit_skew_factor_overrides_the_app_config(self):
        self.client.list_stages.return_value = [_stage(1, 1300)]
        self.client.get_stage_task_summary.return_value = _summary(
            shuffle_read=[30 * MB, 35 * MB, 100 * MB]
        )
        self._configure(
            [
                ["spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2"],
                ["spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64m"],
            ]
        )

        result = get_job_bottlenecks("app-1", skew_factor=10, ctx=self.ctx)

        bottlenecks = result["performance_bottlenecks"]
        self.assertEqual(bottlenecks["skewed_stages"], [])
        self.assertEqual(bottlenecks["skew_thresholds"]["factor_source"], "argument")

    def test_an_unreadable_environment_falls_back_to_defaults(self):
        self.client.list_stages.return_value = [_stage(1, 1300)]
        self.client.get_stage_task_summary.return_value = _summary(
            shuffle_read=[20 * MB, 25 * MB, 4096 * MB]
        )
        self.client.get_environment.side_effect = RuntimeError("404")

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        bottlenecks = result["performance_bottlenecks"]
        self.assertEqual([s["stage_id"] for s in bottlenecks["skewed_stages"]], [1])
        self.assertEqual(bottlenecks["skew_thresholds"]["factor"], 5.0)

    def _configure(self, properties):
        environment = MagicMock()
        environment.spark_properties = properties
        self.client.get_environment.return_value = environment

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

        def summary(stage_id, **_):
            if stage_id == 1:
                raise RuntimeError("404")
            return _summary(shuffle_read=[20 * MB, 25 * MB, 4096 * MB])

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

    def test_no_eligible_stage_reads_no_environment(self):
        self.client.list_stages.return_value = [_stage(1, 600, tasks=3)]

        result = get_job_bottlenecks("app-1", ctx=self.ctx)

        self.assertIsNone(result["performance_bottlenecks"]["skew_thresholds"])
        self.client.get_environment.assert_not_called()


class TestParseSparkBytes(unittest.TestCase):
    def test_spark_size_strings(self):
        self.assertEqual(_parse_spark_bytes("256MB"), 256 * MB)
        self.assertEqual(_parse_spark_bytes("64m"), 64 * MB)
        self.assertEqual(_parse_spark_bytes("1g"), 1024 * MB)
        self.assertEqual(_parse_spark_bytes("268435456"), 256 * MB)
        self.assertEqual(_parse_spark_bytes(" 512k "), 512 * 1024)

    def test_unparseable_sizes(self):
        for value in (None, "", "1.5g", "lots", "10 parsecs"):
            self.assertIsNone(_parse_spark_bytes(value))


if __name__ == "__main__":
    unittest.main()
