"""Curated, LLM-friendly output models for MCP tools.

These intentionally expose a small, summarized subset of the raw Spark History
Server payloads.
"""

from typing import List, Optional

from pydantic import BaseModel, ConfigDict, Field


class SqlExecutionSummary(BaseModel):
    """Header-level summary of a single SQL execution."""

    id: Optional[int] = None
    status: Optional[str] = None
    description: Optional[str] = None
    submission_time: Optional[str] = Field(None, alias="submissionTime")
    duration: Optional[int] = None  # milliseconds, as reported by SHS
    success_job_ids: List[int] = Field(default_factory=list, alias="successJobIds")
    failed_job_ids: List[int] = Field(default_factory=list, alias="failedJobIds")
    running_job_ids: List[int] = Field(default_factory=list, alias="runningJobIds")

    model_config = ConfigDict(populate_by_name=True)


class SqlNodeMetrics(BaseModel):
    """Per-node plan metrics, keyed name -> value."""

    node_id: Optional[int] = Field(None, alias="nodeId")
    node_name: Optional[str] = Field(None, alias="nodeName")
    metrics: dict[str, str] = Field(default_factory=dict)

    model_config = ConfigDict(populate_by_name=True)


class SqlJobSummary(BaseModel):
    """Curated job row associated with a SQL execution."""

    job_id: Optional[int] = Field(None, alias="jobId")
    status: Optional[str] = None
    description: Optional[str] = None
    duration: Optional[int] = None  # milliseconds
    num_tasks: Optional[int] = Field(None, alias="numTasks")
    num_failed_tasks: Optional[int] = Field(None, alias="numFailedTasks")
    stage_ids: List[int] = Field(default_factory=list, alias="stageIds")

    model_config = ConfigDict(populate_by_name=True)


class SqlStageSummary(BaseModel):
    """Curated stage row associated with a SQL execution."""

    stage_id: Optional[int] = Field(None, alias="stageId")
    attempt_id: Optional[int] = Field(None, alias="attemptId")
    status: Optional[str] = None
    description: Optional[str] = None
    num_tasks: Optional[int] = Field(None, alias="numTasks")
    num_failed_tasks: Optional[int] = Field(None, alias="numFailedTasks")
    duration: Optional[int] = None  # milliseconds
    input_bytes: Optional[int] = Field(None, alias="inputBytes")
    shuffle_read_bytes: Optional[int] = Field(None, alias="shuffleReadBytes")
    shuffle_write_bytes: Optional[int] = Field(None, alias="shuffleWriteBytes")

    model_config = ConfigDict(populate_by_name=True)


class StageMetricsAggregation(BaseModel):
    """Aggregated stage metrics scoped to a SQL execution."""

    stage_count: int = Field(0, alias="stageCount")
    tasks: int = 0
    duration: int = 0  # milliseconds (sum of per-stage wall durations)
    input_bytes: int = Field(0, alias="inputBytes")
    shuffle_read_bytes: int = Field(0, alias="shuffleReadBytes")
    shuffle_write_bytes: int = Field(0, alias="shuffleWriteBytes")
    disk_bytes_spilled: int = Field(0, alias="diskBytesSpilled")
    jvm_gc_time: int = Field(0, alias="jvmGcTime")

    model_config = ConfigDict(populate_by_name=True)


class SqlExecutionDetail(BaseModel):
    """Detailed view of a SQL execution.

    By default, only ``execution`` (the header) is populated. The optional
    sections are filled in when the corresponding ``include_*`` flag is set on
    ``get_sql_execution``.
    """

    execution: SqlExecutionSummary
    plan_description: Optional[str] = Field(None, alias="planDescription")
    node_metrics: Optional[List[SqlNodeMetrics]] = Field(None, alias="nodeMetrics")
    jobs: Optional[List[SqlJobSummary]] = None
    stage_metrics: Optional[StageMetricsAggregation] = Field(None, alias="stageMetrics")
    stages: Optional[List[SqlStageSummary]] = None
    warning: Optional[str] = None

    model_config = ConfigDict(populate_by_name=True)


class SqlCompareSide(BaseModel):
    """One side of a SQL execution metrics comparison."""

    app: str
    sql_id: Optional[int] = Field(None, alias="sqlId")
    description: Optional[str] = None
    status: Optional[str] = None
    duration: Optional[int] = None  # milliseconds
    jobs: int = 0
    stages: int = 0
    tasks: int = 0
    stage_time: int = Field(0, alias="stageTime")  # milliseconds
    input_bytes: int = Field(0, alias="inputBytes")
    shuffle_read_bytes: int = Field(0, alias="shuffleReadBytes")
    shuffle_write_bytes: int = Field(0, alias="shuffleWriteBytes")
    disk_bytes_spilled: int = Field(0, alias="diskBytesSpilled")
    jvm_gc_time: int = Field(0, alias="jvmGcTime")
    warning: Optional[str] = None

    model_config = ConfigDict(populate_by_name=True)


class SqlNodeTypeDiff(BaseModel):
    """Count of a single plan node type on each side of a plan comparison."""

    node_type: str = Field(..., alias="nodeType")
    a: int = 0
    b: int = 0

    model_config = ConfigDict(populate_by_name=True)


class SqlPlanComparison(BaseModel):
    """Plan-structure diff between two SQL executions."""

    app_a: str = Field(..., alias="appA")
    app_b: str = Field(..., alias="appB")
    exec_id_a: Optional[int] = Field(None, alias="execIdA")
    exec_id_b: Optional[int] = Field(None, alias="execIdB")
    node_count_a: int = Field(0, alias="nodeCountA")
    node_count_b: int = Field(0, alias="nodeCountB")
    edge_count_a: int = Field(0, alias="edgeCountA")
    edge_count_b: int = Field(0, alias="edgeCountB")
    node_type_diffs: List[SqlNodeTypeDiff] = Field(
        default_factory=list, alias="nodeTypeDiffs"
    )

    model_config = ConfigDict(populate_by_name=True)


class SqlExecutionComparison(BaseModel):
    """Metrics diff between two SQL executions, with an optional plan-structure diff."""

    a: SqlCompareSide
    b: SqlCompareSide
    plan_comparison: Optional[SqlPlanComparison] = Field(None, alias="planComparison")

    model_config = ConfigDict(populate_by_name=True)


class StageTaskQuantiles(BaseModel):
    """Per-task metric distributions for a stage at the requested quantiles.

    Each metric is a list aligned with ``quantiles`` (e.g. ``[p25, p50, p75,
    max]``). Time metrics are milliseconds; byte metrics are bytes.
    """

    quantiles: List[float] = Field(default_factory=list)
    duration: Optional[List[float]] = None
    gc_time: Optional[List[float]] = Field(None, alias="gcTime")
    scheduler_delay: Optional[List[float]] = Field(None, alias="schedulerDelay")
    peak_execution_memory: Optional[List[float]] = Field(
        None, alias="peakExecutionMemory"
    )
    input_bytes: Optional[List[float]] = Field(None, alias="inputBytes")
    output_bytes: Optional[List[float]] = Field(None, alias="outputBytes")
    shuffle_read_bytes: Optional[List[float]] = Field(None, alias="shuffleReadBytes")
    shuffle_write_bytes: Optional[List[float]] = Field(None, alias="shuffleWriteBytes")
    disk_bytes_spilled: Optional[List[float]] = Field(None, alias="diskBytesSpilled")
    memory_bytes_spilled: Optional[List[float]] = Field(
        None, alias="memoryBytesSpilled"
    )

    model_config = ConfigDict(populate_by_name=True)


class StageCompareSide(BaseModel):
    """One side of a stage comparison: stage-level metrics and task quantiles."""

    app: str
    stage_id: Optional[int] = Field(None, alias="stageId")
    attempt_id: Optional[int] = Field(None, alias="attemptId")
    status: Optional[str] = None
    description: Optional[str] = None
    duration: int = 0  # milliseconds (wall time, submission -> completion)
    tasks: int = 0
    failed_tasks: int = Field(0, alias="failedTasks")
    input_bytes: int = Field(0, alias="inputBytes")
    output_bytes: int = Field(0, alias="outputBytes")
    shuffle_read_bytes: int = Field(0, alias="shuffleReadBytes")
    shuffle_write_bytes: int = Field(0, alias="shuffleWriteBytes")
    disk_bytes_spilled: int = Field(0, alias="diskBytesSpilled")
    memory_bytes_spilled: int = Field(0, alias="memoryBytesSpilled")
    jvm_gc_time: int = Field(0, alias="jvmGcTime")  # milliseconds
    task_quantiles: Optional[StageTaskQuantiles] = Field(None, alias="taskQuantiles")

    model_config = ConfigDict(populate_by_name=True)


class StageComparison(BaseModel):
    """Metrics and task-quantile diff between two stages."""

    a: StageCompareSide
    b: StageCompareSide

    model_config = ConfigDict(populate_by_name=True)


class FailedTask(BaseModel):
    """A single failed task with its error message.

    Curated subset of the raw task payload focused on failure investigation;
    the heavy per-task metrics are intentionally omitted.
    """

    task_id: Optional[int] = Field(None, alias="taskId")
    attempt: Optional[int] = None
    executor_id: Optional[str] = Field(None, alias="executorId")
    host: Optional[str] = None
    status: Optional[str] = None
    error_message: Optional[str] = Field(None, alias="errorMessage")

    model_config = ConfigDict(populate_by_name=True)


class StageTask(BaseModel):
    """One task with flat metrics, without accumulator updates or executor log links."""

    task_id: Optional[int] = Field(None, alias="taskId")
    index: Optional[int] = None
    partition_id: Optional[int] = Field(None, alias="partitionId")
    attempt: Optional[int] = None
    status: Optional[str] = None
    speculative: Optional[bool] = None
    executor_id: Optional[str] = Field(None, alias="executorId")
    host: Optional[str] = None
    task_locality: Optional[str] = Field(None, alias="taskLocality")
    launch_time: Optional[str] = Field(None, alias="launchTime")
    duration: Optional[int] = None
    scheduler_delay: Optional[int] = Field(None, alias="schedulerDelay")
    getting_result_time: Optional[int] = Field(None, alias="gettingResultTime")
    executor_deserialize_time: Optional[int] = Field(
        None, alias="executorDeserializeTime"
    )
    executor_run_time: Optional[int] = Field(None, alias="executorRunTime")
    executor_cpu_time_ns: Optional[int] = Field(None, alias="executorCpuTimeNs")
    jvm_gc_time: Optional[int] = Field(None, alias="jvmGcTime")
    result_serialization_time: Optional[int] = Field(
        None, alias="resultSerializationTime"
    )
    result_size: Optional[int] = Field(None, alias="resultSize")
    peak_execution_memory: Optional[int] = Field(None, alias="peakExecutionMemory")
    memory_bytes_spilled: Optional[int] = Field(None, alias="memoryBytesSpilled")
    disk_bytes_spilled: Optional[int] = Field(None, alias="diskBytesSpilled")
    input_bytes: Optional[int] = Field(None, alias="inputBytes")
    input_records: Optional[int] = Field(None, alias="inputRecords")
    output_bytes: Optional[int] = Field(None, alias="outputBytes")
    output_records: Optional[int] = Field(None, alias="outputRecords")
    shuffle_read_bytes: Optional[int] = Field(None, alias="shuffleReadBytes")
    shuffle_remote_bytes_read: Optional[int] = Field(
        None, alias="shuffleRemoteBytesRead"
    )
    shuffle_read_records: Optional[int] = Field(None, alias="shuffleReadRecords")
    shuffle_fetch_wait_time: Optional[int] = Field(None, alias="shuffleFetchWaitTime")
    shuffle_write_bytes: Optional[int] = Field(None, alias="shuffleWriteBytes")
    shuffle_write_records: Optional[int] = Field(None, alias="shuffleWriteRecords")
    shuffle_write_time_ns: Optional[int] = Field(None, alias="shuffleWriteTimeNs")
    error_message: Optional[str] = Field(None, alias="errorMessage")
    error_message_truncated: bool = Field(False, alias="errorMessageTruncated")

    model_config = ConfigDict(populate_by_name=True)
