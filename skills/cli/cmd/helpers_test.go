package cmd

import (
	"testing"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/util"
)

func TestAggStages_LeavesOutSkippedStages(t *testing.T) {
	stages := []client.StageData{
		{StageId: util.Ptr(1), Status: stageStatus("COMPLETE"), NumTasks: util.Ptr(4), ShuffleReadBytes: util.Ptr(int64(100))},
		{StageId: util.Ptr(2), Status: stageStatus("SKIPPED"), NumTasks: util.Ptr(200)},
		{StageId: util.Ptr(3), Status: stageStatus("FAILED"), NumTasks: util.Ptr(3), ShuffleReadBytes: util.Ptr(int64(50))},
	}

	a := aggStages(stages, nil)

	if a.Count != 2 || a.Tasks != 7 || a.ShuffleRead != 150 {
		t.Errorf("got %d stages, %d tasks, %d shuffle read; want 2, 7, 150", a.Count, a.Tasks, a.ShuffleRead)
	}
}

func TestAggStages_CountsAllAttemptsOfAStage(t *testing.T) {
	stages := []client.StageData{
		{StageId: util.Ptr(1), AttemptId: util.Ptr(1), Status: stageStatus("COMPLETE"), NumTasks: util.Ptr(4), ShuffleWriteBytes: util.Ptr(int64(10))},
		{StageId: util.Ptr(1), AttemptId: util.Ptr(0), Status: stageStatus("COMPLETE"), NumTasks: util.Ptr(200), ShuffleWriteBytes: util.Ptr(int64(500))},
	}

	a := aggStages(stages, map[int]bool{1: true})

	if a.Count != 1 || a.Tasks != 204 || a.ShuffleWrite != 510 {
		t.Errorf("got %d stages, %d tasks, %d shuffle write; want 1, 204, 510", a.Count, a.Tasks, a.ShuffleWrite)
	}
}

func TestAggStages_SkippedStageOfTheJobsIsNotCounted(t *testing.T) {
	stages := []client.StageData{
		{StageId: util.Ptr(1), Status: stageStatus("COMPLETE"), NumTasks: util.Ptr(4)},
		{StageId: util.Ptr(2), Status: stageStatus("SKIPPED"), NumTasks: util.Ptr(200)},
		{StageId: util.Ptr(3), Status: stageStatus("COMPLETE"), NumTasks: util.Ptr(8)},
	}

	a := aggStages(stages, map[int]bool{1: true, 2: true})

	if a.Count != 1 || a.Tasks != 4 {
		t.Errorf("got %d stages, %d tasks; want 1, 4", a.Count, a.Tasks)
	}
}
