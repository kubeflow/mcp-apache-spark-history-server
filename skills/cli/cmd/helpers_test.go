package cmd

import (
	"strings"
	"testing"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/util"
	"github.com/spf13/cobra"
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

func TestValidateLimit(t *testing.T) {
	if err := validateLimit(0); err != nil {
		t.Errorf("limit 0 should be valid, got: %v", err)
	}
	if err := validateLimit(20); err != nil {
		t.Errorf("limit 20 should be valid, got: %v", err)
	}
	if err := validateLimit(-1); err == nil {
		t.Errorf("limit -1 should return an error")
	}
}

func TestValidateSortBy(t *testing.T) {
	if err := validateSortBy("", "duration", "id"); err != nil {
		t.Errorf("empty sortBy should be valid, got: %v", err)
	}
	if err := validateSortBy("duration", "duration", "id"); err != nil {
		t.Errorf("allowed sortBy should be valid, got: %v", err)
	}
	err := validateSortBy("bogus", "duration", "id")
	if err == nil || !strings.Contains(err.Error(), "duration, id") {
		t.Errorf("expected error listing allowed fields, got: %v", err)
	}
}

func TestListCommandsRejectInvalidSortAndLimit(t *testing.T) {
	prevAppID := appID
	t.Cleanup(func() { appID = prevAppID })
	appID = "app-1"

	cmds := []struct {
		name string
		new  func() *cobra.Command
	}{
		{"apps", newAppsCmd},
		{"jobs", newJobsCmd},
		{"stages", newStagesCmd},
		{"executors", newExecutorsCmd},
		{"sql", newSQLCmd},
	}

	for _, tc := range cmds {
		t.Run(tc.name+" negative limit", func(t *testing.T) {
			c := tc.new()
			c.SilenceUsage = true
			c.SilenceErrors = true
			c.SetArgs([]string{"--limit", "-1"})
			if err := c.Execute(); err == nil || !strings.Contains(err.Error(), "invalid --limit") {
				t.Errorf("%s: expected invalid --limit error, got: %v", tc.name, err)
			}
		})
		t.Run(tc.name+" invalid sort", func(t *testing.T) {
			c := tc.new()
			c.SilenceUsage = true
			c.SilenceErrors = true
			c.SetArgs([]string{"--sort", "bogus"})
			if err := c.Execute(); err == nil || !strings.Contains(err.Error(), "invalid --sort") {
				t.Errorf("%s: expected invalid --sort error, got: %v", tc.name, err)
			}
		})
	}
}
