package cmd

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/util"
	"github.com/spf13/cobra"
)

type stageAggregation struct {
	Count        int
	Tasks        int
	Duration     time.Duration
	InputBytes   int64
	ShuffleRead  int64
	ShuffleWrite int64
	SpillDisk    int64
	GCTime       int64
}

func aggStages(stages []client.StageData, jobStageIDs map[int]bool) stageAggregation {
	var a stageAggregation
	seen := map[int]bool{}
	for _, s := range stages {
		sid := util.Deref(s.StageId)
		if (jobStageIDs != nil && !jobStageIDs[sid]) || seen[sid] {
			continue
		}
		// A skipped stage reused an earlier stage's shuffle output and never ran,
		// though it still reports the task count it would have had.
		if util.Deref(s.Status) == client.StageDataStatusSKIPPED {
			continue
		}
		seen[sid] = true
		a.Count++
		a.Tasks += util.Deref(s.NumTasks)
		a.Duration += stageDuration(s)
		a.InputBytes += util.Deref(s.InputBytes)
		a.ShuffleRead += util.Deref(s.ShuffleReadBytes)
		a.ShuffleWrite += util.Deref(s.ShuffleWriteBytes)
		a.SpillDisk += util.Deref(s.DiskBytesSpilled)
		a.GCTime += util.Deref(s.JvmGcTime)
	}
	return a
}

func stageIDsFromJobs(jobs []client.Job) map[int]bool {
	m := map[int]bool{}
	for _, j := range jobs {
		if j.StageIds != nil {
			for _, id := range *j.StageIds {
				m[id] = true
			}
		}
	}
	return m
}

func requireAppID(cmd *cobra.Command, args []string) error {
	if appID == "" {
		return fmt.Errorf("required flag \"app-id\" not set")
	}
	if attemptID != "" {
		appID = appID + "/" + attemptID
	}
	return nil
}

func newClient(opts ...util.Option) (client.ClientWithResponsesInterface, error) {
	if len(opts) == 0 {
		opts = []util.Option{util.WithTimeout(timeout), util.WithServer(serverName)}
	}
	return util.NewSHSClient(configPath, opts...)
}

func validateLimit(limit int) error {
	if limit < 0 {
		return fmt.Errorf("invalid --limit %d: must be >= 0 (0 for all)", limit)
	}
	return nil
}

func validateSortBy(sortBy string, allowed ...string) error {
	if sortBy == "" || slices.Contains(allowed, sortBy) {
		return nil
	}
	return fmt.Errorf("invalid --sort %q: expected one of %s", sortBy, strings.Join(allowed, ", "))
}
