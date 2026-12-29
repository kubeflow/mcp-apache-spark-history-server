package cmd

import (
	"fmt"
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

// aggStages sums metrics over every stage attempt, because a retry usually reruns
// only the missing tasks. Count is the number of distinct stages.
func aggStages(stages []client.StageData, jobStageIDs map[int]bool) stageAggregation {
	var a stageAggregation
	seen := map[int]bool{}
	for _, s := range stages {
		sid := util.Deref(s.StageId)
		if jobStageIDs != nil && !jobStageIDs[sid] {
			continue
		}
		// A skipped stage reused an earlier stage's shuffle output and never ran,
		// though it still reports the task count it would have had.
		if util.Deref(s.Status) == client.StageDataStatusSKIPPED {
			continue
		}
		seen[sid] = true
		a.Tasks += util.Deref(s.NumTasks)
		a.Duration += stageDuration(s)
		a.InputBytes += util.Deref(s.InputBytes)
		a.ShuffleRead += util.Deref(s.ShuffleReadBytes)
		a.ShuffleWrite += util.Deref(s.ShuffleWriteBytes)
		a.SpillDisk += util.Deref(s.DiskBytesSpilled)
		a.GCTime += util.Deref(s.JvmGcTime)
	}
	a.Count = len(seen)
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
