package cmd

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/util"
)

func TestFetchSQLStages_KeepsAllAttempts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
			{"stageId": 2, "attemptId": 0, "status": "COMPLETE", "numTasks": 30},
			{"stageId": 1, "attemptId": 1, "status": "COMPLETE", "numTasks": 4},
			{"stageId": 1, "attemptId": 0, "status": "COMPLETE", "numTasks": 200}
		]`))
	}))
	defer srv.Close()
	c, err := client.NewClientWithResponses(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	stages, err := fetchSQLStages(context.Background(), c, []client.Job{{StageIds: &[]int{1}}})
	if err != nil {
		t.Fatal(err)
	}

	tasks := map[int]int{}
	for _, s := range stages {
		tasks[util.Deref(s.AttemptId)] = util.Deref(s.NumTasks)
	}
	if len(stages) != 2 || tasks[0] != 200 || tasks[1] != 4 {
		t.Errorf("got %d stages with tasks by attempt %v; want attempts 0 and 1 of stage 1", len(stages), tasks)
	}
}

func TestStripInitialPlans(t *testing.T) {
	tests := []struct {
		name string
		plan string
		want string
	}{
		{
			name: "simple",
			plan: `AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage (13)
   +- * HashAggregate (12)
      +- AQEShuffleRead (11)
+- == Initial Plan ==
   HashAggregate (21)
   +- Exchange (20)
      +- HashAggregate (19)`,
			want: `AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage (13)
   +- * HashAggregate (12)
      +- AQEShuffleRead (11)`,
		},
		{
			name: "nested subquery",
			plan: `AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage (13)
   +- Subquery
      +- AdaptiveSparkPlan isFinalPlan=true
         +- == Final Plan ==
            SomeNode (1)
         +- == Initial Plan ==
            OtherNode (2)
+- == Initial Plan ==
   HashAggregate (21)
   +- Exchange (20)`,
			want: `AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage (13)
   +- Subquery
      +- AdaptiveSparkPlan isFinalPlan=true
         +- == Final Plan ==
            SomeNode (1)`,
		},
		{
			name: "no initial plan",
			plan: `AdaptiveSparkPlan isFinalPlan=false
+- SomeNode (1)
   +- OtherNode (2)`,
			want: `AdaptiveSparkPlan isFinalPlan=false
+- SomeNode (1)
   +- OtherNode (2)`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := stripInitialPlans(tt.plan); got != tt.want {
				t.Errorf("got:\n%s\n\nwant:\n%s", got, tt.want)
			}
		})
	}
}
