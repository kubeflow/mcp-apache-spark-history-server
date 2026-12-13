package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/util"
	"github.com/spf13/cobra"
)

func TestRDDSize(t *testing.T) {
	tests := []struct {
		name string
		rdd  client.RDDStorageInfo
		want int64
	}{
		{
			name: "memory and disk",
			rdd:  client.RDDStorageInfo{MemoryUsed: util.Ptr(int64(1024)), DiskUsed: util.Ptr(int64(2048))},
			want: 3072,
		},
		{
			name: "only memory",
			rdd:  client.RDDStorageInfo{MemoryUsed: util.Ptr(int64(512))},
			want: 512,
		},
		{
			name: "nil fields",
			rdd:  client.RDDStorageInfo{},
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := rddSize(tt.rdd); got != tt.want {
				t.Errorf("got %d, want %d", got, tt.want)
			}
		})
	}
}

func TestSortStorageRDDs(t *testing.T) {
	rdds := []client.RDDStorageInfo{
		{Id: util.Ptr(5), MemoryUsed: util.Ptr(int64(100)), DiskUsed: util.Ptr(int64(0))},
		{Id: util.Ptr(2), MemoryUsed: util.Ptr(int64(300)), DiskUsed: util.Ptr(int64(200))},
		{Id: util.Ptr(1), MemoryUsed: util.Ptr(int64(100)), DiskUsed: util.Ptr(int64(0))},
		{Id: util.Ptr(3), MemoryUsed: util.Ptr(int64(0)), DiskUsed: util.Ptr(int64(900))},
	}

	sortStorageRDDs(rdds)

	// largest (memory + disk) first, tie-broken by ID ascending
	wantOrder := []int{3, 2, 1, 5}
	for i, want := range wantOrder {
		if got := util.Deref(rdds[i].Id); got != want {
			t.Errorf("position %d: got RDD %d, want %d", i, got, want)
		}
	}
}

func TestTrimRDDStorage(t *testing.T) {
	dist := []client.RDDStorageInfo_DataDistribution_Item{{Address: util.Ptr("host1:1234")}}
	parts := []client.RDDStorageInfo_Partitions_Item{{BlockName: util.Ptr("rdd_1_0")}}
	base := client.RDDStorageInfo{
		Id:               util.Ptr(1),
		DataDistribution: &dist,
		Partitions:       &parts,
	}

	t.Run("drops both by default", func(t *testing.T) {
		got := trimRDDStorage(base, false, false)
		if got.DataDistribution != nil || got.Partitions != nil {
			t.Errorf("expected both DataDistribution and Partitions to be nil")
		}
	})

	t.Run("keeps distribution only", func(t *testing.T) {
		got := trimRDDStorage(base, true, false)
		if got.DataDistribution == nil {
			t.Errorf("expected DataDistribution to be kept")
		}
		if got.Partitions != nil {
			t.Errorf("expected Partitions to be nil")
		}
	})

	t.Run("keeps partitions only", func(t *testing.T) {
		got := trimRDDStorage(base, false, true)
		if got.DataDistribution != nil {
			t.Errorf("expected DataDistribution to be nil")
		}
		if got.Partitions == nil {
			t.Errorf("expected Partitions to be kept")
		}
	})

	t.Run("keeps both", func(t *testing.T) {
		got := trimRDDStorage(base, true, true)
		if got.DataDistribution == nil || got.Partitions == nil {
			t.Errorf("expected both DataDistribution and Partitions to be kept")
		}
	})
}

func TestListStorageRDDs(t *testing.T) {
	dist := []client.RDDStorageInfo_DataDistribution_Item{
		{Address: util.Ptr("10.0.0.1:7077"), MemoryUsed: util.Ptr(int64(2048))},
	}
	parts := []client.RDDStorageInfo_Partitions_Item{
		{BlockName: util.Ptr("rdd_7_0"), StorageLevel: util.Ptr("Memory Deserialized 1x Replicated")},
	}
	payload := []client.RDDStorageInfo{
		{
			Id:                  util.Ptr(1),
			Name:                util.Ptr("small_df"),
			StorageLevel:        util.Ptr("Memory Serialized"),
			NumCachedPartitions: util.Ptr(2),
			NumPartitions:       util.Ptr(4),
			MemoryUsed:          util.Ptr(int64(1024)),
			DiskUsed:            util.Ptr(int64(0)),
		},
		{
			Id:                  util.Ptr(7),
			Name:                util.Ptr("large_df"),
			StorageLevel:        util.Ptr("Memory Deserialized 1x Replicated"),
			NumCachedPartitions: util.Ptr(8),
			NumPartitions:       util.Ptr(8),
			MemoryUsed:          util.Ptr(int64(4096)),
			DiskUsed:            util.Ptr(int64(2048)),
			DataDistribution:    &dist,
			Partitions:          &parts,
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/applications/app-1/storage/rdd" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	}))
	defer srv.Close()

	c, err := client.NewClientWithResponses(srv.URL)
	if err != nil {
		t.Fatalf("NewClientWithResponses: %v", err)
	}

	prevAppID, prevFmt := appID, outputFmt
	t.Cleanup(func() {
		appID = prevAppID
		outputFmt = prevFmt
	})
	appID = "app-1"

	t.Run("table output sorted largest first with limit footer", func(t *testing.T) {
		outputFmt = "txt"
		var buf bytes.Buffer
		cmd := &cobra.Command{}
		cmd.SetContext(context.Background())
		cmd.SetOut(&buf)

		if err := listStorageRDDs(cmd, c, 1, false, false); err != nil {
			t.Fatalf("listStorageRDDs: %v", err)
		}
		out := buf.String()
		if !strings.Contains(out, "large_df") || !strings.Contains(out, "8/8") {
			t.Errorf("expected largest RDD in output, got:\n%s", out)
		}
		if strings.Contains(out, "small_df") {
			t.Errorf("expected small_df to be truncated by limit=1, got:\n%s", out)
		}
		if !strings.Contains(out, "Showing 1 of 2 cached RDDs") {
			t.Errorf("expected limit footer, got:\n%s", out)
		}
	})

	t.Run("json output strips distribution and partitions by default", func(t *testing.T) {
		outputFmt = "json"
		var buf bytes.Buffer
		cmd := &cobra.Command{}
		cmd.SetContext(context.Background())
		cmd.SetOut(&buf)

		if err := listStorageRDDs(cmd, c, 20, false, false); err != nil {
			t.Fatalf("listStorageRDDs: %v", err)
		}
		var got []client.RDDStorageInfo
		if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
			t.Fatalf("unmarshal json output: %v", err)
		}
		if len(got) != 2 || util.Deref(got[0].Id) != 7 {
			t.Fatalf("expected 2 RDDs sorted with ID 7 first, got %+v", got)
		}
		if got[0].DataDistribution != nil || got[0].Partitions != nil {
			t.Errorf("expected distribution and partitions to be omitted by default")
		}
	})
}

func TestGetStorageRDD(t *testing.T) {
	dist := []client.RDDStorageInfo_DataDistribution_Item{
		{
			Address:         util.Ptr("10.0.0.1:7077"),
			MemoryUsed:      util.Ptr(int64(2048)),
			MemoryRemaining: util.Ptr(int64(8192)),
			DiskUsed:        util.Ptr(int64(0)),
		},
	}
	execs := []string{"1", "2"}
	parts := []client.RDDStorageInfo_Partitions_Item{
		{
			BlockName:    util.Ptr("rdd_7_0"),
			StorageLevel: util.Ptr("Memory Deserialized"),
			MemoryUsed:   util.Ptr(int64(2048)),
			DiskUsed:     util.Ptr(int64(0)),
			Executors:    &execs,
		},
	}
	rdd := client.RDDStorageInfo{
		Id:                  util.Ptr(7),
		Name:                util.Ptr("cached_orders"),
		StorageLevel:        util.Ptr("Memory Deserialized"),
		NumCachedPartitions: util.Ptr(4),
		NumPartitions:       util.Ptr(4),
		MemoryUsed:          util.Ptr(int64(4096)),
		DiskUsed:            util.Ptr(int64(1024)),
		DataDistribution:    &dist,
		Partitions:          &parts,
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/applications/app-1/storage/rdd/7" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rdd)
	}))
	defer srv.Close()

	c, err := client.NewClientWithResponses(srv.URL)
	if err != nil {
		t.Fatalf("NewClientWithResponses: %v", err)
	}

	prevAppID, prevFmt := appID, outputFmt
	t.Cleanup(func() {
		appID = prevAppID
		outputFmt = prevFmt
	})
	appID = "app-1"
	outputFmt = "txt"

	t.Run("detail with distribution and partitions", func(t *testing.T) {
		var buf bytes.Buffer
		cmd := &cobra.Command{}
		cmd.SetContext(context.Background())
		cmd.SetOut(&buf)

		if err := getStorageRDD(cmd, c, 7, true, true); err != nil {
			t.Fatalf("getStorageRDD: %v", err)
		}
		out := buf.String()
		for _, want := range []string{"cached_orders", "4 / 4", "Data Distribution:", "10.0.0.1:7077", "Partitions:", "rdd_7_0", "1,2"} {
			if !strings.Contains(out, want) {
				t.Errorf("expected %q in output, got:\n%s", want, out)
			}
		}
	})

	t.Run("not found returns error", func(t *testing.T) {
		cmd := &cobra.Command{}
		cmd.SetContext(context.Background())
		if err := getStorageRDD(cmd, c, 999, false, false); err == nil {
			t.Errorf("expected error for missing RDD ID, got nil")
		}
	})
}

func TestNewStorageCmd_InvalidRDDID(t *testing.T) {
	prevAppID := appID
	t.Cleanup(func() { appID = prevAppID })
	appID = "app-1"

	cmd := newStorageCmd()
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	cmd.SetArgs([]string{"not-a-number"})
	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "invalid RDD ID") {
		t.Errorf("expected invalid RDD ID error, got: %v", err)
	}
}
