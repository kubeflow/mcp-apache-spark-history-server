package cmd

import (
	"cmp"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/util"
	"github.com/spf13/cobra"
)

type rddRow struct {
	ID           int    `col:"ID"`
	Name         string `col:"NAME"`
	StorageLevel string `col:"STORAGE_LEVEL"`
	Cached       string `col:"CACHED"`
	Memory       string `col:"MEMORY"`
	Disk         string `col:"DISK"`
}

type rddDistributionRow struct {
	Address         string `col:"ADDRESS"`
	MemoryUsed      string `col:"MEMORY_USED"`
	MemoryRemaining string `col:"MEMORY_REMAINING"`
	DiskUsed        string `col:"DISK_USED"`
}

type rddPartitionRow struct {
	Block        string `col:"BLOCK"`
	StorageLevel string `col:"STORAGE_LEVEL"`
	Memory       string `col:"MEMORY"`
	Disk         string `col:"DISK"`
	Executors    string `col:"EXECUTORS"`
}

func newStorageCmd() *cobra.Command {
	var limit int
	var includeDistribution bool
	var includePartitions bool

	cmd := &cobra.Command{
		Use:     "storage [rddId]",
		Short:   "List or get cached RDDs and DataFrames for an application",
		Long:    "List cached (persisted) RDDs and DataFrames for an application, or get storage details for a single RDD by ID. Note: Spark History Server only reports cached blocks when spark.eventLog.logBlockUpdates.enabled=true; a live Spark UI always tracks them.",
		PreRunE: requireAppID,
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 1 {
				rddID, err := strconv.Atoi(args[0])
				if err != nil {
					return fmt.Errorf("invalid RDD ID: %s", args[0])
				}
				c, err := newClient()
				if err != nil {
					return err
				}
				return getStorageRDD(cmd, c, rddID, includeDistribution, includePartitions)
			}
			c, err := newClient()
			if err != nil {
				return err
			}
			return listStorageRDDs(cmd, c, limit, includeDistribution, includePartitions)
		},
	}

	cmd.Flags().IntVar(&limit, "limit", 20, "Max number of cached RDDs to return (0 for all)")
	cmd.Flags().BoolVar(&includeDistribution, "distribution", false, "Include per-executor memory and disk breakdown")
	cmd.Flags().BoolVar(&includePartitions, "partitions", false, "Include per-partition block details")
	return cmd
}

func rddSize(r client.RDDStorageInfo) int64 {
	return util.Deref(r.MemoryUsed) + util.Deref(r.DiskUsed)
}

func sortStorageRDDs(rdds []client.RDDStorageInfo) {
	slices.SortFunc(rdds, func(a, b client.RDDStorageInfo) int {
		if c := -cmp.Compare(rddSize(a), rddSize(b)); c != 0 {
			return c
		}
		return cmp.Compare(util.Deref(a.Id), util.Deref(b.Id))
	})
}

func trimRDDStorage(r client.RDDStorageInfo, includeDistribution, includePartitions bool) client.RDDStorageInfo {
	if !includeDistribution {
		r.DataDistribution = nil
	}
	if !includePartitions {
		r.Partitions = nil
	}
	return r
}

func listStorageRDDs(cmd *cobra.Command, c client.ClientWithResponsesInterface, limit int, includeDistribution, includePartitions bool) error {
	resp, err := c.ListStorageRDDsWithResponse(cmd.Context(), appID)
	if err != nil {
		return err
	}
	body, err := util.CheckResponse(resp.JSON200, resp.HTTPResponse.Status)
	if err != nil {
		return err
	}

	rdds := *body
	sortStorageRDDs(rdds)
	rdds, total := util.ApplyLimit(rdds, limit)

	for i := range rdds {
		rdds[i] = trimRDDStorage(rdds[i], includeDistribution, includePartitions)
	}

	return util.PrintOutput(cmd.OutOrStdout(), rdds, outputFmt, func(w io.Writer) error {
		rows := make([]rddRow, len(rdds))
		for i, r := range rdds {
			rows[i] = rddRow{
				ID:           util.Deref(r.Id),
				Name:         util.Deref(r.Name),
				StorageLevel: util.Deref(r.StorageLevel),
				Cached:       fmt.Sprintf("%d/%d", util.Deref(r.NumCachedPartitions), util.Deref(r.NumPartitions)),
				Memory:       util.DerefBytes(r.MemoryUsed),
				Disk:         util.DerefBytes(r.DiskUsed),
			}
		}
		if err := util.PrintTable(w, rows); err != nil {
			return err
		}
		util.PrintLimitFooter(w, limit, total, "cached RDDs")
		return nil
	})
}

func getStorageRDD(cmd *cobra.Command, c client.ClientWithResponsesInterface, rddID int, includeDistribution, includePartitions bool) error {
	resp, err := c.GetStorageRDDWithResponse(cmd.Context(), appID, rddID)
	if err != nil {
		return err
	}
	body, err := util.CheckResponse(resp.JSON200, resp.HTTPResponse.Status)
	if err != nil {
		return err
	}

	r := trimRDDStorage(*body, includeDistribution, includePartitions)

	return util.PrintOutput(cmd.OutOrStdout(), r, outputFmt, func(w io.Writer) error {
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		_, _ = fmt.Fprintf(tw, "RDD ID:\t%d\n", util.Deref(r.Id))
		_, _ = fmt.Fprintf(tw, "Name:\t%s\n", util.Deref(r.Name))
		_, _ = fmt.Fprintf(tw, "Storage Level:\t%s\n", util.Deref(r.StorageLevel))
		_, _ = fmt.Fprintf(tw, "Cached Partitions:\t%d / %d\n", util.Deref(r.NumCachedPartitions), util.Deref(r.NumPartitions))
		_, _ = fmt.Fprintf(tw, "Memory Used:\t%s\n", util.DerefBytes(r.MemoryUsed))
		_, _ = fmt.Fprintf(tw, "Disk Used:\t%s\n", util.DerefBytes(r.DiskUsed))
		if err := tw.Flush(); err != nil {
			return err
		}

		if includeDistribution && r.DataDistribution != nil && len(*r.DataDistribution) > 0 {
			_, _ = fmt.Fprintln(w, "\nData Distribution:")
			distRows := make([]rddDistributionRow, len(*r.DataDistribution))
			for i, d := range *r.DataDistribution {
				distRows[i] = rddDistributionRow{
					Address:         util.Deref(d.Address),
					MemoryUsed:      util.DerefBytes(d.MemoryUsed),
					MemoryRemaining: util.DerefBytes(d.MemoryRemaining),
					DiskUsed:        util.DerefBytes(d.DiskUsed),
				}
			}
			if err := util.PrintTable(w, distRows); err != nil {
				return err
			}
		}

		if includePartitions && r.Partitions != nil && len(*r.Partitions) > 0 {
			_, _ = fmt.Fprintln(w, "\nPartitions:")
			partRows := make([]rddPartitionRow, len(*r.Partitions))
			for i, p := range *r.Partitions {
				execs := ""
				if p.Executors != nil {
					execs = strings.Join(*p.Executors, ",")
				}
				partRows[i] = rddPartitionRow{
					Block:        util.Deref(p.BlockName),
					StorageLevel: util.Deref(p.StorageLevel),
					Memory:       util.DerefBytes(p.MemoryUsed),
					Disk:         util.DerefBytes(p.DiskUsed),
					Executors:    execs,
				}
			}
			if err := util.PrintTable(w, partRows); err != nil {
				return err
			}
		}

		return nil
	})
}
