package cmd

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/client"
	"github.com/kubeflow/mcp-apache-spark-history-server/skills/cli/util"
	"github.com/spf13/cobra"
)

// environmentSections maps each --section value to a function that copies only
// that section, in display order.
var environmentSections = []struct {
	key  string
	pick func(client.Environment) client.Environment
}{
	{"runtime", func(e client.Environment) client.Environment {
		return client.Environment{Runtime: e.Runtime}
	}},
	{"spark", func(e client.Environment) client.Environment {
		return client.Environment{SparkProperties: e.SparkProperties}
	}},
	{"system", func(e client.Environment) client.Environment {
		return client.Environment{SystemProperties: e.SystemProperties}
	}},
	{"hadoop", func(e client.Environment) client.Environment {
		return client.Environment{HadoopProperties: e.HadoopProperties}
	}},
	{"metrics", func(e client.Environment) client.Environment {
		return client.Environment{MetricsProperties: e.MetricsProperties}
	}},
	{"classpath", func(e client.Environment) client.Environment {
		return client.Environment{ClasspathEntries: e.ClasspathEntries}
	}},
	{"resource-profiles", func(e client.Environment) client.Environment {
		return client.Environment{ResourceProfiles: e.ResourceProfiles}
	}},
}

func environmentSectionKeys() string {
	keys := make([]string, len(environmentSections))
	for i, s := range environmentSections {
		keys[i] = s.key
	}
	return strings.Join(keys, "|")
}

func validateEnvironmentSection(section string) error {
	if section == "" {
		return nil
	}
	for _, s := range environmentSections {
		if s.key == section {
			return nil
		}
	}
	return fmt.Errorf("invalid --section %q (valid: %s)", section, environmentSectionKeys())
}

// filterEnvironment returns only the given section, or env itself if section is empty.
func filterEnvironment(env client.Environment, section string) client.Environment {
	for _, s := range environmentSections {
		if s.key == section {
			return s.pick(env)
		}
	}
	return env
}

func newEnvironmentCmd() *cobra.Command {
	var section string

	cmd := &cobra.Command{
		Use:     "environment",
		Short:   "Get environment info for an application",
		PreRunE: requireAppID,
		Aliases: []string{"env"},
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := validateEnvironmentSection(section); err != nil {
				return err
			}
			c, err := newClient()
			if err != nil {
				return err
			}
			return getEnvironment(cmd, c, section)
		},
	}

	cmd.Flags().StringVar(&section, "section", "", "Show specific section ("+environmentSectionKeys()+")")
	return cmd
}

func getEnvironment(cmd *cobra.Command, c client.ClientWithResponsesInterface, section string) error {
	resp, err := c.GetEnvironmentWithResponse(cmd.Context(), appID)
	if err != nil {
		return err
	}
	full, err := util.CheckResponse(resp.JSON200, resp.HTTPResponse.Status)
	if err != nil {
		return err
	}
	env := filterEnvironment(*full, section)

	return util.PrintOutput(cmd.OutOrStdout(), env, outputFmt, func(w io.Writer) error {
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)

		if env.Runtime != nil {
			_, _ = fmt.Fprintln(tw, "=== Runtime ===")
			_, _ = fmt.Fprintf(tw, "Java Home\t%s\n", util.Deref(env.Runtime.JavaHome))
			_, _ = fmt.Fprintf(tw, "Java Version\t%s\n", util.Deref(env.Runtime.JavaVersion))
			_, _ = fmt.Fprintf(tw, "Scala Version\t%s\n", util.Deref(env.Runtime.ScalaVersion))
			_, _ = fmt.Fprintln(tw)
		}

		sections := []struct {
			name string
			data *[][]string
		}{
			{"Spark Properties", env.SparkProperties},
			{"System Properties", env.SystemProperties},
			{"Hadoop Properties", env.HadoopProperties},
			{"Metrics Properties", env.MetricsProperties},
			{"Classpath Entries", env.ClasspathEntries},
		}

		for _, s := range sections {
			if s.data != nil && len(*s.data) > 0 {
				_, _ = fmt.Fprintf(tw, "=== %s ===\n", s.name)
				for _, pair := range *s.data {
					if len(pair) >= 2 {
						_, _ = fmt.Fprintf(tw, "%s\t%s\n", pair[0], pair[1])
					}
				}
				_, _ = fmt.Fprintln(tw)
			}
		}

		if profiles := util.Deref(env.ResourceProfiles); len(profiles) > 0 {
			_, _ = fmt.Fprintln(tw, "=== Resource Profiles ===")
			printResourceProfiles(tw, profiles)
			_, _ = fmt.Fprintln(tw)
		}

		return tw.Flush()
	})
}

func printResourceProfiles(w io.Writer, profiles []client.ResourceProfile) {
	_, _ = fmt.Fprintln(w, "PROFILE\tSCOPE\tRESOURCE\tAMOUNT\tDISCOVERY SCRIPT\tVENDOR")
	for _, p := range profiles {
		id := util.Deref(p.Id)
		executor, task := util.Deref(p.ExecutorResources), util.Deref(p.TaskResources)
		for _, name := range slices.Sorted(maps.Keys(executor)) {
			r := executor[name]
			_, _ = fmt.Fprintf(w, "%d\texecutor\t%s\t%d\t%s\t%s\n",
				id, name, util.Deref(r.Amount), util.Deref(r.DiscoveryScript), util.Deref(r.Vendor))
		}
		for _, name := range slices.Sorted(maps.Keys(task)) {
			_, _ = fmt.Fprintf(w, "%d\ttask\t%s\t%v\t\t\n", id, name, util.Deref(task[name].Amount))
		}
	}
}
