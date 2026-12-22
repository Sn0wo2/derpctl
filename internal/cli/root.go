package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/veynu/nodus"

	"github.com/Sn0wo2/derpctl/internal/logx"
)

var version = "dev"

func Execute() int {
	var logOpts logx.Options

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	app := nodus.New(nodus.Options{Context: ctx})
	app = app.WithErrorHandler(func(_ *nodus.Context, err error) error {
		app.Stop(err)

		return err
	})

	root := &cobra.Command{
		Use:           "derpctl",
		Short:         "Self-hosted DERP server and manager for Tailscale and Headscale",
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			if err := applyEnv(cmd.Flags()); err != nil {
				return err
			}

			if err := logOpts.Enable(app); err != nil {
				return err
			}

			_, err := app.Provide(prometheus.NewRegistry())

			return err
		},
	}

	root.PersistentFlags().StringVar(&logOpts.Level, "log-level", "info", "log level: error, warn, info, debug, trace")
	root.PersistentFlags().StringVar(&logOpts.Format, "log-format", "compact", "console log format: compact, pretty, json")
	root.PersistentFlags().StringVar(&logOpts.File, "log-file", "", "also write JSON logs to this file")

	root.AddCommand(newManagerCmd(app), newWorkerCmd(app), newAllInOneCmd(app))
	root.AddCommand(&cobra.Command{
		Use:   "version",
		Short: "Print the derpctl version",
		Args:  cobra.NoArgs,
		Run:   func(*cobra.Command, []string) { fmt.Println(version) },
	})
	root.AddCommand(newAdminCmds()...)

	err := app.Do(func() error { return root.ExecuteContext(app) })

	err = errors.Join(err, app.Close())
	if err != nil {
		fmt.Fprintln(os.Stderr, "derpctl:", err)

		return 1
	}

	return 0
}

func runPlugins(app *nodus.Context, plugins ...nodus.Plugin) error {
	manager := nodus.NewManager(app)

	for i, plugin := range plugins {
		name := "plugin-" + strconv.Itoa(i)

		if err := manager.Register(name, plugin); err != nil {
			return err
		}

		if err := manager.Enable(name); err != nil {
			return err
		}
	}

	<-app.Done()

	return nil
}

func applyEnv(fs *pflag.FlagSet) error {
	var err error

	fs.VisitAll(func(f *pflag.Flag) {
		if f.Changed || err != nil {
			return
		}

		name := "DERPCTL_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v, ok := os.LookupEnv(name); ok {
			if setErr := fs.Set(f.Name, v); setErr != nil {
				err = fmt.Errorf("%s: %w", name, setErr)
			}
		}
	})

	return err
}
