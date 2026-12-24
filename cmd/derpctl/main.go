package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/core"
	"github.com/spf13/cobra"
	"github.com/veynu/nodus"
	"github.com/veynu/nodus/lifecycle"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	app := nodus.New(nodus.Options{Context: ctx}).WithErrorHandler(func(a *nodus.Context, err error) error {
		a.Stop(err)

		return err
	})

	root := &cobra.Command{
		Use:               "derpctl",
		Short:             "Self-hosted DERP server and HTTP client for Tailscale and Headscale",
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
		SilenceUsage:      true,
		SilenceErrors:     true,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			if cmd.Name() == cobra.ShellCompRequestCmd {
				return fmt.Errorf("unknown command %q", cmd.CalledAs())
			}

			return nil
		},
	}

	managerCmd := &cobra.Command{Use: "manager", Short: "Manage a worker through its HTTP API", Args: cobra.NoArgs}

	var client Client

	managerFlags := managerCmd.PersistentFlags()
	managerFlags.StringVar(&client.Server, "server", "http://127.0.0.1:8080", "worker admin API URL or unix:/path")
	managerFlags.StringVar(&client.Token, "admin-token", "", "worker admin token")
	managerFlags.StringVarP(&client.Output, "output", "o", "table", "output format: table or json")
	managerCmd.AddCommand(NewAdminCmds(&client)...)

	if err := applyEnv(managerFlags, "DERPCTL_MANAGER_"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	var cfg core.WorkerConfig

	spec := &cfg.Admin.Local
	workerCmd := &cobra.Command{
		Use: "worker", Aliases: []string{"all"}, Short: "Run DERP, STUN, relay and the private administration API", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := applyEnv(cmd.Flags(), "DERPCTL_WORKER_"); err != nil {
				return err
			}

			if _, err := caelum.Init(caelum.DefaultConfig()); err != nil {
				return err
			}

			if _, err := app.Register(lifecycle.CloseFunc(caelum.Close)); err != nil {
				return err
			}

			cfg.Version = version

			if strings.TrimSpace(spec.HostName) == "" {
				return errors.New("--hostname is required")
			}

			spec.Name, spec.Enabled = "local", true

			if !cmd.Flags().Changed("stun-port") {
				if cfg.STUNListen == "" {
					spec.STUNPort = -1
				} else if _, p, err := net.SplitHostPort(cfg.STUNListen); err == nil {
					if port, err := strconv.Atoi(p); err == nil && port != 3478 {
						spec.STUNPort = port
					}
				}
			}

			w, err := core.NewWorker(cfg)
			if err != nil {
				return err
			}

			if err := w.Enable(app); err != nil {
				return err
			}

			<-app.Done()

			return nil
		},
	}
	flags := workerCmd.Flags()
	flags.StringVar(&cfg.DataDir, "data-dir", "derpctl-data", "database, keys and relay state")
	bindAdminFlags(flags, &cfg.Admin)
	flags.StringVar(&cfg.Listen, "listen", core.DefaultWorkerConfig.Listen, "DERP listen address of the worker, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front)")
	bindWorkerFlags(flags, &cfg)
	flags.StringVar(&spec.HostName, "hostname", "", "public hostname or IP clients connect to, as advertised in the DERP map")
	flags.IntVar(&spec.RegionID, "region-id", 0, "DERP region id (>= 900; 0 picks the lowest free one)")
	flags.StringVar(&spec.RegionCode, "region-code", "", "DERP region code")
	flags.StringVar(&spec.RegionName, "region-name", "", "DERP region name")
	flags.StringVar(&spec.IPv4, "ipv4", "", "public IPv4 advertised in the DERP map (optional)")
	flags.StringVar(&spec.IPv6, "ipv6", "", "public IPv6 advertised in the DERP map (optional)")
	flags.IntVar(&spec.DERPPort, "derp-port", 0, "public DERP port advertised in the DERP map, the one the reverse proxy listens on (0 = 443)")
	flags.IntVar(&spec.STUNPort, "stun-port", 0, "STUN port advertised in the DERP map (default derived from --stun-listen)")
	flags.BoolVar(&spec.CanPort80, "can-port80", false, "advertise that the node answers HTTP on port 80")

	versionCmd := &cobra.Command{
		Use:   "version",
		Short: "Print the derpctl version",
		Args:  cobra.NoArgs,
		Run:   func(*cobra.Command, []string) { fmt.Println(version) },
	}
	root.AddCommand(workerCmd, managerCmd, versionCmd)

	err := app.Do(func() error { return root.ExecuteContext(app) })
	err = errors.Join(err, app.Close())

	stop()

	if err != nil {
		fmt.Fprintln(os.Stderr, "derpctl:", err)
		os.Exit(1)
	}
}
