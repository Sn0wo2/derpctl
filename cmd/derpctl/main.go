package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common/cli"
	netx "github.com/Sn0wo2/derpctl/internal/common/netx"
	"github.com/Sn0wo2/derpctl/internal/core"
	"github.com/Sn0wo2/derpctl/internal/outbound"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/ordo"
	"github.com/Sn0wo2/ordo/format/env"
	"github.com/prometheus/client_golang/prometheus"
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

	snap, err := (ordo.Loader[Client]{
		Defaults: func() Client { return Client{Server: "http://127.0.0.1:8080", Output: "table"} },
		Layers:   []ordo.Formatter[Client]{env.New[Client]("DERPCTL_CLIENT_")},
	}).Load(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "derpctl:", err)
		os.Exit(1)
	}

	c := &snap.Value

	var logLevel, logFormat, logFile string

	root := &cobra.Command{
		Use:           "derpctl",
		Short:         "Self-hosted DERP server and manager for Tailscale and Headscale",
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			if err := cli.Env(cmd.Root().PersistentFlags(), "DERPCTL_"); err != nil {
				return err
			}

			cfg := caelum.DefaultConfig()
			cfg.Filter = strings.ToLower(cmp.Or(logLevel, "info"))
			cfg.CallerSkip = 2

			cfg.Writers = []caelum.Writer{{Format: caelum.Format(strings.ToLower(cmp.Or(logFormat, "compact"))), Target: caelum.WriterTargetStderr}}
			if logFile != "" {
				cfg.Writers = append(cfg.Writers, caelum.Writer{Format: caelum.FormatJSON, Target: caelum.WriterTargetFile, File: &caelum.FileConfig{Path: logFile, Rotation: caelum.RotationNone}})
			}

			if _, err := caelum.Init(cfg); err != nil {
				return err
			}

			if _, err := app.Register(lifecycle.CloseFunc(caelum.Close)); err != nil {
				return err
			}

			_, err := app.Provide(prometheus.NewRegistry())

			return err
		},
	}
	root.PersistentFlags().StringVar(&logLevel, "log-level", "info", "log level: error, warn, info, debug, trace")
	root.PersistentFlags().StringVar(&logFormat, "log-format", "compact", "console log format: compact, pretty, json")
	root.PersistentFlags().StringVar(&logFile, "log-file", "", "also write JSON logs to this file")

	run := func(plugins ...nodus.Plugin) error {
		for _, p := range plugins {
			if err := p.Enable(app); err != nil {
				return err
			}
		}

		<-app.Done()

		return nil
	}

	var mcfg core.ManagerConfig
	var relayPath string

	managerCmd := &cobra.Command{
		Use:   "manager",
		Short: "Run the manager: REST API, DERP map and worker control",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := cli.Env(cmd.Flags(), "DERPCTL_MANAGER_"); err != nil {
				return err
			}

			relays, err := outbound.LoadRelays(relayPath, "")
			if err != nil {
				return err
			}
			mcfg.Relays = relays
			mcfg.Version = version

			return run(core.NewManager(mcfg))
		},
	}
	bindManagerFlags(managerCmd.Flags(), &mcfg, "sqlite://derpctl.db")
	managerCmd.Flags().StringVar(&relayPath, "relay-config", "", "JSON file with per-user Tailscale OAuth bindings for device sync")

	var wcfg core.WorkerConfig

	workerCmd := &cobra.Command{
		Use:   "worker",
		Short: "Run a DERP + STUN worker, optionally controlled by a manager",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := cli.Env(cmd.Flags(), "DERPCTL_WORKER_"); err != nil {
				return err
			}

			wcfg.Version = version

			w, err := core.NewWorker(wcfg)
			if err != nil {
				return err
			}

			return run(w)
		},
	}
	workerFlags := workerCmd.Flags()
	workerFlags.StringVar(&wcfg.DataDir, "data-dir", "derpctl-worker", "directory for the DERP key, ledger and policy cache")
	workerFlags.StringVar(&wcfg.Listen, "listen", "127.0.0.1:8081", "DERP listen address, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front)")
	workerFlags.StringVar(&wcfg.APIToken, "api-token", "", "optional bearer token for /worker/v1 API and /metrics; both disabled if empty")
	bindWorkerFlags(workerFlags, &wcfg)

	var (
		dataDir string
		acfg    core.ManagerConfig
		awcfg   core.WorkerConfig
		spec    storage.Worker
	)

	allInOneCmd := &cobra.Command{
		Use:   "all-in-one",
		Short: "Run the manager and one embedded DERP + STUN worker in a single process",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := cli.Env(cmd.Flags(), "DERPCTL_MANAGER_", "DERPCTL_WORKER_"); err != nil {
				return err
			}

			if err := os.MkdirAll(dataDir, 0o700); err != nil {
				return err
			}

			if acfg.DB == "" {
				acfg.DB = "sqlite://" + filepath.Join(dataDir, "derpctl.db")
			}

			acfg.Version, awcfg.Version = version, version
			awcfg.DataDir = filepath.Join(dataDir, "worker")
			awcfg.APIToken = "dctl_w_" + rand.Text()
			spec.Name, spec.Enabled = "local", true

			if !cmd.Flags().Changed("stun-port") {
				if awcfg.STUNListen == "" {
					spec.STUNPort = -1
				} else if _, p, err := net.SplitHostPort(awcfg.STUNListen); err == nil {
					if port, err := strconv.Atoi(p); err == nil && port != 3478 {
						spec.STUNPort = port
					}
				}
			}

			w, err := core.NewWorker(awcfg)
			if err != nil {
				return err
			}

			acfg.Relays = w.Relays
			m := core.NewManager(acfg)
			register := nodus.Func(func(*nodus.Context) error {
				spec.APIURL, spec.APIToken = awcfg.Listen, awcfg.APIToken
				if !netx.IsUnix(awcfg.Listen) {
					host, port, _ := net.SplitHostPort(w.Addr())
					if ip, err := netip.ParseAddr(host); err != nil || ip.IsUnspecified() {
						host = "127.0.0.1"
					}

					spec.APIURL = "http://" + net.JoinHostPort(host, port)
				}

				return m.EnsureWorker(spec)
			})

			return run(m, w, register)
		},
	}
	allFlags := allInOneCmd.Flags()
	allFlags.StringVar(&dataDir, "data-dir", "derpctl-data", "directory for the database and the embedded worker state")
	bindManagerFlags(allFlags, &acfg, "")
	allFlags.StringVar(&awcfg.Listen, "derp-listen", "127.0.0.1:8081", "DERP listen address of the embedded worker, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front)")
	bindWorkerFlags(allFlags, &awcfg)
	allFlags.StringVar(&spec.HostName, "hostname", "", "public hostname or IP clients connect to, as advertised in the DERP map (required)")
	allFlags.IntVar(&spec.RegionID, "region-id", 0, "DERP region id (>= 900; 0 picks the lowest free one)")
	allFlags.StringVar(&spec.RegionCode, "region-code", "", "DERP region code")
	allFlags.StringVar(&spec.RegionName, "region-name", "", "DERP region name")
	allFlags.StringVar(&spec.IPv4, "ipv4", "", "public IPv4 advertised in the DERP map (optional)")
	allFlags.StringVar(&spec.IPv6, "ipv6", "", "public IPv6 advertised in the DERP map (optional)")
	allFlags.IntVar(&spec.DERPPort, "derp-port", 0, "public DERP port advertised in the DERP map, the one the reverse proxy listens on (0 = 443)")
	allFlags.IntVar(&spec.STUNPort, "stun-port", 0, "STUN port advertised in the DERP map (default derived from --stun-listen)")
	allFlags.BoolVar(&spec.CanPort80, "can-port80", false, "advertise that the node answers HTTP on port 80")

	_ = allInOneCmd.MarkFlagRequired("hostname")
	versionCmd := &cobra.Command{
		Use:   "version",
		Short: "Print the derpctl version",
		Args:  cobra.NoArgs,
		Run:   func(*cobra.Command, []string) { fmt.Println(version) },
	}
	root.AddCommand(managerCmd, workerCmd, allInOneCmd, versionCmd)

	root.AddCommand(NewAdminCmds(c)...)

	err = app.Do(func() error { return root.ExecuteContext(app) })
	err = errors.Join(err, app.Close())

	stop()

	if err != nil {
		fmt.Fprintln(os.Stderr, "derpctl:", err)
		os.Exit(1)
	}
}
