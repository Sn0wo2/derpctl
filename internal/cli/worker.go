package cli

import (
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/veynu/nodus"

	"github.com/Sn0wo2/derpctl/internal/worker"
)

func newWorkerCmd(app *nodus.Context) *cobra.Command {
	var cfg worker.Config

	cmd := &cobra.Command{
		Use:   "worker",
		Short: "Run a DERP + STUN worker, optionally controlled by a manager",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			cfg.Version = version

			w, err := worker.New(cfg)
			if err != nil {
				return err
			}

			return runPlugins(app, w)
		},
	}

	fs := cmd.Flags()
	fs.StringVar(&cfg.DataDir, "data-dir", "derpctl-worker", "directory for the DERP key, ledger and policy cache")
	fs.StringVar(&cfg.Listen, "listen", worker.DefaultConfig.Listen, "DERP listen address, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front)")
	fs.StringVar(&cfg.APIToken, "api-token", "", "optional bearer token for /worker/v1 API and /metrics; both disabled if empty")
	bindWorkerServeFlags(fs, &cfg)

	return cmd
}

func bindWorkerServeFlags(fs *pflag.FlagSet, cfg *worker.Config) {
	fs.StringVar(&cfg.STUNListen, "stun-listen", ":3478", "STUN UDP listen address (empty disables STUN)")
	fs.BoolVar(&cfg.RelayEnabled, "relay", false, "enable peer relay support; the manager decides whether this worker runs one")
	fs.Uint16Var(&cfg.RelayPort, "relay-port", 0, "peer relay UDP port (0 picks a random port)")
	fs.StringVar(&cfg.RelayAuthKey, "relay-auth-key", "", "auth key used to join the tailnet or Headscale as the relay node")
	fs.StringVar(&cfg.RelayControlURL, "relay-control-url", "", "control server URL, e.g. https://hs.example.com for Headscale (empty = Tailscale)")
	fs.StringVar(&cfg.RelayHostname, "relay-hostname", "", "node name of the relay in the tailnet")
	fs.StringVar(&cfg.RelayStateDir, "relay-state-dir", "", "relay node state directory (default <data-dir>/relay)")
	fs.StringSliceVar(&cfg.RelayTags, "relay-tags", nil, "tags advertised by the relay node, e.g. tag:relay")
	fs.StringSliceVar(&cfg.RelayStaticEndpoints, "relay-static-endpoint", nil, "public ip:port advertised as a relay candidate (repeatable)")
	fs.DurationVar(&cfg.FlushInterval, "flush-interval", worker.DefaultConfig.FlushInterval, "how often per-connection traffic deltas are persisted to the local ledger")
	fs.DurationVar(&cfg.SweepInterval, "worker-sweep-interval", worker.DefaultConfig.SweepInterval, "how often the worker disconnects devices with expired policy")
	fs.DurationVar(&cfg.TCPWriteTimeout, "tcp-write-timeout", worker.DefaultConfig.TCPWriteTimeout, "DERP TCP write timeout")
	fs.DurationVar(&cfg.ReadHeaderTimeout, "worker-read-header-timeout", worker.DefaultConfig.ReadHeaderTimeout, "worker HTTP request header read timeout")
}
