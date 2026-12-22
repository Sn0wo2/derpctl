package cli

import (
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/veynu/nodus"

	"github.com/Sn0wo2/derpctl/internal/control"
	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/manager"
	"github.com/Sn0wo2/derpctl/internal/syncer"
)

func newManagerCmd(app *nodus.Context) *cobra.Command {
	var cfg manager.Config

	cmd := &cobra.Command{
		Use:   "manager",
		Short: "Run the manager: REST API, DERP map and worker control",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			cfg.Version = version

			return runPlugins(app, manager.New(cfg))
		},
	}

	bindManagerFlags(cmd.Flags(), &cfg, "sqlite://derpctl.db")

	return cmd
}

func bindManagerFlags(fs *pflag.FlagSet, cfg *manager.Config, defaultDB string) {
	fs.StringVar(&cfg.Listen, "listen", manager.DefaultListen, "manager listen address, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front): REST API, DERP map, metrics")
	fs.StringVar(&cfg.DB, "db", defaultDB, "database DSN, scheme://target (sqlite://path/to/file.db)")
	fs.StringVar(&cfg.AdminToken, "admin-token", "", "admin API token (generated and stored on first start when empty)")
	fs.StringVar(&cfg.MetricsToken, "metrics-token", "", "extra bearer token accepted on /metrics (the admin token always works)")
	fs.DurationVar(&cfg.ReadHeaderTimeout, "manager-read-header-timeout", manager.DefaultReadHeaderTimeout, "maximum time to read manager HTTP request headers")
	fs.DurationVar(&cfg.ShutdownTimeout, "manager-shutdown-timeout", manager.DefaultShutdownTimeout, "maximum time for graceful manager HTTP shutdown")
	fs.DurationVar(&cfg.HourlyRetention, "retention-hourly", hub.DefaultConfig.HourlyRetention, "keep hourly traffic buckets this long")
	fs.DurationVar(&cfg.DailyRetention, "retention-daily", hub.DefaultConfig.DailyRetention, "keep daily traffic buckets this long")
	fs.DurationVar(&cfg.SessionRetention, "retention-sessions", hub.DefaultConfig.SessionRetention, "keep closed connection sessions this long")
	fs.DurationVar(&cfg.ScheduleInterval, "schedule-interval", hub.DefaultConfig.ScheduleInterval, "interval between quota resets and retention cleanup checks")
	fs.DurationVar(&cfg.PolicyInterval, "policy-interval", hub.DefaultConfig.PolicyInterval, "interval between periodic policy recomputations")
	fs.DurationVar(&cfg.PolicyDebounce, "policy-debounce", hub.DefaultConfig.PolicyDebounce, "delay to coalesce policy changes before recomputing")
	fs.DurationVar(&cfg.Control.PullInterval, "control-pull-interval", control.DefaultConfig.PullInterval, "interval between control polls of each worker when nothing changed")
	fs.DurationVar(&cfg.Control.RequestTimeout, "control-request-timeout", control.DefaultConfig.RequestTimeout, "maximum time for each control request to a worker")
	fs.DurationVar(&cfg.Sync.PollInterval, "sync-poll-interval", syncer.DefaultConfig.PollInterval, "interval between checks for due sync sources")
	fs.DurationVar(&cfg.Sync.RequestTimeout, "sync-request-timeout", syncer.DefaultConfig.RequestTimeout, "maximum time for each HTTP request to a sync source")
	fs.DurationVar(&cfg.ManualSyncTimeout, "sync-manual-timeout", manager.DefaultManualSyncTimeout, "maximum time for a manually triggered source sync")
}
