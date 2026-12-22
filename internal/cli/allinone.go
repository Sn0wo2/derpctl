package cli

import (
	"crypto/rand"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"

	"github.com/spf13/cobra"
	"github.com/veynu/nodus"

	"github.com/Sn0wo2/derpctl/internal/manager"
	"github.com/Sn0wo2/derpctl/internal/netx"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/worker"
)

func newAllInOneCmd(app *nodus.Context) *cobra.Command {
	var (
		dataDir string
		mcfg    manager.Config
		wcfg    worker.Config
		spec    store.Worker
	)

	cmd := &cobra.Command{
		Use:   "all-in-one",
		Short: "Run the manager and one embedded DERP + STUN worker in a single process",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := os.MkdirAll(dataDir, 0o700); err != nil {
				return err
			}

			if !cmd.Flags().Changed("db") {
				mcfg.DB = "sqlite://" + filepath.Join(dataDir, "derpctl.db")
			}

			mcfg.Version = version
			wcfg.Version = version
			wcfg.DataDir = filepath.Join(dataDir, "worker")

			spec.Name = "local"
			spec.Enabled = true
			spec.RelayEnabled = wcfg.RelayEnabled
			spec.RelayPort = int(wcfg.RelayPort)
			spec.RelayControlURL = wcfg.RelayControlURL
			spec.RelayHostname = wcfg.RelayHostname
			spec.RelayTags = wcfg.RelayTags
			spec.RelayStatic = wcfg.RelayStaticEndpoints

			if !cmd.Flags().Changed("stun-port") {
				if wcfg.STUNListen == "" {
					spec.STUNPort = -1
				} else if _, p, err := net.SplitHostPort(wcfg.STUNListen); err == nil {
					if port, err := strconv.Atoi(p); err == nil && port != 3478 {
						spec.STUNPort = port
					}
				}
			}

			wcfg.APIToken = "dctl_w_" + rand.Text()

			m := manager.New(mcfg)

			w, err := worker.New(wcfg)
			if err != nil {
				return err
			}

			register := nodus.Func(func(*nodus.Context) error {
				spec.APIURL, spec.APIToken = wcfg.Listen, wcfg.APIToken
				if !netx.IsUnix(wcfg.Listen) {
					host, port, _ := net.SplitHostPort(w.Addr())
					if ip, err := netip.ParseAddr(host); err != nil || ip.IsUnspecified() {
						host = "127.0.0.1"
					}

					spec.APIURL = "http://" + net.JoinHostPort(host, port)
				}

				return m.EnsureWorker(spec)
			})

			return runPlugins(app, m, w, register)
		},
	}

	fs := cmd.Flags()
	fs.StringVar(&dataDir, "data-dir", "derpctl-data", "directory for the database and the embedded worker state")
	bindManagerFlags(fs, &mcfg, "")
	fs.StringVar(&wcfg.Listen, "derp-listen", worker.DefaultConfig.Listen, "DERP listen address of the embedded worker, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front)")
	bindWorkerServeFlags(fs, &wcfg)
	fs.StringVar(&spec.HostName, "hostname", "", "public hostname or IP clients connect to, as advertised in the DERP map (required)")
	fs.IntVar(&spec.RegionID, "region-id", 0, "DERP region id (>= 900; 0 picks the lowest free one)")
	fs.StringVar(&spec.RegionCode, "region-code", "", "DERP region code")
	fs.StringVar(&spec.RegionName, "region-name", "", "DERP region name")
	fs.StringVar(&spec.IPv4, "ipv4", "", "public IPv4 advertised in the DERP map (optional)")
	fs.StringVar(&spec.IPv6, "ipv6", "", "public IPv6 advertised in the DERP map (optional)")
	fs.IntVar(&spec.DERPPort, "derp-port", 0, "public DERP port advertised in the DERP map, the one the reverse proxy listens on (0 = 443)")
	fs.IntVar(&spec.STUNPort, "stun-port", 0, "STUN port advertised in the DERP map (default derived from --stun-listen)")
	fs.BoolVar(&spec.CanPort80, "can-port80", false, "advertise that the node answers HTTP on port 80")

	_ = cmd.MarkFlagRequired("hostname")

	return cmd
}
