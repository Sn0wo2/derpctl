package traffic

import (
	"net/netip"

	"tailscale.com/types/key"
)

type Gate interface {
	OpenRelay(nodes [2]key.NodePublic, addrs [2]netip.AddrPort) Flow
}

type Flow interface {
	Forward(sender, bytes int) bool
	Closed() bool
	Close()
}
