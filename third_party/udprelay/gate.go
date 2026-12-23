package udprelay

import (
	"net/netip"

	"tailscale.com/types/key"
)

// Gate opens a relay flow between two nodes, or returns nil when the flow is
// not allowed by policy.
type Gate interface {
	OpenRelay(nodes [2]key.NodePublic, addrs [2]netip.AddrPort) Flow
}

// Flow relays bytes between the two endpoints of an open relay.
type Flow interface {
	Forward(sender, bytes int) bool
	Closed() bool
	Close()
}
