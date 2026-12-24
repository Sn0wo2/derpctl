// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package udprelay

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"sync"

	"tailscale.com/disco"
	"tailscale.com/feature"
	"tailscale.com/ipn"
	"tailscale.com/ipn/ipnext"
	"tailscale.com/ipn/localapi"
	"tailscale.com/net/udprelay/status"
	"tailscale.com/syncs"
	"tailscale.com/tailcfg"
	"tailscale.com/tailcfg/nodecap"
	"tailscale.com/tsd"
	"tailscale.com/types/key"
	"tailscale.com/types/logger"
	"tailscale.com/types/views"
	"tailscale.com/util/eventbus"
	"tailscale.com/wgengine/magicsock"
)

// featureName is the name of the feature implemented by this package.
// It is also the [extension] name and the log prefix.
const featureName = "relayserver"

func init() {
	if !feature.Register(featureName) {
		return
	}
	ipnext.RegisterExtension(featureName, newExtension)
	localapi.Register("debug-peer-relay-sessions", servePeerRelayDebugSessions)
}

// servePeerRelayDebugSessions is an HTTP handler for the Local API that
// returns debug/status information for peer relay sessions being relayed by
// this Tailscale node. It writes a JSON-encoded [status.ServerStatus] into the
// HTTP response, or returns an HTTP 405/500 with error text as the body.
func servePeerRelayDebugSessions(h *localapi.Handler, w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "GET required", http.StatusMethodNotAllowed)
		return
	}

	var e *extension
	if ok := h.LocalBackend().FindMatchingExtension(&e); !ok {
		http.Error(w, "peer relay server extension unavailable", http.StatusInternalServerError)
		return
	}

	st := e.serverStatus()
	j, err := json.Marshal(st)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal json: %v", err), http.StatusInternalServerError)
		return
	}
	w.Write(j)
}

// newExtension is an [ipnext.NewExtensionFn] that creates a new relay server
// extension. It is registered with [ipnext.RegisterExtension] if the package is
// imported.
func newExtension(logf logger.Logf, sb ipnext.SafeBackend) (ipnext.Extension, error) {
	source, ok := sb.(interface {
		DebugPeerDiscoKeys() map[key.NodePublic]key.DiscoPublic
	})
	if !ok {
		return nil, errors.New("relay peer identity lookup unavailable")
	}

	e := &extension{
		sys:   sb.Sys(),
		peers: source.DebugPeerDiscoKeys,
		logf:  logger.WithPrefix(logf, featureName+": "),
	}
	e.ec = sb.Sys().Bus.Get().Client("relayserver.extension")
	e.respPub = eventbus.Publish[magicsock.UDPRelayAllocResp](e.ec)
	eventbus.SubscribeFunc(e.ec, e.onDERPMapView)
	eventbus.SubscribeFunc(e.ec, e.onAllocReq)
	extensions.Store(e.sys, e)

	return e, nil
}

var listeners = struct {
	sync.Mutex
	ports map[uint16]*Server
}{ports: make(map[uint16]*Server)}

// extension is an [ipnext.Extension] managing the relay server on platforms
// that import this package.
type extension struct {
	sys     *tsd.System
	peers   func() map[key.NodePublic]key.DiscoPublic
	gate    Gate
	disco   key.DiscoPrivate
	logf    logger.Logf
	ec      *eventbus.Client
	respPub *eventbus.Publisher[magicsock.UDPRelayAllocResp]

	mu                            syncs.Mutex                 // guards the following fields
	shutdown                      bool                        // true if Shutdown() has been called
	rs                            *Server                     // nil when disabled
	port                          *uint16                     // ipn.Prefs.RelayServerPort, nil if disabled
	staticEndpoints               views.Slice[netip.AddrPort] // ipn.Prefs.RelayServerStaticEndpoints
	derpMapView                   tailcfg.DERPMapView         // latest seen over the eventbus
	hasNodeAttrDisableRelayServer bool                        // [tailcfg.NodeAttrDisableRelayServer]
}

// Name implements [ipnext.Extension].
func (e *extension) Name() string {
	return featureName
}

// Init implements [ipnext.Extension] by registering callbacks and providers
// for the duration of the extension's lifetime.
func (e *extension) Init(host ipnext.Host) error {
	profile, prefs := host.Profiles().CurrentProfileState()
	e.profileStateChanged(profile, prefs, false)
	host.Hooks().ProfileStateChange.Add(e.profileStateChanged)
	host.Hooks().OnSelfChange.Add(e.selfNodeViewChanged)
	return nil
}

func (e *extension) onDERPMapView(view tailcfg.DERPMapView) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.derpMapView = view
	if e.rs != nil {
		listeners.Lock()
		e.rs.members[e] = view
		if e.rs.discovery == e {
			e.rs.SetDERPMapView(view)
		}
		listeners.Unlock()
	}
}

func (e *extension) onAllocReq(req magicsock.UDPRelayAllocReq) {
	if req.Message == nil || req.RxFromNodeKey.IsZero() {
		return
	}

	a, b := req.Message.ClientDisco[0], req.Message.ClientDisco[1]
	if a == b || (req.RxFromDiscoKey != a && req.RxFromDiscoKey != b) {
		return
	}

	pair := key.NewSortedPairOfDiscoPublic(a, b)

	var nodes [2]key.NodePublic

	for node, disco := range e.peers() {
		for i, d := range pair.Get() {
			if disco != d {
				continue
			}

			if !nodes[i].IsZero() || (d == req.RxFromDiscoKey && node != req.RxFromNodeKey) {
				return
			}

			nodes[i] = node
		}
	}

	if nodes[0].IsZero() || nodes[1].IsZero() {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.shutdown || e.gate == nil {
		return
	}
	if e.rs == nil {
		if !e.relayServerShouldBeRunningLocked() {
			return
		}
		e.tryStartRelayServerLocked()
		if e.rs == nil {
			return
		}
	}
	se, err := e.rs.allocateEndpoint(pair, nodes, e.gate, e)
	if err != nil {
		e.logf("error allocating endpoint: %v", err)
		return
	}
	// Take a defensive stance around publishing from within an
	// [*eventbus.SubscribeFunc] by publishing from a separate goroutine. At the
	// time of writing (2025-11-21), publishing from within the
	// [*eventbus.SubscribeFunc] goroutine is potentially unsafe if publisher
	// and subscriber share a lock.
	go e.respPub.Publish(magicsock.UDPRelayAllocResp{
		ReqRxFromNodeKey:  req.RxFromNodeKey,
		ReqRxFromDiscoKey: req.RxFromDiscoKey,
		Message: &disco.AllocateUDPRelayEndpointResponse{
			Generation: req.Message.Generation,
			UDPRelayEndpoint: disco.UDPRelayEndpoint{
				ServerDisco:         se.ServerDisco,
				ClientDisco:         se.ClientDisco,
				LamportID:           se.LamportID,
				VNI:                 se.VNI,
				BindLifetime:        se.BindLifetime.Duration,
				SteadyStateLifetime: se.SteadyStateLifetime.Duration,
				AddrPorts:           se.AddrPorts,
			},
		},
	})
}

func (e *extension) tryStartRelayServerLocked() {
	listeners.Lock()
	defer listeners.Unlock()
	port := *e.port
	rs := listeners.ports[port]
	if rs == nil {
		var err error
		rs, err = NewServer(e.logf, port, false, e.sys.UserMetricsRegistry(), e.sys.ControlKnobs())
		if err != nil {
			e.logf("error initializing server: %v", err)
			return
		}
		rs.members = make(map[*extension]tailcfg.DERPMapView)
		rs.discovery = e
		rs.SetDERPMapView(e.derpMapView)
		if port != 0 {
			listeners.ports[port] = rs
		}
	}
	rs.members[e] = e.derpMapView
	e.disco = key.NewDisco()
	e.rs = rs
}

func (e *extension) relayServerShouldBeRunningLocked() bool {
	return !e.shutdown && e.port != nil && !e.hasNodeAttrDisableRelayServer
}

// handleRelayServerLifetimeLocked handles the lifetime of [e.rs].
func (e *extension) handleRelayServerLifetimeLocked() {
	if !e.relayServerShouldBeRunningLocked() {
		e.stopRelayServerLocked()
		return
	} else if e.rs != nil {
		return // already running
	}
	e.tryStartRelayServerLocked()
}

func (e *extension) selfNodeViewChanged(nodeView tailcfg.NodeView) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.hasNodeAttrDisableRelayServer = nodeView.HasCap(nodecap.DisableRelayServer)
	e.handleRelayServerLifetimeLocked()
}

func (e *extension) profileStateChanged(_ ipn.LoginProfileView, prefs ipn.PrefsView, sameNode bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.staticEndpoints = prefs.RelayServerStaticEndpoints()
	newPort, ok := prefs.RelayServerPort().GetOk()
	enableOrDisableServer := ok != (e.port != nil)
	portChanged := ok && e.port != nil && newPort != *e.port
	if enableOrDisableServer || portChanged || !sameNode {
		e.stopRelayServerLocked()
		e.port = nil
		if ok {
			e.port = new(newPort)
		}
	}
	e.handleRelayServerLifetimeLocked()
}

func (e *extension) stopRelayServerLocked() {
	rs := e.rs
	if rs == nil {
		return
	}
	e.rs = nil
	listeners.Lock()
	defer listeners.Unlock()
	delete(rs.members, e)
	if len(rs.members) == 0 {
		delete(listeners.ports, *e.port)
		rs.Close()
		return
	}
	if rs.discovery == e {
		for next, view := range rs.members {
			rs.discovery = next
			rs.SetDERPMapView(view)
			break
		}
	}
	rs.mu.Lock()
	defer rs.mu.Unlock()
	for k, ep := range rs.serverEndpointByDisco {
		if k.owner != e {
			continue
		}
		ep.mu.Lock()
		before := ep.stateLocked()
		ep.closed = true
		if ep.flow != nil {
			ep.flow.Close()
		}
		rs.metrics.updateEndpoint(before, endpointClosed)
		ep.mu.Unlock()
		rs.serverEndpointByVNI.Delete(ep.vni)
		delete(rs.serverEndpointByDisco, k)
	}
}

// Shutdown implements [ipnlocal.Extension].
func (e *extension) Shutdown() error {
	// [extension.mu] must not be held when closing the [eventbus.Client]. Close
	// blocks until all [eventbus.SubscribeFunc]'s have returned, and the ones
	// used in this package also acquire [extension.mu]. See #17894.
	extensions.Delete(e.sys)
	e.ec.Close()
	e.mu.Lock()
	defer e.mu.Unlock()
	e.shutdown = true
	e.stopRelayServerLocked()
	return nil
}

// serverStatus gathers and returns current peer relay server status information
// for this Tailscale node, and status of each peer relay session this node is
// relaying (if any).
func (e *extension) serverStatus() status.ServerStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	st := status.ServerStatus{
		UDPPort:  nil,
		Sessions: nil,
	}
	if e.rs == nil {
		return st
	}
	st.UDPPort = new(*e.port)
	st.Sessions = e.rs.sessions(e)
	return st
}

var extensions sync.Map

// Attach binds the relay gate used by the server to admit relay flows.
func Attach(sys *tsd.System, gate Gate) error {
	value, ok := extensions.Load(sys)
	if !ok {
		return errors.New("peer relay extension unavailable")
	}

	e, ok := value.(*extension)
	if !ok {
		return errors.New("peer relay extension has unexpected type")
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.shutdown || e.gate != nil || gate == nil {
		return errors.New("peer relay extension inactive or already attached")
	}

	e.gate = gate

	return nil
}
