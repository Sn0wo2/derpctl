package derpmap

import (
	"bytes"

	"go.yaml.in/yaml/v3"
	"tailscale.com/tailcfg"

	jsonx "github.com/Sn0wo2/derpctl/internal/common/json"
	"github.com/Sn0wo2/derpctl/internal/storage"
)

type Document struct {
	OmitDefaultRegions bool                            `json:",omitempty" yaml:"-"`
	Regions            map[tailcfg.DERPRegionID]Region `yaml:"regions"`
}

type Region struct {
	RegionID   tailcfg.DERPRegionID `yaml:"regionid"`
	RegionCode string               `yaml:"regioncode"`
	RegionName string               `json:",omitempty" yaml:"regionname,omitempty"`
	Nodes      []Node               `yaml:"nodes"`
}

type Node struct {
	Name             string               `yaml:"name"`
	RegionID         tailcfg.DERPRegionID `yaml:"regionid"`
	HostName         string               `yaml:"hostname"`
	IPv4             string               `json:",omitempty" yaml:"ipv4,omitempty"`
	IPv6             string               `json:",omitempty" yaml:"ipv6,omitempty"`
	STUNPort         int                  `json:",omitempty" yaml:"stunport,omitempty"`
	STUNOnly         bool                 `json:",omitempty" yaml:"stunonly,omitempty"`
	DERPPort         int                  `json:",omitempty" yaml:"derpport,omitempty"`
	CanPort80        bool                 `json:",omitempty" yaml:"canport80,omitempty"`
	CertName         string               `json:",omitempty" yaml:"certname,omitempty"`
	InsecureForTests bool                 `json:",omitempty" yaml:"insecurefortests,omitempty"`
}

func Build(workers []storage.Worker, omitDefaultRegions bool) *tailcfg.DERPMap {
	m := &tailcfg.DERPMap{Regions: make(map[tailcfg.DERPRegionID]*tailcfg.DERPRegion, len(workers)), OmitDefaultRegions: omitDefaultRegions}
	for _, w := range workers {
		if !w.Enabled {
			continue
		}

		id := tailcfg.DERPRegionID(w.RegionID)
		m.Regions[id] = &tailcfg.DERPRegion{RegionID: id, RegionCode: w.RegionCode, RegionName: w.RegionName, Nodes: []*tailcfg.DERPNode{{
			Name: id.String() + "a", RegionID: id, HostName: w.HostName, CertName: w.CertName, IPv4: w.IPv4, IPv6: w.IPv6,
			STUNPort: w.STUNPort, STUNOnly: w.STUNOnly, DERPPort: w.DERPPort, CanPort80: w.CanPort80, InsecureForTests: w.InsecureForTests,
		}}}
	}

	return m
}

func TailscalePolicy(m *tailcfg.DERPMap) ([]byte, error) {
	return jsonx.Marshal(struct {
		DERPMap Document `json:"derpMap"`
	}{Convert(m)})
}

func HeadscaleJSON(m *tailcfg.DERPMap) ([]byte, error) { return jsonx.Marshal(m) }

func HeadscaleYAML(m *tailcfg.DERPMap) ([]byte, error) {
	var buf bytes.Buffer

	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)

	if err := enc.Encode(Convert(m)); err != nil {
		return nil, err
	}

	if err := enc.Close(); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func Convert(m *tailcfg.DERPMap) Document {
	out := Document{OmitDefaultRegions: m.OmitDefaultRegions, Regions: make(map[tailcfg.DERPRegionID]Region, len(m.Regions))}
	for id, r := range m.Regions {
		nodes := make([]Node, len(r.Nodes))
		for i, n := range r.Nodes {
			nodes[i] = Node{Name: n.Name, RegionID: n.RegionID, HostName: n.HostName, IPv4: n.IPv4, IPv6: n.IPv6, STUNPort: n.STUNPort, STUNOnly: n.STUNOnly, DERPPort: n.DERPPort, CanPort80: n.CanPort80, CertName: n.CertName, InsecureForTests: n.InsecureForTests}
		}

		out.Regions[id] = Region{RegionID: r.RegionID, RegionCode: r.RegionCode, RegionName: r.RegionName, Nodes: nodes}
	}

	return out
}
