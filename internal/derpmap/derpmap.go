package derpmap

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strconv"

	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

type Document struct {
	OmitDefaultRegions bool `json:",omitempty"`
	Regions            map[int]Region
}

type Region struct {
	RegionID   int
	RegionCode string
	RegionName string `json:",omitempty"`
	Nodes      []Node
}

type Node struct {
	Name             string
	RegionID         int
	HostName         string
	IPv4             string `json:",omitempty"`
	IPv6             string `json:",omitempty"`
	STUNPort         int    `json:",omitempty"`
	STUNOnly         bool   `json:",omitempty"`
	DERPPort         int    `json:",omitempty"`
	CanPort80        bool   `json:",omitempty"`
	CertName         string `json:",omitempty"`
	InsecureForTests bool   `json:",omitempty"`
}

func TailscalePolicy(workers []storage.Worker, omitDefaultRegions bool) ([]byte, error) {
	doc := Document{OmitDefaultRegions: omitDefaultRegions, Regions: make(map[int]Region, len(workers))}
	for _, w := range workers {
		doc.Regions[w.RegionID] = Region{
			RegionID: w.RegionID, RegionCode: w.RegionCode, RegionName: w.RegionName,
			Nodes: []Node{{
				Name: strconv.Itoa(w.RegionID) + "a", RegionID: w.RegionID, HostName: w.HostName, CertName: w.CertName,
				IPv4: w.IPv4, IPv6: w.IPv6, STUNPort: w.STUNPort, STUNOnly: w.STUNOnly, DERPPort: w.DERPPort, CanPort80: w.CanPort80, InsecureForTests: w.InsecureForTests,
			}},
		}
	}

	var buf bytes.Buffer

	enc := jsontext.NewEncoder(&buf, wire.JSONOptions, jsontext.EscapeForHTML(false), jsontext.WithIndent("  "))
	err := json.MarshalEncode(enc, struct {
		DERPMap Document `json:"derpMap"`
	}{doc})

	return buf.Bytes(), err
}
