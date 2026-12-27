package config

import (
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
)

type ModbusRTUSlave struct {
	Enabled  bool   `json:"enabled"`
	Port     string `json:"port"`
	BaudRate int    `json:"baud_rate"`
	DataBits int    `json:"data_bits"`
	Parity   string `json:"parity"`
	StopBits int    `json:"stop_bits"`
	UnitID   int    `json:"unit_id"`
}
type OPCUAServer struct {
	Enabled        bool        `json:"enabled"`
	ListenAddr     string      `json:"listen_addr"`
	EndpointPath   string      `json:"endpoint_path"`
	SecurityMode   string      `json:"security_mode"`
	CertificateRef string      `json:"certificate_ref"`
	AllowAnonymous bool        `json:"allow_anonymous"`
	Nodes          []OPCUANode `json:"nodes"`
}
type OPCUANode struct {
	ID          string `json:"id"`
	SourcePoint string `json:"source_point"`
	DisplayName string `json:"display_name"`
}

func (v *validator) forwardingServices(b *Bundle) {
	r := b.ModbusRTUSlave
	if r.Enabled {
		check := func(ok bool, key string) {
			if !ok {
				v.fail("rtu_config", "modbus_rtu_slave."+key, "invalid %s", key)
			}
		}
		check(strings.TrimSpace(r.Port) != "", "port")
		check(r.BaudRate > 0 && r.BaudRate <= 4000000, "baud_rate")
		check(r.DataBits == 8, "data_bits")
		check(r.Parity == "N" || r.Parity == "O" || r.Parity == "E", "parity")
		check(r.StopBits == 1 || r.StopBits == 2, "stop_bits")
		check(r.UnitID >= 1 && r.UnitID <= 247, "unit_id")
		for _, c := range b.Channels {
			if c.Enabled && c.Serial != nil {
				a, _ := os.Stat(c.Serial.Device)
				d, _ := os.Stat(r.Port)
				if c.Serial.Device == r.Port || a != nil && d != nil && os.SameFile(a, d) {
					v.fail("port_conflict", "modbus_rtu_slave.port", "serial port used by channel %q", c.ID)
				}
			}
		}
	}
	addr := func(s, path string) (string, int) {
		h, p, e := net.SplitHostPort(s)
		n, err := strconv.Atoi(p)
		if e != nil || err != nil || n < 0 || n > 65535 {
			v.fail("listen_addr", path, "expected host:port")
		}
		return h, n
	}
	var tcp int
	if b.ModbusSlave.Enabled {
		_, tcp = addr(b.ModbusSlave.ListenAddr, "modbus_slave.listen_addr")
	}
	u := b.OPCUAServer
	if !u.Enabled {
		return
	}
	h, p := addr(u.ListenAddr, "opcua_server.listen_addr")
	if p != 0 && tcp == p {
		v.fail("port_conflict", "opcua_server.listen_addr", "port used by modbus_slave")
	}
	if net.ParseIP(h) == nil {
		v.fail("listen_addr", "opcua_server.listen_addr", "literal IP required")
	}
	if !strings.HasPrefix(u.EndpointPath, "/") || strings.ContainsAny(u.EndpointPath, "?# \r\n") {
		v.fail("endpoint_path", "opcua_server.endpoint_path", "expected absolute endpoint path")
	}
	switch u.SecurityMode {
	case "None":
		if !net.ParseIP(h).IsLoopback() || !u.AllowAnonymous {
			v.fail("security", "opcua_server.security_mode", "None requires anonymous loopback testing")
		}
	case "SignAndEncrypt":
		if !ValidCertificateRef(u.CertificateRef) {
			v.fail("security", "opcua_server.certificate_ref", "managed certificate name required")
		}
	default:
		v.fail("security", "opcua_server.security_mode", "unsupported security mode")
	}
	ids := map[string]bool{}
	for i, n := range u.Nodes {
		path := item("opcua_server.nodes", i)
		if strings.TrimSpace(n.ID) == "" || strings.HasPrefix(n.ID, "/") || strings.ContainsAny(n.ID, "\x00\r\n") || len(n.ID) > 4096 {
			v.fail("invalid_id", path+".id", "nonempty string required, leading slash reserved for folders")
		}
		if ids[n.ID] {
			v.fail("duplicate_id", path+".id", "duplicate node ID")
		}
		ids[n.ID] = true
		v.pointRef(n.SourcePoint, path+".source_point", nil)
	}
}

var certificateName = regexp.MustCompile("^[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,127}$")

func ValidCertificateRef(ref string) bool { return certificateName.MatchString(ref) }
