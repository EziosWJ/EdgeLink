package config

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestForwardingChecks(t *testing.T) {
	b := fixture(t)
	b.ModbusSlave.Enabled = false
	b.ModbusSlave.Mappings[0].DataType = "float32"
	b.ModbusSlave.Mappings[1].Address = 1
	b.ModbusRTUSlave = ModbusRTUSlave{Enabled: true, Port: "/dev/ttyTEST", UnitID: 248, DataBits: 7, BaudRate: 9600, Parity: "N", StopBits: 1}
	b.Channels[0].Serial = &Serial{Device: b.ModbusRTUSlave.Port}
	issues := b.Validate()
	assertIssue(t, issues, "mapping_overlap", "modbus_slave.mappings[1].address", "error")
	assertIssue(t, issues, "rtu_config", "modbus_rtu_slave.unit_id", "error")
	assertIssue(t, issues, "port_conflict", "modbus_rtu_slave.port", "error")
	b.ModbusSlave.Enabled = true
	b.ModbusSlave.ListenAddr = "0.0.0.0:4840"
	b.ModbusSlave.Mappings[0].Address = 65535
	b.OPCUAServer = OPCUAServer{Enabled: true, ListenAddr: "0.0.0.0:4840", SecurityMode: "None", AllowAnonymous: true, EndpointPath: "/edgelink", Nodes: []OPCUANode{{ID: "n1", SourcePoint: "dev_meter.pt_voltage"}, {ID: "n1", SourcePoint: "dev_meter.missing"}}}
	issues = b.Validate()
	assertIssue(t, issues, "address_range", "modbus_slave.mappings[0].address", "error")
	assertIssue(t, issues, "port_conflict", "opcua_server.listen_addr", "error")
	assertIssue(t, issues, "security", "opcua_server.security_mode", "error")
	assertIssue(t, issues, "duplicate_id", "opcua_server.nodes[1].id", "error")
	assertIssue(t, issues, "missing_reference", "opcua_server.nodes[1].source_point", "error")
}
func TestForwardingExtensions(t *testing.T) {
	var b Bundle
	err := json.Unmarshal([]byte(`{"future":true,"modbus_slave":{"mappings":[{"id":"m1","access":"rw","vendor":9007199254740993,"control_binding":{"param_name":"abc","extra":1}},{"id":"m2"}]},"forward_targets":[{"id":"t1","http":{"vendor_token":"hidden"}}]}`), &b)
	if err != nil {
		t.Fatal(err)
	}
	rows := b.ModbusSlave.Mappings
	rows[0], rows[1] = rows[1], rows[0]
	data, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	s := string(data)
	for _, key := range []string{`"future":true`, `"vendor":9007199254740993`, `"extra":1`, `"vendor_token":"hidden"`, `"access":"rw"`} {
		if !strings.Contains(s, key) {
			t.Fatal(s)
		}
	}
	if strings.Index(s, `"vendor"`) < strings.Index(s, `"id":"m1"`) {
		t.Fatal(s)
	}
	redacted, _ := b.Export()
	if strings.Contains(string(redacted), "hidden") {
		t.Fatal("redaction")
	}
}
