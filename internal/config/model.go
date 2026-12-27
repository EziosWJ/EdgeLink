// Package config models EdgeLink configuration bundles and checks publish constraints.
package config

import "encoding/json"

type Bundle struct {
	extra          *extensions
	ModbusRTUSlave ModbusRTUSlave   `json:"modbus_rtu_slave,omitzero"`
	OPCUAServer    OPCUAServer      `json:"opcua_server,omitzero"`
	SchemaVersion  int              `json:"schema_version"`
	Revision       int64            `json:"revision"`
	ExportedAt     string           `json:"exported_at,omitempty"`
	System         System           `json:"system"`
	Channels       []Channel        `json:"channels"`
	Templates      []DeviceTemplate `json:"templates"`
	Devices        []DeviceInstance `json:"devices"`
	Rules          []Rule           `json:"rules"`
	Scripts        []Script         `json:"scripts"`
	ForwardTargets []ForwardTarget  `json:"forward_targets"`
	ModbusSlave    ModbusSlave      `json:"modbus_slave"`
}

type System struct {
	NodeID               string `json:"node_id"`
	HistoryRetentionDays int    `json:"history_retention_days"`
	HistoryMaxMB         int64  `json:"history_max_mb"`
	ForwardQueueMaxMB    int64  `json:"forward_queue_max_mb"`
	DiagRingCapacity     int    `json:"diag_ring_capacity"`
}

type Channel struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Enabled bool     `json:"enabled"`
	Mode    string   `json:"mode"`
	Serial  *Serial  `json:"serial"`
	Network *Network `json:"network"`
	Timing  Timing   `json:"timing"`
}

type Serial struct {
	Device   string `json:"device"`
	BaudRate int    `json:"baud_rate"`
	DataBits int    `json:"data_bits"`
	Parity   string `json:"parity"`
	StopBits int    `json:"stop_bits"`
}

type Network struct {
	Host             string `json:"host"`
	Port             int    `json:"port"`
	ConnectTimeoutMS int    `json:"connect_timeout_ms,omitempty"`
	IdleTimeoutMS    int    `json:"idle_timeout_ms,omitempty"`
	StrictUDPSource  bool   `json:"strict_udp_source,omitempty"`
}

type Timing struct {
	InterTxGapMS           *int `json:"inter_tx_gap_ms,omitempty"`
	ReadTimeoutMS          int  `json:"read_timeout_ms,omitempty"`
	WriteTimeoutMS         int  `json:"write_timeout_ms,omitempty"`
	ReadRetries            *int `json:"read_retries,omitempty"`
	OfflineFailThreshold   int  `json:"offline_fail_threshold,omitempty"`
	OfflineProbeIntervalMS int  `json:"offline_probe_interval_ms,omitempty"`
	ReconnectBackoffMinMS  int  `json:"reconnect_backoff_min_ms,omitempty"`
	ReconnectBackoffMaxMS  int  `json:"reconnect_backoff_max_ms,omitempty"`
}

type DeviceTemplate struct {
	ID               string            `json:"id"`
	Version          string            `json:"version"`
	Name             string            `json:"name"`
	Description      string            `json:"description,omitempty"`
	Tasks            []Task            `json:"tasks"`
	Points           []Point           `json:"points"`
	VirtualPoints    []VirtualPoint    `json:"virtual_points"`
	ControlTemplates []ControlTemplate `json:"control_templates"`
	Rules            []Rule            `json:"rules"`
	Scripts          []Script          `json:"scripts"`
}

type StateRename struct {
	Script string `json:"script"`
	From   string `json:"from"`
	To     string `json:"to"`
}

type DeviceInstance struct {
	StateVersion    int           `json:"state_version,omitempty"`
	StateRenames    []StateRename `json:"state_renames,omitempty"`
	PackageVersion  string        `json:"package_version,omitempty"`
	ID              string        `json:"id"`
	Name            string        `json:"name"`
	Enabled         bool          `json:"enabled"`
	ChannelID       string        `json:"channel_id"`
	SlaveID         int           `json:"slave_id"`
	TemplateID      string        `json:"template_id"`
	TemplateVersion string        `json:"template_version"`
	Overrides       *Overrides    `json:"overrides,omitempty"`
}

type Overrides struct {
	TaskIntervalsMS map[string]int             `json:"task_intervals_ms,omitempty"`
	PointHistory    map[string]History         `json:"point_history,omitempty"`
	Params          map[string]json.RawMessage `json:"params,omitempty"`
}

type Task struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Mode         string `json:"mode"`
	IntervalMS   int    `json:"interval_ms,omitempty"`
	FunctionCode int    `json:"function_code"`
	StartAddress int    `json:"start_address"`
	Quantity     int    `json:"quantity"`
	Priority     string `json:"priority,omitempty"`
	Enabled      bool   `json:"enabled"`
}

type Point struct {
	ID              string            `json:"id"`
	Name            string            `json:"name"`
	TaskID          string            `json:"task_id"`
	Address         int               `json:"address"`
	DataType        string            `json:"data_type"`
	BitOffset       *int              `json:"bit_offset,omitempty"`
	ByteOrder       string            `json:"byte_order,omitempty"`
	ByteLen         int               `json:"byte_len,omitempty"`
	StringSwapBytes bool              `json:"string_swap_bytes,omitempty"`
	Scale           *float64          `json:"scale,omitempty"`
	Offset          float64           `json:"offset,omitempty"`
	Formula         string            `json:"formula,omitempty"`
	EnumMap         map[string]string `json:"enum_map,omitempty"`
	Unit            string            `json:"unit,omitempty"`
	MinValid        json.RawMessage   `json:"min_valid,omitempty"`
	MaxValid        json.RawMessage   `json:"max_valid,omitempty"`
	StaleAfterMS    int               `json:"stale_after_ms,omitempty"`
	History         *History          `json:"history,omitempty"`
}

type History struct {
	Policy        string          `json:"policy"`
	IntervalMS    int             `json:"interval_ms,omitempty"`
	Deadband      json.RawMessage `json:"deadband,omitempty"`
	MinIntervalMS int             `json:"min_interval_ms,omitempty"`
}

type VirtualPoint struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	DataType   string   `json:"data_type"`
	Source     string   `json:"source"`
	Expression string   `json:"expression,omitempty"`
	DependsOn  []string `json:"depends_on,omitempty"`
	History    *History `json:"history,omitempty"`
}

type ControlTemplate struct {
	ID            string         `json:"id"`
	Name          string         `json:"name"`
	Params        []ControlParam `json:"params"`
	Preconditions []Condition    `json:"preconditions"`
	ShowAsQuery   bool           `json:"show_as_query,omitempty"`
	// ScriptID delegates orchestration to an on_control script in the same
	// template. It excludes Steps and CleanupSteps.
	ScriptID     string        `json:"script_id,omitempty"`
	Steps        []ControlStep `json:"steps"`
	CleanupSteps []ControlStep `json:"cleanup_steps"`
}

type ControlParam struct {
	Name     string          `json:"name"`
	Type     string          `json:"type"`
	Required bool            `json:"required"`
	Label    string          `json:"label,omitempty"`
	Default  json.RawMessage `json:"default,omitempty"`
	Min      json.RawMessage `json:"min,omitempty"`
	Max      json.RawMessage `json:"max,omitempty"`
}

type ControlStep struct {
	ID              string     `json:"id"`
	Type            string     `json:"type"`
	FunctionCode    int        `json:"function_code,omitempty"`
	Address         *int       `json:"address,omitempty"`
	DataType        string     `json:"data_type,omitempty"`
	ValueExpr       string     `json:"value_expr,omitempty"`
	ExpectedExpr    string     `json:"expected_expr,omitempty"`
	Quantity        int        `json:"quantity,omitempty"`
	ReadFields      []Point    `json:"read_fields,omitempty"`
	ReadRetries     int        `json:"read_retries,omitempty"`
	ReadWindowMS    int        `json:"read_window_ms,omitempty"`
	TimeoutMS       int        `json:"timeout_ms,omitempty"`
	DelayMS         int        `json:"delay_ms,omitempty"`
	ConfirmRetries  int        `json:"confirm_retries,omitempty"`
	ConfirmWindowMS int        `json:"confirm_window_ms,omitempty"`
	Point           string     `json:"point,omitempty"`
	Condition       *Condition `json:"condition,omitempty"`
}

type Condition struct {
	Op                 string          `json:"op"`
	Point              string          `json:"point,omitempty"`
	Value              json.RawMessage `json:"value,omitempty"`
	Children           []Condition     `json:"children,omitempty"`
	AllowNonGood       bool            `json:"allow_non_good,omitempty"`
	RequireGoodQuality *bool           `json:"require_good_quality,omitempty"`
}

type Rule struct {
	ID                string                     `json:"id"`
	Name              string                     `json:"name"`
	Type              string                     `json:"type"`
	When              Condition                  `json:"when"`
	TargetDeviceID    string                     `json:"target_device_id,omitempty"`
	TargetTaskID      string                     `json:"target_task_id,omitempty"`
	TargetPoint       string                     `json:"target_point,omitempty"`
	Value             json.RawMessage            `json:"value,omitempty"`
	ControlTemplateID string                     `json:"control_template_id,omitempty"`
	Params            map[string]json.RawMessage `json:"params,omitempty"`
	CooldownMS        int                        `json:"cooldown_ms,omitempty"`
}

type Script struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Enabled   bool           `json:"enabled"`
	Source    string         `json:"source"`
	Trigger   *ScriptTrigger `json:"trigger,omitempty"`
	TimeoutMS int            `json:"timeout_ms,omitempty"`
}

type ScriptTrigger struct {
	Mode       string   `json:"mode"`
	Points     []string `json:"points,omitempty"`
	IntervalMS int      `json:"interval_ms,omitempty"`
}

type ForwardTarget struct {
	ID                string          `json:"id"`
	Name              string          `json:"name"`
	Enabled           bool            `json:"enabled"`
	Type              string          `json:"type"`
	Trigger           ForwardTrigger  `json:"trigger"`
	Points            []string        `json:"points"`
	Format            string          `json:"format"`
	TransformScriptID string          `json:"transform_script_id,omitempty"`
	MQTT              *MQTT           `json:"mqtt,omitempty"`
	HTTP              *HTTP           `json:"http,omitempty"`
	TCPCustom         *CustomProtocol `json:"tcp_custom,omitempty"`
	UDPCustom         *CustomProtocol `json:"udp_custom,omitempty"`
	Queue             ForwardQueue    `json:"queue"`
}

type ForwardTrigger struct {
	Mode           string   `json:"mode"`
	IntervalMS     int      `json:"interval_ms,omitempty"`
	OnChangePoints []string `json:"on_change_points,omitempty"`
}

type MQTT struct {
	Broker          string `json:"broker"`
	ClientID        string `json:"client_id"`
	Username        string `json:"username,omitempty"`
	Password        string `json:"password,omitempty"`
	Topic           string `json:"topic"`
	QoS             int    `json:"qos"`
	ControlSubTopic string `json:"control_sub_topic,omitempty"`
	ControlAckTopic string `json:"control_ack_topic,omitempty"`
}

type HTTP struct {
	URL       string            `json:"url"`
	Method    string            `json:"method,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	TimeoutMS int               `json:"timeout_ms,omitempty"`
}

type CustomProtocol struct {
	Host         string `json:"host"`
	Port         int    `json:"port"`
	AckMode      string `json:"ack_mode"`
	AckTimeoutMS int    `json:"ack_timeout_ms,omitempty"`
	AckHex       string `json:"ack_hex,omitempty"`
	AckRegex     string `json:"ack_regex,omitempty"`
	AckLength    int    `json:"ack_length,omitempty"`
}

type ForwardQueue struct {
	MaxItems        int   `json:"max_items"`
	MaxBytes        int64 `json:"max_bytes"`
	BatchSize       int   `json:"batch_size"`
	RetryMinMS      int   `json:"retry_min_ms"`
	RetryMaxMS      int   `json:"retry_max_ms"`
	MaxPayloadBytes int   `json:"max_payload_bytes"`
}

type ModbusSlave struct {
	Enabled           bool           `json:"enabled"`
	ListenAddr        string         `json:"listen_addr"`
	UnitID            int            `json:"unit_id"`
	StatusBaseAddress *int           `json:"status_base_address,omitempty"`
	Mappings          []SlaveMapping `json:"mappings"`
}

type SlaveMapping struct {
	ID              string          `json:"id"`
	RegisterType    string          `json:"register_type"`
	Address         int             `json:"address"`
	DataType        string          `json:"data_type"`
	ByteLen         int             `json:"byte_len,omitempty"`
	ByteOrder       string          `json:"byte_order,omitempty"`
	Access          string          `json:"access"`
	SourcePoint     string          `json:"source_point,omitempty"`
	QualityRegister *int            `json:"quality_register,omitempty"`
	Scale           *float64        `json:"scale,omitempty"`
	Offset          float64         `json:"offset,omitempty"`
	ControlBinding  *ControlBinding `json:"control_binding,omitempty"`
}

type ControlBinding struct {
	DeviceID          string `json:"device_id"`
	ControlTemplateID string `json:"control_template_id"`
	ParamName         string `json:"param_name"`
	StatusRegister    *int   `json:"status_register,omitempty"`
}

// UnmarshalJSON accepts either a single child condition or a list of children.
func (c *Condition) UnmarshalJSON(data []byte) error {
	type conditionFields Condition
	var raw struct {
		conditionFields
		Children json.RawMessage `json:"children"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	result := Condition(raw.conditionFields)
	if len(raw.Children) > 0 && raw.Children[0] == '{' {
		result.Children = make([]Condition, 1)
		if err := json.Unmarshal(raw.Children, &result.Children[0]); err != nil {
			return err
		}
	} else if len(raw.Children) > 0 {
		if err := json.Unmarshal(raw.Children, &result.Children); err != nil {
			return err
		}
	}
	*c = result
	return nil
}
