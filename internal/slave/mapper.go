package slave

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

// Modbus exception codes used by the slave.
const (
	exceptionIllegalFunction    uint8 = 0x01
	exceptionIllegalDataAddress uint8 = 0x02
	exceptionIllegalDataValue   uint8 = 0x03
	exceptionSlaveFailure       uint8 = 0x04
	exceptionSlaveBusy          uint8 = 0x06
	exceptionGatewayTarget      uint8 = 0x0B
)

// Status register values, matching the D07 asynchronous control contract.
const (
	statusIdle           uint16 = 0
	statusAccepted       uint16 = 1
	statusSucceeded      uint16 = 2
	statusFailed         uint16 = 3
	statusUnknownTimeout uint16 = 4
)

const addressSpace = 1 << 16

type space uint8

const (
	spaceCoil space = iota
	spaceDiscrete
	spaceHolding
	spaceInput
	spaceCount
)

func spaceOf(registerType string) (space, bool) {
	switch registerType {
	case "coil":
		return spaceCoil, true
	case "discrete":
		return spaceDiscrete, true
	case "holding":
		return spaceHolding, true
	case "input":
		return spaceInput, true
	default:
		return 0, false
	}
}

func readSpace(fc modbus.FunctionCode) (space, bool) {
	switch fc {
	case modbus.FCReadCoils:
		return spaceCoil, true
	case modbus.FCReadDiscreteInputs:
		return spaceDiscrete, true
	case modbus.FCReadHoldingRegisters:
		return spaceHolding, true
	case modbus.FCReadInputRegisters:
		return spaceInput, true
	default:
		return 0, false
	}
}

func writeSpace(fc modbus.FunctionCode) (space, bool) {
	switch fc {
	case modbus.FCWriteSingleCoil, modbus.FCWriteMultipleCoils:
		return spaceCoil, true
	case modbus.FCWriteSingleRegister, modbus.FCWriteMultipleRegisters:
		return spaceHolding, true
	default:
		return 0, false
	}
}

// statusRegister is the shared state of one control binding's status word.
type statusRegister struct {
	address uint16

	mu         sync.Mutex
	value      uint16
	generation uint64
}

// begin marks a newly accepted control and returns its generation. Tracker
// goroutines only publish terminal values while their generation is current.
func (r *statusRegister) begin() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.generation++
	r.value = statusAccepted
	return r.generation
}

func (r *statusRegister) get() uint16 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.value
}

func (r *statusRegister) setIfCurrent(generation uint64, value uint16) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.generation != generation {
		return false
	}
	r.value = value
	return true
}

type bindingEntry struct {
	deviceID          string
	controlTemplateID string
	paramName         string
	status            *statusRegister // nil when the bundle configures no status address
}

type mappingEntry struct {
	id           string
	space        space
	address      int
	width        int // Registers for register spaces, one bit for coils/discrete inputs.
	dataType     string
	byteLen      int
	byteOrder    string
	access       string
	sourceDevice string
	sourcePoint  string
	scale        float64
	offset       float64
	binding      *bindingEntry
}

func (m *mappingEntry) writable() bool { return m.access == "wo" || m.access == "rw" }

func (m *mappingEntry) readable() bool { return m.access == "ro" || m.access == "rw" }

// mapper owns the immutable mapped address space plus live status words. The
// RWMutex protects lookup structures; status values carry their own locks.
type mapper struct {
	mu        sync.RWMutex
	spaces    [spaceCount][]*mappingEntry
	statusAt  map[uint16]*statusRegister
	qualityAt map[uint16]*mappingEntry
}

func newMapper(bundle *config.Bundle, store *point.Store) (*mapper, error) {
	m := &mapper{statusAt: make(map[uint16]*statusRegister), qualityAt: make(map[uint16]*mappingEntry)}
	var problems []error
	fail := func(format string, args ...any) {
		problems = append(problems, fmt.Errorf(format, args...))
	}

	templates := make(map[templateKey]*config.DeviceTemplate, len(bundle.Templates))
	for i := range bundle.Templates {
		templates[templateKey{bundle.Templates[i].ID, bundle.Templates[i].Version}] = &bundle.Templates[i]
	}
	devices := make(map[string]*config.DeviceInstance, len(bundle.Devices))
	for i := range bundle.Devices {
		devices[bundle.Devices[i].ID] = &bundle.Devices[i]
	}

	type mappedInterval struct {
		start, end int
		path       string
	}
	var intervals [spaceCount][]mappedInterval
	type pendingStatus struct {
		path    string
		binding *bindingEntry
	}
	var automatic []pendingStatus
	explicitSeen := make(map[int]bool)
	explicitRegisters := make(map[int]*statusRegister)
	mappingIDs := make(map[string]bool)

	slave := bundle.ModbusSlave
	if base := slave.StatusBaseAddress; base != nil && (*base < 0 || *base >= addressSpace) {
		fail("modbus_slave.status_base_address: status base address must be in 0..65535")
	}

	for i, mapping := range slave.Mappings {
		path := fmt.Sprintf("modbus_slave.mappings[%d]", i)
		if mapping.ID != "" && mappingIDs[mapping.ID] {
			fail("%s.id: duplicate mapping ID %q", path, mapping.ID)
		}
		mappingIDs[mapping.ID] = true

		sp, spaceOK := spaceOf(mapping.RegisterType)
		width := mappingWidth(mapping.DataType, mapping.ByteLen)
		if width == 0 {
			fail("%s.data_type: invalid data type %q or byte_len %d", path, mapping.DataType, mapping.ByteLen)
		}
		if (sp == spaceCoil || sp == spaceDiscrete) && spaceOK && mapping.DataType != "bool" {
			fail("%s.data_type: %s mappings only support bool, got %q", path, mapping.RegisterType, mapping.DataType)
			width = 0
		}
		if !validByteOrder(mapping.ByteOrder) {
			fail("%s.byte_order: unsupported byte order %q", path, mapping.ByteOrder)
		}

		entry := &mappingEntry{
			id: mapping.ID, space: sp, address: mapping.Address, width: width,
			dataType: mapping.DataType, byteLen: mapping.ByteLen, byteOrder: mapping.ByteOrder,
			access: mapping.Access, scale: 1, offset: mapping.Offset,
		}
		if mapping.Scale != nil {
			entry.scale = *mapping.Scale
		}

		if width > 0 && spaceOK {
			if mapping.Address < 0 || mapping.Address >= addressSpace || width > addressSpace-mapping.Address {
				fail("%s.address: mapping interval exceeds the 16-bit address space", path)
			} else {
				intervals[sp] = append(intervals[sp], mappedInterval{mapping.Address, mapping.Address + width, path})
			}
		}
		if !spaceOK {
			fail("%s.register_type: unknown register type %q", path, mapping.RegisterType)
		}

		switch mapping.Access {
		case "ro", "wo", "rw":
		default:
			fail("%s.access: access must be ro, wo or rw", path)
		}
		if (mapping.Access == "wo" || mapping.Access == "rw") && (sp == spaceInput || sp == spaceDiscrete) {
			fail("%s.access: %s space is read-only", path, mapping.RegisterType)
		}
		if mapping.Access == "ro" || mapping.Access == "rw" || mapping.SourcePoint != "" || mapping.QualityRegister != nil {
			device, pointID, ok := resolvePointRef(mapping.SourcePoint, store)
			if !ok {
				fail("%s.source_point: unknown point %q", path, mapping.SourcePoint)
			} else {
				entry.sourceDevice, entry.sourcePoint = device, pointID
			}
		}
		if addr := mapping.QualityRegister; addr != nil {
			field := path + ".quality_register"
			if *addr < 0 || *addr >= addressSpace {
				fail("%s: quality register must be in 0..65535", field)
			} else {
				intervals[spaceInput] = append(intervals[spaceInput], mappedInterval{*addr, *addr + 1, field})
				m.qualityAt[uint16(*addr)] = entry
			}
		}

		var binding *bindingEntry
		if mapping.ControlBinding != nil {
			if mapping.Access != "wo" && mapping.Access != "rw" {
				fail("%s.control_binding: only writable mappings can bind a control", path)
			}
			binding = buildBinding(templates, devices, mapping, path, fail)
		} else if mapping.Access == "wo" || mapping.Access == "rw" {
			fail("%s.control_binding: writable mapping requires a control binding", path)
		}
		entry.binding = binding

		if binding != nil {
			statusPath := path + ".control_binding.status_register"
			switch {
			case mapping.ControlBinding.StatusRegister != nil:
				address := *mapping.ControlBinding.StatusRegister
				if address < 0 || address >= addressSpace {
					fail("%s: status register must be in 0..65535", statusPath)
				} else {
					// Shared explicit status words are allowed by the config
					// validator; the newest accepted control owns the word.
					register := explicitRegisters[address]
					if register == nil {
						register = newStatusRegister(uint16(address))
						explicitRegisters[address] = register
						m.statusAt[uint16(address)] = register
					}
					binding.status = register
					explicitSeen[address] = true
				}
			case mapping.Access == "wo" || mapping.Access == "rw":
				automatic = append(automatic, pendingStatus{path: statusPath, binding: binding})
			}
		}

		if width > 0 && spaceOK {
			m.spaces[sp] = append(m.spaces[sp], entry)
		}
	}

	for sp := range intervals {
		list := intervals[sp]
		sort.SliceStable(list, func(i, j int) bool { return list[i].start < list[j].start })
		furthest := mappedInterval{}
		for _, current := range list {
			if current.start < furthest.end {
				fail("%s overlaps %s in %s space", current.path, furthest.path, spaceName(space(sp)))
			}
			if current.end > furthest.end {
				furthest = current
			}
		}
	}

	for address := range explicitSeen {
		for _, sp := range []space{spaceHolding, spaceInput} {
			for _, interval := range intervals[sp] {
				if address >= interval.start && address < interval.end {
					fail("modbus_slave: status address %d overlaps %s in %s space", address, interval.path, spaceName(sp))
				}
			}
		}
	}

	if base := slave.StatusBaseAddress; base != nil && *base >= 0 && *base < addressSpace {
		occupied := make(map[int]bool)
		for address := range explicitSeen {
			occupied[address] = true
		}
		for _, sp := range []space{spaceHolding, spaceInput} {
			for _, interval := range intervals[sp] {
				for address := interval.start; address < interval.end; address++ {
					occupied[address] = true
				}
			}
		}
		next := *base
		for _, pending := range automatic {
			for occupied[next] {
				next++
			}
			if next >= addressSpace {
				fail("%s: no address available for implicit status register", pending.path)
				break
			}
			occupied[next] = true
			pending.binding.status = newStatusRegister(uint16(next))
			m.statusAt[uint16(next)] = pending.binding.status
			next++
		}
	}

	for sp := range m.spaces {
		sort.SliceStable(m.spaces[sp], func(i, j int) bool { return m.spaces[sp][i].address < m.spaces[sp][j].address })
	}

	if len(problems) > 0 {
		return nil, fmt.Errorf("slave: invalid modbus_slave configuration: %w", errors.Join(problems...))
	}
	return m, nil
}

func newStatusRegister(address uint16) *statusRegister {
	return &statusRegister{address: address}
}

type templateKey struct{ id, version string }

func buildBinding(
	templates map[templateKey]*config.DeviceTemplate,
	devices map[string]*config.DeviceInstance,
	mapping config.SlaveMapping,
	path string,
	fail func(string, ...any),
) *bindingEntry {
	binding := mapping.ControlBinding
	devicePath := path + ".control_binding.device_id"
	device, ok := devices[binding.DeviceID]
	if !ok {
		fail("%s: unknown device %q", devicePath, binding.DeviceID)
		return nil
	}
	template := templates[templateKey{device.TemplateID, device.TemplateVersion}]
	if template == nil {
		fail("%s: device %q has no template %q at version %q", devicePath, device.ID, device.TemplateID, device.TemplateVersion)
		return nil
	}
	controlPath := path + ".control_binding.control_template_id"
	var control *config.ControlTemplate
	for i := range template.ControlTemplates {
		if template.ControlTemplates[i].ID == binding.ControlTemplateID {
			control = &template.ControlTemplates[i]
			break
		}
	}
	if control == nil {
		fail("%s: unknown control template %q", controlPath, binding.ControlTemplateID)
		return nil
	}
	paramPath := path + ".control_binding.param_name"
	var param *config.ControlParam
	for i := range control.Params {
		if control.Params[i].Name == binding.ParamName {
			param = &control.Params[i]
			break
		}
	}
	if param == nil {
		fail("%s: unknown control parameter %q", paramPath, binding.ParamName)
		return nil
	}
	if param.Type != mapping.DataType {
		fail("%s: mapping data type %q differs from parameter type %q", paramPath, mapping.DataType, param.Type)
	}
	return &bindingEntry{
		deviceID: binding.DeviceID, controlTemplateID: binding.ControlTemplateID, paramName: binding.ParamName,
	}
}

func resolvePointRef(ref string, store *point.Store) (device, pointID string, ok bool) {
	device, pointID, found := strings.Cut(ref, ".")
	if !found || device == "" || pointID == "" {
		return "", "", false
	}
	if _, exists := store.Get(device, pointID); !exists {
		return "", "", false
	}
	return device, pointID, true
}

func validByteOrder(order string) bool {
	switch order {
	case "", "ABCD", "CDAB", "BADC", "DCBA":
		return true
	default:
		return false
	}
}

func spaceName(sp space) string {
	switch sp {
	case spaceCoil:
		return "coil"
	case spaceDiscrete:
		return "discrete"
	case spaceHolding:
		return "holding"
	case spaceInput:
		return "input"
	default:
		return "unknown"
	}
}

func mappingWidth(dataType string, byteLen int) int {
	switch dataType {
	case "bool", "int16", "uint16":
		return 1
	case "int32", "uint32", "float32":
		return 2
	case "int64", "uint64", "float64":
		return 4
	case "string":
		if byteLen > 0 {
			return (byteLen + 1) / 2
		}
	}
	return 0
}

// read returns the encoded read payload for fc 01..04. Unmapped addresses in
// a legal range read as zero. Status words are visible in both register spaces;
// an explicit data mapping would take precedence, though NewServer rejects
// such overlaps. The caller validates quantity limits.
func (m *mapper) read(req modbus.Request, store *point.Store) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	sp, ok := readSpace(req.Function)
	if !ok {
		return nil, fmt.Errorf("slave: unsupported read function 0x%02x", req.Function)
	}
	start := int(req.Address)
	end := start + int(req.Quantity)
	switch sp {
	case spaceCoil, spaceDiscrete:
		data := make([]byte, (int(req.Quantity)+7)/8)
		for _, entry := range overlapRange(m.spaces[sp], start, end) {
			if !entry.readable() || entry.sourceDevice == "" {
				continue
			}
			on, err := readBool(entry, store)
			if err != nil {
				return nil, err
			}
			if !on {
				continue
			}
			for address := entry.address; address < entry.address+entry.width; address++ {
				if address < start || address >= end {
					continue
				}
				offset := address - start
				data[offset/8] |= 1 << uint(offset%8)
			}
		}
		return data, nil
	default:
		data := make([]byte, 2*int(req.Quantity))
		for address := start; address < end; address++ {
			word := data[2*(address-start):]
			if register := m.statusAt[uint16(address)]; register != nil {
				binary.BigEndian.PutUint16(word, register.get())
			}
			if sp == spaceInput {
				if entry := m.qualityAt[uint16(address)]; entry != nil {
					value, _ := store.Get(entry.sourceDevice, entry.sourcePoint)
					binary.BigEndian.PutUint16(word, qualityCode(value.Quality))
				}
			}
		}
		for _, entry := range overlapRange(m.spaces[sp], start, end) {
			if !entry.readable() || entry.sourceDevice == "" {
				continue
			}
			encoded, err := encodeRegisters(entry, store)
			if err != nil {
				return nil, err
			}
			from := max(start, entry.address)
			to := min(end, entry.address+entry.width)
			source := 2 * (from - entry.address)
			destination := 2 * (from - start)
			copy(data[destination:destination+2*(to-from)], encoded[source:source+2*(to-from)])
		}
		return data, nil
	}
}

func qualityCode(quality point.Quality) uint16 {
	switch quality {
	case point.QualityGood:
		return 0
	case point.QualityBadComm:
		return 2
	case point.QualityInvalid:
		return 3
	case point.QualityStale:
		return 4
	case point.QualityPaused:
		return 5
	default:
		return 1
	}
}

// writable resolves a write request to exactly one writable mapping with a
// control binding. Partial or multi-mapping writes are rejected with 0x02.
func (m *mapper) writable(req modbus.Request) (*mappingEntry, uint8) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	sp, ok := writeSpace(req.Function)
	if !ok {
		return nil, exceptionIllegalFunction
	}
	if sp == spaceHolding {
		if _, isStatus := m.statusAt[req.Address]; isStatus {
			return nil, exceptionIllegalDataAddress
		}
	}
	entries := m.spaces[sp]
	index := sort.Search(len(entries), func(i int) bool { return entries[i].address >= int(req.Address) })
	if index >= len(entries) || entries[index].address != int(req.Address) {
		return nil, exceptionIllegalDataAddress
	}
	entry := entries[index]
	if int(req.Quantity) != entry.width {
		return nil, exceptionIllegalDataAddress
	}
	if !entry.writable() || entry.binding == nil {
		return nil, exceptionIllegalDataAddress
	}
	return entry, 0
}

func overlapRange(entries []*mappingEntry, start, end int) []*mappingEntry {
	first := sort.Search(len(entries), func(i int) bool { return entries[i].address+entries[i].width > start })
	last := first
	for last < len(entries) && entries[last].address < end {
		last++
	}
	return entries[first:last]
}

func readBool(entry *mappingEntry, store *point.Store) (bool, error) {
	value, ok := store.Get(entry.sourceDevice, entry.sourcePoint)
	if !ok || value.EngValue == nil {
		return false, nil
	}
	return boolValue(value.EngValue), nil
}

func encodeRegisters(entry *mappingEntry, store *point.Store) ([]byte, error) {
	width := 2 * entry.width
	value, ok := store.Get(entry.sourceDevice, entry.sourcePoint)
	if !ok || value.EngValue == nil {
		return make([]byte, width), nil
	}
	canonical, err := encodeEngValue(entry.dataType, entry.byteLen, entry.scale, entry.offset, value.EngValue)
	if err != nil {
		return nil, fmt.Errorf("slave: mapping %q: %w", entry.id, err)
	}
	if len(canonical) != width {
		return nil, fmt.Errorf("slave: mapping %q encoded %d bytes, want %d", entry.id, len(canonical), width)
	}
	if entry.dataType == "string" {
		return canonical, nil
	}
	return applyByteOrder(canonical, entry.byteOrder), nil
}

// applyByteOrder converts between canonical big-endian (ABCD) bytes and the
// configured wire layout. Every layout is an involution, so it also decodes.
func applyByteOrder(source []byte, order string) []byte {
	out := bytes.Clone(source)
	switch order {
	case "", "ABCD":
	case "BADC":
		for i := 0; i+1 < len(out); i += 2 {
			out[i], out[i+1] = out[i+1], out[i]
		}
	case "CDAB":
		for i, j := 0, len(out)-2; i < j; i, j = i+2, j-2 {
			out[i], out[i+1], out[j], out[j+1] = out[j], out[j+1], out[i], out[i+1]
		}
	case "DCBA":
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	return out
}

func encodeEngValue(dataType string, byteLen int, scale, offset float64, value any) ([]byte, error) {
	switch dataType {
	case "bool":
		out := make([]byte, 2)
		if boolValue(value) {
			out[1] = 1
		}
		return out, nil
	case "string":
		text, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("expected string engineering value, got %T", value)
		}
		width := 2 * ((byteLen + 1) / 2)
		out := make([]byte, width)
		limit := min(len(text), byteLen)
		copy(out[:limit], text[:limit])
		return out, nil
	case "float32":
		number, ok := floatValue(value)
		if !ok {
			return nil, fmt.Errorf("expected numeric engineering value, got %T", value)
		}
		wire := number*scale + offset
		converted := float32(wire)
		if math.IsNaN(wire) || math.IsInf(wire, 0) || math.IsInf(float64(converted), 0) {
			return nil, fmt.Errorf("float32 value %v is not finite", wire)
		}
		return binary.BigEndian.AppendUint32(nil, math.Float32bits(converted)), nil
	case "float64":
		number, ok := floatValue(value)
		if !ok {
			return nil, fmt.Errorf("expected numeric engineering value, got %T", value)
		}
		wire := number*scale + offset
		if math.IsNaN(wire) || math.IsInf(wire, 0) {
			return nil, fmt.Errorf("float64 value %v is not finite", wire)
		}
		return binary.BigEndian.AppendUint64(nil, math.Float64bits(wire)), nil
	default:
		return encodeInteger(dataType, scale, offset, value)
	}
}

func encodeInteger(dataType string, scale, offset float64, value any) ([]byte, error) {
	if scale == 1 && offset == 0 {
		if encoded, ok := encodeExactInteger(dataType, value); ok {
			return encoded, nil
		}
	}
	number, ok := floatValue(value)
	if !ok {
		return nil, fmt.Errorf("expected numeric engineering value, got %T", value)
	}
	wire := math.Round(number*scale + offset)
	if math.IsNaN(wire) || math.IsInf(wire, 0) {
		return nil, fmt.Errorf("scaled value is not finite")
	}
	switch dataType {
	case "int16":
		if wire < math.MinInt16 || wire > math.MaxInt16 {
			return nil, fmt.Errorf("value %v is outside int16 range", wire)
		}
		return binary.BigEndian.AppendUint16(nil, uint16(int16(wire))), nil
	case "uint16":
		if wire < 0 || wire > math.MaxUint16 {
			return nil, fmt.Errorf("value %v is outside uint16 range", wire)
		}
		return binary.BigEndian.AppendUint16(nil, uint16(wire)), nil
	case "int32":
		if wire < math.MinInt32 || wire > math.MaxInt32 {
			return nil, fmt.Errorf("value %v is outside int32 range", wire)
		}
		return binary.BigEndian.AppendUint32(nil, uint32(int32(wire))), nil
	case "uint32":
		if wire < 0 || wire > math.MaxUint32 {
			return nil, fmt.Errorf("value %v is outside uint32 range", wire)
		}
		return binary.BigEndian.AppendUint32(nil, uint32(wire)), nil
	case "int64":
		if wire < math.MinInt64 || wire >= math.MaxInt64 {
			return nil, fmt.Errorf("value %v is outside int64 range", wire)
		}
		return binary.BigEndian.AppendUint64(nil, uint64(int64(wire))), nil
	case "uint64":
		if wire < 0 || wire >= math.MaxUint64 {
			return nil, fmt.Errorf("value %v is outside uint64 range", wire)
		}
		return binary.BigEndian.AppendUint64(nil, uint64(wire)), nil
	default:
		return nil, fmt.Errorf("unsupported data type %q", dataType)
	}
}

// encodeExactInteger preserves 64-bit precision when no scaling applies.
func encodeExactInteger(dataType string, value any) ([]byte, bool) {
	signedValue, unsignedValue, signed, ok := exactInteger(value)
	if !ok {
		return nil, false
	}
	fitSigned := func(minimum, maximum int64) (int64, bool) {
		if signed && signedValue >= minimum && signedValue <= maximum {
			return signedValue, true
		}
		if !signed && unsignedValue <= uint64(maximum) {
			return int64(unsignedValue), true
		}
		return 0, false
	}
	fitUnsigned := func(maximum uint64) (uint64, bool) {
		if !signed && unsignedValue <= maximum {
			return unsignedValue, true
		}
		if signed && signedValue >= 0 && uint64(signedValue) <= maximum {
			return uint64(signedValue), true
		}
		return 0, false
	}
	switch dataType {
	case "int16":
		if v, ok := fitSigned(math.MinInt16, math.MaxInt16); ok {
			return binary.BigEndian.AppendUint16(nil, uint16(int16(v))), true
		}
	case "uint16":
		if v, ok := fitUnsigned(math.MaxUint16); ok {
			return binary.BigEndian.AppendUint16(nil, uint16(v)), true
		}
	case "int32":
		if v, ok := fitSigned(math.MinInt32, math.MaxInt32); ok {
			return binary.BigEndian.AppendUint32(nil, uint32(int32(v))), true
		}
	case "uint32":
		if v, ok := fitUnsigned(math.MaxUint32); ok {
			return binary.BigEndian.AppendUint32(nil, uint32(v)), true
		}
	case "int64":
		if signed {
			return binary.BigEndian.AppendUint64(nil, uint64(signedValue)), true
		}
		if unsignedValue <= math.MaxInt64 {
			return binary.BigEndian.AppendUint64(nil, unsignedValue), true
		}
	case "uint64":
		if !signed {
			return binary.BigEndian.AppendUint64(nil, unsignedValue), true
		}
		if signedValue >= 0 {
			return binary.BigEndian.AppendUint64(nil, uint64(signedValue)), true
		}
	}
	return nil, false
}

func exactInteger(value any) (signedValue int64, unsignedValue uint64, signed bool, ok bool) {
	switch v := value.(type) {
	case int:
		return int64(v), uint64(v), true, true
	case int8:
		return int64(v), uint64(v), true, true
	case int16:
		return int64(v), uint64(v), true, true
	case int32:
		return int64(v), uint64(v), true, true
	case int64:
		return v, uint64(v), true, true
	case uint:
		return 0, uint64(v), false, true
	case uint8:
		return 0, uint64(v), false, true
	case uint16:
		return 0, uint64(v), false, true
	case uint32:
		return 0, uint64(v), false, true
	case uint64:
		return 0, v, false, true
	default:
		return 0, 0, false, false
	}
}

func boolValue(value any) bool {
	switch v := value.(type) {
	case bool:
		return v
	case int16:
		return v != 0
	case uint16:
		return v != 0
	case int32:
		return v != 0
	case uint32:
		return v != 0
	case int64:
		return v != 0
	case uint64:
		return v != 0
	case float32:
		return v != 0
	case float64:
		return v != 0
	default:
		return false
	}
}

func floatValue(value any) (float64, bool) {
	switch v := value.(type) {
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case float32:
		return float64(v), true
	case float64:
		return v, true
	default:
		return 0, false
	}
}

// decodeWriteParam converts wire-ordered write data into the control
// parameter value configured for the binding.
func decodeWriteParam(entry *mappingEntry, req modbus.Request) (any, error) {
	if entry.space == spaceCoil || entry.space == spaceDiscrete {
		switch req.Function {
		case modbus.FCWriteSingleCoil:
			if len(req.Data) != 2 {
				return nil, fmt.Errorf("single coil data length %d, want 2", len(req.Data))
			}
			return binary.BigEndian.Uint16(req.Data) == 0xff00, nil
		case modbus.FCWriteMultipleCoils:
			if len(req.Data) == 0 {
				return nil, errors.New("multiple coil data is empty")
			}
			return req.Data[0]&1 != 0, nil
		default:
			return nil, fmt.Errorf("unsupported coil write function 0x%02x", req.Function)
		}
	}
	if len(req.Data) != 2*entry.width {
		return nil, fmt.Errorf("register data length %d, want %d", len(req.Data), 2*entry.width)
	}
	wire := req.Data
	if entry.dataType != "string" {
		wire = applyByteOrder(req.Data, entry.byteOrder)
	}
	raw, err := decodeWireValue(entry.dataType, wire)
	if err != nil {
		return nil, err
	}
	return scaleParam(entry, raw)
}

func decodeWireValue(dataType string, canonical []byte) (any, error) {
	switch dataType {
	case "bool":
		return binary.BigEndian.Uint16(canonical) != 0, nil
	case "int16":
		return int16(binary.BigEndian.Uint16(canonical)), nil
	case "uint16":
		return binary.BigEndian.Uint16(canonical), nil
	case "int32":
		return int32(binary.BigEndian.Uint32(canonical)), nil
	case "uint32":
		return binary.BigEndian.Uint32(canonical), nil
	case "int64":
		return int64(binary.BigEndian.Uint64(canonical)), nil
	case "uint64":
		return binary.BigEndian.Uint64(canonical), nil
	case "float32":
		value := math.Float32frombits(binary.BigEndian.Uint32(canonical))
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return nil, fmt.Errorf("float32 wire value is not finite")
		}
		return value, nil
	case "float64":
		value := math.Float64frombits(binary.BigEndian.Uint64(canonical))
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, fmt.Errorf("float64 wire value is not finite")
		}
		return value, nil
	case "string":
		value := strings.TrimRight(string(canonical), "\x00 ")
		if !utf8.ValidString(value) {
			return nil, fmt.Errorf("string registers contain invalid UTF-8")
		}
		return value, nil
	default:
		return nil, fmt.Errorf("unsupported data type %q", dataType)
	}
}

func scaleParam(entry *mappingEntry, raw any) (any, error) {
	switch value := raw.(type) {
	case bool, string:
		return value, nil
	case int16:
		if entry.scale == 1 && entry.offset == 0 {
			return value, nil
		}
		return scaleIntegerParam(float64(value), entry.scale, entry.offset, 16, true)
	case int32:
		if entry.scale == 1 && entry.offset == 0 {
			return value, nil
		}
		return scaleIntegerParam(float64(value), entry.scale, entry.offset, 32, true)
	case int64:
		if entry.scale == 1 && entry.offset == 0 {
			return value, nil
		}
		return scaleIntegerParam(float64(value), entry.scale, entry.offset, 64, true)
	case uint16:
		if entry.scale == 1 && entry.offset == 0 {
			return value, nil
		}
		return scaleIntegerParam(float64(value), entry.scale, entry.offset, 16, false)
	case uint32:
		if entry.scale == 1 && entry.offset == 0 {
			return value, nil
		}
		return scaleIntegerParam(float64(value), entry.scale, entry.offset, 32, false)
	case uint64:
		if entry.scale == 1 && entry.offset == 0 {
			return value, nil
		}
		return scaleIntegerParam(float64(value), entry.scale, entry.offset, 64, false)
	case float32:
		return scaleFloatParam(float64(value), entry.scale, entry.offset, 32)
	case float64:
		return scaleFloatParam(value, entry.scale, entry.offset, 64)
	default:
		return nil, fmt.Errorf("unsupported wire value type %T", raw)
	}
}

func scaleIntegerParam(raw, scale, offset float64, bits int, signed bool) (any, error) {
	if scale == 0 {
		return nil, errors.New("mapping scale must not be zero")
	}
	value := (raw - offset) / scale
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, fmt.Errorf("scaled parameter is not finite")
	}
	value = math.Round(value)
	if signed {
		var minimum, maximum float64
		switch bits {
		case 16:
			minimum, maximum = math.MinInt16, math.MaxInt16
		case 32:
			minimum, maximum = math.MinInt32, math.MaxInt32
		default:
			minimum, maximum = math.MinInt64, math.MaxInt64
		}
		if value < minimum || value >= maximum && bits == 64 || value > maximum && bits != 64 {
			return nil, fmt.Errorf("scaled value %v is outside int%d range", value, bits)
		}
		return int64(value), nil
	}
	var maximum float64
	switch bits {
	case 16:
		maximum = math.MaxUint16
	case 32:
		maximum = math.MaxUint32
	default:
		maximum = math.MaxUint64
	}
	if value < 0 || value >= maximum && bits == 64 || value > maximum && bits != 64 {
		return nil, fmt.Errorf("scaled value %v is outside uint%d range", value, bits)
	}
	return uint64(value), nil
}

func scaleFloatParam(raw, scale, offset float64, bits int) (any, error) {
	if scale == 0 {
		return nil, errors.New("mapping scale must not be zero")
	}
	value := (raw - offset) / scale
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, fmt.Errorf("scaled parameter is not finite")
	}
	if bits == 32 {
		converted := float32(value)
		if math.IsInf(float64(converted), 0) {
			return nil, fmt.Errorf("scaled value %v is outside float32 range", value)
		}
		return converted, nil
	}
	return value, nil
}
