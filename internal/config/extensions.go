package config

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
)

// Keep unknown JSON members out of runtime protocol options. Use stable IDs
// when walking arrays so extensions follow their owner through a reorder.
type bundleFields Bundle
type extensions struct {
	fields   map[string]any
	children map[string]*extensions
}

func jsonObject(data []byte) (map[string]any, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var object map[string]any
	err := d.Decode(&object)
	return object, err
}
func (b *Bundle) UnmarshalJSON(data []byte) error {
	if err := json.Unmarshal(data, (*bundleFields)(b)); err != nil {
		return err
	}
	obj, err := jsonObject(data)
	if err != nil {
		return err
	}
	b.extra = unknown(obj, reflect.TypeOf(bundleFields{}))
	return nil
}
func (b Bundle) MarshalJSON() ([]byte, error) {
	data, err := json.Marshal(bundleFields(b))
	if err != nil || b.extra == nil {
		return data, err
	}
	obj, err := jsonObject(data)
	if err != nil {
		return nil, err
	}
	b.extra.merge(obj)
	return json.Marshal(obj)
}
func unknown(value any, t reflect.Type) *extensions {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	x := &extensions{}
	child := func(key string, v any, typ reflect.Type) {
		if nested := unknown(v, typ); nested != nil {
			if x.children == nil {
				x.children = map[string]*extensions{}
			}
			x.children[key] = nested
		}
	}
	switch obj := value.(type) {
	case map[string]any:
		if t.Kind() != reflect.Struct {
			return nil
		}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if name == "" {
				continue
			}
			if v, ok := obj[name]; ok {
				if t != reflect.TypeOf(bundleFields{}) || name == "modbus_slave" || name == "modbus_rtu_slave" || name == "opcua_server" || name == "forward_targets" {
					child(name, v, f.Type)
				}
				delete(obj, name)
			}
		}
		if len(obj) > 0 {
			x.fields = obj
		}
	case []any:
		if t.Kind() != reflect.Slice {
			return nil
		}
		for _, item := range obj {
			if row, ok := item.(map[string]any); ok {
				if id, ok := row["id"].(string); ok {
					child(id, row, t.Elem())
				}
			}
		}
	}
	if x.fields == nil && x.children == nil {
		return nil
	}
	return x
}
func (x *extensions) merge(value any) {
	if x == nil {
		return
	}
	switch obj := value.(type) {
	case map[string]any:
		for key, v := range x.fields {
			obj[key] = v
		}
		for key, sub := range x.children {
			sub.merge(obj[key])
		}
	case []any:
		for _, item := range obj {
			if row, ok := item.(map[string]any); ok {
				if id, ok := row["id"].(string); ok {
					x.children[id].merge(row)
				}
			}
		}
	}
}
