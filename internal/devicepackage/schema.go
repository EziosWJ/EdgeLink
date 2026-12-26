package devicepackage

import (
	"bytes"
	"fmt"
	"sync"

	"github.com/EziosWJ/EdgeLink/schemas"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

var validators = sync.OnceValues(func() (map[string]*jsonschema.Schema, error) {
	out := map[string]*jsonschema.Schema{}
	for file, name := range map[string]string{"manifest.json": "manifest", "template.json": "template", "simulator/registers.json": "registers", "tests/scenarios.json": "scenarios"} {
		path := "device-package/" + name + ".schema.json"
		data, e := schemas.DevicePackage.ReadFile(path)
		if e != nil {
			return nil, e
		}
		doc, e := jsonschema.UnmarshalJSON(bytes.NewReader(data))
		if e != nil {
			return nil, e
		}
		c := jsonschema.NewCompiler()
		url := "urn:edgelink:" + name
		if e = c.AddResource(url, doc); e != nil {
			return nil, e
		}
		out[file], e = c.Compile(url)
		if e != nil {
			return nil, e
		}
	}
	return out, nil
})

func validateDocuments(files map[string][]byte) error {
	v, e := validators()
	if e != nil {
		return e
	}
	for _, name := range []string{"manifest.json", "template.json", "simulator/registers.json", "tests/scenarios.json"} {
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(files[name]))
		if err == nil {
			err = v[name].Validate(doc)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}
