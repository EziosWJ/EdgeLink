// Package schemas exposes the same documents used by editors to the Go validator.
package schemas

import "embed"

//go:embed device-package/*.schema.json
var DevicePackage embed.FS
