// Package devices embeds the synthetic starter for the offline device CLI.
package devices

import "embed"

//go:embed basic-meter
var Starter embed.FS
