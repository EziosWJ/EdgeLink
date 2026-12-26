//go:build !linux

package devicesim

import "errors"

func pty() (link, error) { return link{}, errors.New("RTU scenarios require Linux PTY") }
