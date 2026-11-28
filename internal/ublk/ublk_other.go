//go:build !linux

package ublk

import "errors"

var errUnsupported = errors.New("ublk: only available on Linux")

type Options struct {
	Queues, Depth, MaxIO int
	BlockSize            uint32
	ReadOnly             bool
	DevID                int
	Logf                 func(format string, args ...any)
}

type Disk struct {
	ID        uint32
	BlockPath string
}

func Serve(Device, Options) (*Disk, error) { return nil, errUnsupported }
func (d *Disk) Close() error               { return errUnsupported }
func (d *Disk) Stats() Stats               { return Stats{} }
func Supported() error                     { return errUnsupported }
