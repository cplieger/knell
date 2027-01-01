package main

import (
	"errors"
	"net"

	"go.escarcelle.dev/tocsin/internal/obs"
)

// acceptErrorCounter counts every failed Accept except the close that ends
// serving, so TocsinAcceptFailing reads a series instead of net/http's log line.
type acceptErrorCounter struct {
	net.Listener
}

func countAcceptErrors(ln net.Listener) net.Listener {
	return acceptErrorCounter{Listener: ln}
}

func (l acceptErrorCounter) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil && !errors.Is(err, net.ErrClosed) {
		obs.RecordAcceptError()
	}
	return conn, err
}
