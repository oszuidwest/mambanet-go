// SPDX-License-Identifier: GPL-2.0-only

//go:build !linux

package mambanet

import "errors"

// OpenEthernet requires Linux packet sockets.
func OpenEthernet(string) (*Conn, error) {
	return nil, errors.New("mambanet: raw Ethernet requires Linux")
}
