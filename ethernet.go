// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import "slices"

type mac [6]byte

func ethernetFrame(src, dst mac, data []byte) []byte {
	if dst == (mac{}) {
		dst = mac{255, 255, 255, 255, 255, 255}
	}
	return slices.Concat(dst[:], src[:], []byte{0x88, 0x20}, data)
}

func ethernetPayload(b []byte) ([]byte, mac) {
	if len(b) < 14+overhead || b[12] != 0x88 || b[13] != 0x20 {
		return nil, mac{}
	}
	// Ethernet may pad short frames to the minimum frame length.
	end := 14 + overhead + int(b[14+14])
	if end > len(b) || end > 14+maxFrame || b[end-1] != 0xff {
		return nil, mac{}
	}
	return b[14:end], mac(b[6:12])
}
