// SPDX-License-Identifier: GPL-2.0-only

package mambanet

type mac [6]byte

func ethernetFrame(src, dst mac, data []byte) []byte {
	if dst == (mac{}) {
		dst = mac{255, 255, 255, 255, 255, 255}
	}
	b := make([]byte, 0, 14+len(data))
	b = append(b, dst[:]...)
	b = append(b, src[:]...)
	b = append(b, 0x88, 0x20)
	return append(b, data...)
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
