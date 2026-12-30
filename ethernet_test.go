// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"testing"
)

func TestEthernetFrame(t *testing.T) {
	src := mac{2, 3, 4, 5, 6, 7}
	b := reference(t, "messages.txt")["button"]
	for name, dst := range map[string]mac{"broadcast": {}, "learned": {2, 4, 6, 8, 10, 12}} {
		t.Run(name, func(t *testing.T) {
			frame := ethernetFrame(src, dst, b)
			want := dst
			if dst == (mac{}) {
				want = mac{255, 255, 255, 255, 255, 255}
			}
			if mac(frame[:6]) != want || mac(frame[6:12]) != src || frame[12] != 0x88 || frame[13] != 0x20 || !bytes.Equal(frame[14:], b) {
				t.Fatalf("Ethernet header or payload: %x", frame)
			}
			got, from := ethernetPayload(append(frame, make([]byte, 23)...))
			if from != src || !bytes.Equal(got, b) {
				t.Fatalf("padded frame from %x: %x", from, got)
			}
			for i := range frame {
				if got, _ := ethernetPayload(frame[:i]); got != nil {
					t.Fatalf("accepted frame truncated at byte %d", i)
				}
			}
			frame[12] = 0
			if got, _ := ethernetPayload(frame); got != nil {
				t.Fatal("accepted wrong EtherType")
			}
		})
	}
}
