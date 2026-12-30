// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"
)

// Two programs on one computer share an Ethernet interface. The test hands out
// addresses there, so it only runs on an interface that you name yourself:
//
//	MAMBANET_TEST_INTERFACE=eth0 go test -run Ethernet
func TestEthernetOnOneHost(t *testing.T) {
	name := os.Getenv("MAMBANET_TEST_INTERFACE")
	if name == "" {
		t.Skip("MAMBANET_TEST_INTERFACE is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	server := &Node{Identity: Identity{1, 1, 1}, Name: "Server", Server: &AddressServer{Store: &testStore{}}}
	client := &Node{Identity: Identity{1, 2, 1}, Name: "Client"}
	for _, n := range []*Node{server, client} {
		c, err := OpenEthernet(name)
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			_ = c.Run(ctx, func(m Message) {
				if from, _, ok := n.Address(); ok && m.From == from {
					t.Errorf("%s received its own message", n.Name)
				}
			}, n)
		})
		if _, err := c.WaitNode(ctx, n.Identity); err != nil {
			t.Fatal(err)
		}
	}
	if v, err := client.GetActuator(ctx, ServerAddress, 1); err != nil || v.Text() != "Server" {
		t.Fatalf("name %+v: %v", v, err)
	}
}
