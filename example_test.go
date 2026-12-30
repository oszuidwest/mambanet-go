// SPDX-License-Identifier: GPL-2.0-only

package mambanet_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/oszuidwest/mambanet-go"
)

// A device with one button that has a lamp.
func Example() {
	button := &mambanet.Node{
		Identity:    mambanet.Identity{Manufacturer: 0x7FFF, Product: 1, Unique: 1},
		Description: "Example button",
		Name:        "Button",
		Firmware:    1,
		Objects: []mambanet.Object{{
			Description: "Button",
			Frequency:   1,
			Event:       true,
			Sensor:      mambanet.Range{Type: mambanet.State, Size: 1, Max: 1},
			Actuator:    mambanet.Range{Type: mambanet.State, Size: 1, Max: 1},
		}},
		OnActuator: func(number uint16, v mambanet.Value) {
			fmt.Printf("object %d is set to %v\n", number, v.Data)
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := mambanet.Dial(ctx, "192.0.2.10", mambanet.LocalPort)
	if err != nil {
		log.Print(err)
		return
	}
	defer conn.Close()
	done := make(chan error, 1)
	go func() { done <- conn.Run(ctx, nil, button) }()
	defer func() { cancel(); <-done }()

	if _, err := conn.WaitNode(ctx, button.Identity); err != nil {
		log.Print(err)
		return
	}
	// Send both edges of one press.
	for _, state := range []uint32{1, 0} {
		if err := button.UpdateSensor(mambanet.FirstObject, mambanet.StateValue(state, 1)); err != nil {
			log.Print(err)
			return
		}
	}
}
