// SPDX-License-Identifier: GPL-2.0-only

package mambanet_test

import (
	"context"
	"fmt"
	"log"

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
			Sensor:      mambanet.Range{Type: mambanet.State, Size: 1, Max: 1},
			Actuator:    mambanet.Range{Type: mambanet.State, Size: 1, Max: 1},
		}},
		OnActuator: func(number uint16, v mambanet.Value) {
			fmt.Printf("the console sets object %d to %v\n", number, v.Data)
		},
	}

	ctx := context.Background()
	conn, err := mambanet.Dial(ctx, "192.0.2.10", mambanet.LocalPort)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	go func() { log.Println(conn.Run(ctx, nil, button)) }()

	// Every true is a press and every false a release. Reading a real button is up to you.
	presses := make(chan bool)
	for pressed := range presses {
		var state uint32
		if pressed {
			state = 1
		}
		m, err := button.SensorMessage(mambanet.FirstObject, mambanet.StateValue(state, 1))
		if err != nil {
			log.Println(err) // ErrNoAddress until the console has given an address
			continue
		}
		if err := conn.Send(m); err != nil {
			log.Println(err)
		}
	}
}
