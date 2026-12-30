// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Identity identifies a device. It never changes, unlike its address. D&R hands
// out the manufacturer numbers. None of the numbers can be 0. Keep the manufacturer and the product below 0x8000:
// the engine of the Axum gives no functions to a device with a higher number.
type Identity struct{ Manufacturer, Product, Unique uint16 }

// valid tells whether the identity can be used. Zero means any in a ping.
func (i Identity) valid() bool { return i.Manufacturer != 0 && i.Product != 0 && i.Unique != 0 }

// String returns the identity as the web interface of the Axum shows it.
func (i Identity) String() string {
	return fmt.Sprintf("%04X:%04X:%04X", i.Manufacturer, i.Product, i.Unique)
}

// AddressAction tells what an address message is for.
type AddressAction byte

// The address actions of the protocol.
const (
	AddressInfo   AddressAction = 0 // a node tells its address, or asks for one if it is not valid
	AddressPing   AddressAction = 1 // asks nodes to send AddressInfo
	AddressAssign AddressAction = 2 // the address server gives a node its address
)

// Services of a node in an address message.
const (
	ServiceServer byte = 0x01 // the node assigns addresses
	ServiceError  byte = 0x40 // the node reports an error
	ServiceEngine byte = 0x02 // the node is an engine
	ServiceValid  byte = 0x80 // the address is valid
)

// AddressMessage is the data of a message with TypeAddress.
type AddressMessage struct {
	Identity
	Action   AddressAction
	Address  uint32
	Engine   uint32 // address of the engine the node works with; 0 is every engine
	Services byte
}

// MarshalBinary returns the data for a Message. It never fails.
func (a AddressMessage) MarshalBinary() ([]byte, error) { return a.bytes(), nil }

func (a AddressMessage) bytes() []byte {
	b := make([]byte, 0, 16)
	b = append(b, byte(a.Action))
	b = binary.BigEndian.AppendUint16(b, a.Manufacturer)
	b = binary.BigEndian.AppendUint16(b, a.Product)
	b = binary.BigEndian.AppendUint16(b, a.Unique)
	b = binary.BigEndian.AppendUint32(b, a.Address)
	b = binary.BigEndian.AppendUint32(b, a.Engine)
	return append(b, a.Services)
}

// ParseAddress reads the data of a message with TypeAddress.
func ParseAddress(b []byte) (AddressMessage, error) {
	if len(b) != 16 {
		return AddressMessage{}, errors.New("mambanet: invalid length of address message")
	}
	return AddressMessage{
		Action: AddressAction(b[0]),
		Identity: Identity{
			Manufacturer: binary.BigEndian.Uint16(b[1:]),
			Product:      binary.BigEndian.Uint16(b[3:]),
			Unique:       binary.BigEndian.Uint16(b[5:]),
		},
		Address:  binary.BigEndian.Uint32(b[7:]),
		Engine:   binary.BigEndian.Uint32(b[11:]),
		Services: b[15],
	}, nil
}

// Zero fields are wildcards only in a ping.
func (a AddressMessage) usable() bool {
	return a.Address < Broadcast && a.Engine < Broadcast && (a.Action == AddressPing ||
		(a.Action <= AddressAssign && a.valid() && (a.Address != 0 || a.Services&ServiceValid == 0)))
}
