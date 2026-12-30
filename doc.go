// SPDX-License-Identifier: GPL-2.0-only

// Package mambanet implements MambaNet, the protocol between the parts of the
// D&R Axum radio mixing system.
//
// Every device on the network is a [Node] with objects: a button, a fader, a
// display. A sensor is a value that goes from the node to the console, an actuator
// is a value that the console sets in the node.
//
// [Conn] keeps nodes on a console over UDP. To build something else, use the wire
// format on its own: [Message] holds an [AddressMessage] or an [ObjectMessage], and
// [Decoder] finds messages in a stream of bytes.
package mambanet
