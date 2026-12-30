# Connecting to an Axum

The D&R Axum is a mixing console that uses MambaNet. It has its own gateway, address server and engine, so your program only has to connect and run its nodes.

The console may be on air, so try your program outside broadcast hours first. Our own tests ran on one computer, without a console.

## Connection

Turn on UDP in the web interface of the console, under IP/Clock configuration, and connect with `Dial`.

Give each program its own local port and use the same one after a restart. The gateway has 999 slots for the addresses and ports that messages come from. It can keep a slot for a client that never got an address, and it can crash when all slots are taken.

A lost TCP connection can stop the gateway with SIGPIPE. `Close` first stops sending and then reads what still comes in for up to a second, but a crash of your program or a broken cable can still take the gateway down.

All UDP clients share one decoder in the gateway, so half a message can damage a message from another client. `Conn.Send` puts each message in its own datagram.

## Identity and objects

The console stores every node, so keep the identity of a device the same. Two nodes with the same identity fight over an address.

Keep the manufacturer and product numbers below `0x8000`. The console can give an address to a node with a higher number, such as `0xffff`, and still fail to link it to anything. D&R hasn't reserved the `0x7fff` in the examples.

The console remembers the objects for each manufacturer, product and major firmware version. Change `Firmware` when you change `Objects`. Otherwise the console keeps using the old ones.

## Buttons and readings

Send a release after every press. A button that is held for 750 ms or longer can switch back when it is released, so a late release can undo a toggle.

The engine can treat the reply to a sensor request as an operation. Wait for a real reading before you call `UpdateSensor`. Until then, the node answers sensor requests with an error.
