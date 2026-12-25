// Package raft implements the Raft consensus algorithm as a pure state machine.
//
// The package has no goroutines, no clock, no source of randomness of its own,
// no network and no disk. A driver feeds it logical time and messages, then
// carries out whatever it asks for. The real server, the simulator and the
// browser page all drive this same code, so what the simulator tests is what
// the server runs.
package raft
