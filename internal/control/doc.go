// Package control is the runtime control socket of a run (TEL-1): the listener and its lifecycle
// (the lock, the identity checks of the directory, the lock file and the socket, the live or stale
// decision, the bind and the end), the protocol and the command table that change a run's settings
// while it works, the status it reports, the audit emitter that is the one place the server writes
// output, and the check that a peer is the same user.
//
// It imports neither the engine nor the replication gate: the command line (cmd/goarchive/cmd)
// adapts their types to the package's read interfaces in controlrun.go, and `goarchive control`,
// the client of the socket, is control.go there.
package control
