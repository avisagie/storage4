// Package transport carries node-to-node traffic: forwarding a client request
// to the shard owner (milestone 7b, docs/transport.md). Replica I/O verbs are
// added with milestone 7c. transport/mem is the in-memory implementation used
// by tests and the simulator; the HTTP implementation comes with cmd/store.
package transport
