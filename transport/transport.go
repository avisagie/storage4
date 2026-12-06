package transport

import (
	"context"
	"errors"
	"io"
	"net/http"

	"storage4/catalogue"
)

// NodeID identifies a peer; it is the catalogue's node ID.
type NodeID = catalogue.NodeID

// ErrNetwork is wrapped by every failure to complete an exchange with a peer:
// unreachable, request or response lost, connection reset. The caller cannot
// tell whether the peer executed the request, so it must treat the outcome as
// unknown (docs/transport.md §3).
var ErrNetwork = errors.New("transport: network failure")

// ErrRefused is wrapped (together with ErrNetwork) by a failure that proves
// the peer never received the request: nothing listens there (connection
// refused, the peer stopped). The caller may retry the request elsewhere, as
// after a 421 (docs/transport.md §3, "connect failure").
var ErrRefused = errors.New("transport: peer not serving")

// Request is a client request relayed to the shard owner. The body is the
// whole buffered body; it is never parsed or logged by the transport.
type Request struct {
	Method string
	Path   string // escaped path, as received (no query string)
	Header http.Header
	Body   []byte
}

// Response is the owner's answer, relayed unchanged. Body must be closed.
type Response struct {
	Status int
	Header http.Header
	Body   io.ReadCloser
}

// Transport carries forwarded requests between nodes.
type Transport interface {
	// Forward sends req to node to and returns its answer. Any error wraps
	// ErrNetwork except ctx errors; after an error the peer may or may not
	// have executed the request.
	Forward(ctx context.Context, to NodeID, req *Request) (*Response, error)
	// Serve registers h to receive requests forwarded to this node and
	// returns a function that deregisters it. The handler sees the
	// forwarding node's ID in the X-Storage4-Forwarded header.
	Serve(h http.Handler) (stop func())
}

// ForwardedHeader marks a request relayed by a peer; its value is the sender's
// node ID in decimal. Only the internal listener honours it.
const ForwardedHeader = "X-Storage4-Forwarded"

// LeavingHeader marks a 421 from a node that is shutting down: do not send it
// new work for a while (docs/handover.md §12 item 8).
const LeavingHeader = "X-Storage4-Leaving"

// DeadlineHeader carries the time (Unix milliseconds, the forwarder's clock)
// after which the forwarder has given up on a relayed client request. The
// receiver refuses a request that arrives later, so a late delivery can never
// store a version after a newer one the client already saw acknowledged
// (docs/handover.md §12 item 6). Clock skew makes the bound approximate.
const DeadlineHeader = "X-Storage4-Deadline"
