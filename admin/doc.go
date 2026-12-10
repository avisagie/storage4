// Package admin holds the operator's actions on a cluster (docs/tools.md §6):
// disk states, node IDs, bucket deletion, name erasure, the repair of volume
// replicas (§5) and the export of the deletion and erasure lists. It works on
// the catalogue and, for erasure, the HTTP API; the nodes move and destroy the
// data. cmd/store only maps flags onto these functions.
package admin
