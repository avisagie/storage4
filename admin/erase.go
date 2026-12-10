package admin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"storage4/catalogue"
	"storage4/names"
)

// API is how the admin tool reaches a running node: erasure needs the shard
// owner's lease, so it goes through the HTTP API (any node forwards to the
// owner).
type API struct {
	BaseURL string // e.g. http://node1:8080
	Token   string // bearer token; empty sends none
	// Do sends a request, e.g. (*http.Client).Do. Required.
	Do func(*http.Request) (*http.Response, error)
}

// Erase erases all versions of the name, after confirmation, with
// DELETE /b/{bucket}/{name}. nil means the node recorded the erasure (202), also
// for a name that does not exist; PendingErasures shows when the replicas have
// applied it. Errors never contain the name: they may end up in logs.
func Erase(ctx context.Context, api API, bucket, name string, c Confirm) error {
	if err := erase(ctx, api, bucket, name, c); err != nil {
		return fmt.Errorf("erase in bucket %q: %w", bucket, err)
	}
	return nil
}

func erase(ctx context.Context, api API, bucket, name string, c Confirm) error {
	if err := names.ValidateBucket(bucket); err != nil {
		return err
	}
	if err := names.ValidateName(name); err != nil {
		return err
	}
	if api.Do == nil || api.BaseURL == "" {
		return fmt.Errorf("%w: no node address", catalogue.ErrInvalidArgument)
	}
	if err := confirm(c, fmt.Sprintf("Erase all versions of %q in bucket %q? This cannot be undone.", name, bucket)); err != nil {
		return err
	}
	// Valid names need no escaping.
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, strings.TrimSuffix(api.BaseURL, "/")+"/b/"+bucket+"/"+name, nil)
	if err != nil {
		return errors.New("invalid node address")
	}
	if api.Token != "" {
		req.Header.Set("Authorization", "Bearer "+api.Token)
	}
	resp, err := api.Do(req)
	if err != nil {
		var u *url.Error // carries the URL, and so the name
		if errors.As(err, &u) {
			err = u.Err
		}
		return fmt.Errorf("request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
		return fmt.Errorf("node answered %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

// pendingLimit caps the count of PendingErasures per disk.
const pendingLimit = 1000

// DiskPending is a disk that still has erasures to apply.
type DiskPending struct {
	Disk    catalogue.DiskID
	Node    catalogue.NodeID
	State   catalogue.DiskState
	Pending int
	More    bool // there are more than Pending
}

// PendingErasures lists the disks that may still hold erased data, by disk ID.
// An empty list means every replica has applied every erasure. Gone disks are
// listed too: nothing will ever be applied there, so the drive itself has to be
// destroyed.
func PendingErasures(ctx context.Context, cat catalogue.Catalogue) ([]DiskPending, error) {
	disks, err := cat.Disks(ctx)
	if err != nil {
		return nil, fmt.Errorf("pending erasures: %w", err)
	}
	var out []DiskPending
	for _, d := range disks {
		locs, err := cat.PendingErasures(ctx, d.ID, pendingLimit+1)
		if err != nil {
			return nil, fmt.Errorf("pending erasures of disk %s: %w", d.ID, err)
		}
		if len(locs) > 0 {
			out = append(out, DiskPending{Disk: d.ID, Node: d.Node, State: d.State,
				Pending: min(len(locs), pendingLimit), More: len(locs) > pendingLimit})
		}
	}
	return out, nil
}
