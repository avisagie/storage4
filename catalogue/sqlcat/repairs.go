package sqlcat

import (
	"context"
	"database/sql"
	"errors"

	"storage4/catalogue"
)

func (c *Catalogue) AddRepairTarget(ctx context.Context, id catalogue.VolumeID, disk catalogue.DiskID) error {
	return c.tx(ctx, false, func(tx *sql.Tx) error {
		// The volume row lock orders this against AddReplica.
		var state string
		if err := c.row(ctx, tx, "SELECT state FROM volumes WHERE volume_id = ?"+c.lockUpdate(), id.String()).Scan(&state); errors.Is(err, sql.ErrNoRows) {
			return catalogue.ErrVolumeNotFound
		} else if err != nil {
			return err
		}
		if state != string(catalogue.VolumeSealed) {
			return catalogue.ErrVolumeNotSealed
		}
		var dstate string
		switch err := c.row(ctx, tx, "SELECT state FROM disks WHERE disk_id = ?", disk.String()).Scan(&dstate); {
		case errors.Is(err, sql.ErrNoRows):
			return catalogue.ErrUnknownDisk
		case err != nil:
			return err
		case dstate != string(catalogue.DiskActive):
			return catalogue.ErrDiskUnavailable
		}
		var rstate string
		switch err := c.row(ctx, tx, "SELECT state FROM volume_replicas WHERE volume_id = ? AND disk_id = ?", id.String(), disk.String()).Scan(&rstate); {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return err
		case rstate == string(catalogue.ReplicaOK):
			return catalogue.ErrReplicaExists
		}
		_, err := c.exec(ctx, tx, "INSERT INTO repair_targets (volume_id, disk_id, created_ms) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
			id.String(), disk.String(), c.now())
		return err
	})
}

func (c *Catalogue) PendingRepairs(ctx context.Context, disk catalogue.DiskID) ([]catalogue.Volume, error) {
	return c.listVolumes(ctx,
		"SELECT "+volumeCols+" FROM volumes WHERE volume_id IN (SELECT volume_id FROM repair_targets WHERE disk_id = ?) ORDER BY volume_id",
		"SELECT "+replicaCols+" FROM volume_replicas r WHERE r.volume_id IN (SELECT volume_id FROM repair_targets WHERE disk_id = ?) ORDER BY r.volume_id, r.disk_id",
		disk.String())
}

func (c *Catalogue) CancelRepairTarget(ctx context.Context, id catalogue.VolumeID, disk catalogue.DiskID) error {
	return c.tx(ctx, false, func(tx *sql.Tx) error {
		// The volume row lock orders this against AddReplica and AddErasures.
		var one int
		if err := c.row(ctx, tx, "SELECT 1 FROM volumes WHERE volume_id = ?"+c.lockUpdate(), id.String()).Scan(&one); errors.Is(err, sql.ErrNoRows) {
			return nil
		} else if err != nil {
			return err
		}
		n, err := c.exec(ctx, tx, "DELETE FROM repair_targets WHERE volume_id = ? AND disk_id = ?", id.String(), disk.String())
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		var dstate string
		if err := c.row(ctx, tx, "SELECT state FROM disks WHERE disk_id = ?", disk.String()).Scan(&dstate); err != nil {
			return err
		}
		if dstate == string(catalogue.DiskGone) {
			return nil
		}
		var rstate string
		if err := c.row(ctx, tx, "SELECT state FROM volume_replicas WHERE volume_id = ? AND disk_id = ?", id.String(), disk.String()).Scan(&rstate); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if rstate == string(catalogue.ReplicaOK) {
			return nil
		}
		if _, err := c.exec(ctx, tx, `INSERT INTO volume_replicas (volume_id, disk_id, state) VALUES (?, ?, 'failed')
			ON CONFLICT (volume_id, disk_id) DO UPDATE SET state = 'failed'`, id.String(), disk.String()); err != nil {
			return err
		}
		_, err = c.exec(ctx, tx, `INSERT INTO erasure_targets (volume_id, seq, disk_id)
			SELECT volume_id, seq, ? FROM erasures WHERE volume_id = ?
			ON CONFLICT (volume_id, seq, disk_id) DO UPDATE SET applied_ms = NULL`, disk.String(), id.String())
		return err
	})
}
