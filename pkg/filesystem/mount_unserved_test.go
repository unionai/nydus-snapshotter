/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package filesystem

import (
	"context"
	"testing"

	snpkg "github.com/containerd/containerd/v2/pkg/snapshotters"
	"github.com/stretchr/testify/require"

	"github.com/containerd/nydus-snapshotter/config"
	"github.com/containerd/nydus-snapshotter/pkg/daemon"
	"github.com/containerd/nydus-snapshotter/pkg/manager"
	racache "github.com/containerd/nydus-snapshotter/pkg/rafs"
	"github.com/containerd/nydus-snapshotter/pkg/store"
)

// Recovery skips a daemon whose configuration cannot be loaded, keeps its
// record, and still caches its RAFS instances. Mounting such a snapshot again
// must not return early as if a daemon served it: the stale instance is
// dropped and the mount goes on to set up a new daemon.
func TestMountReplacesRafsOfSkippedDaemon(t *testing.T) {
	rootDir := t.TempDir()
	require.NoError(t, config.ProcessConfigurations(&config.SnapshotterConfig{
		Root:         rootDir,
		DaemonMode:   string(config.DaemonModeDedicated),
		DaemonConfig: config.DaemonConfig{FsDriver: config.FsDriverFusedev},
	}))

	db, err := store.NewDatabase(rootDir)
	require.NoError(t, err)
	m, err := manager.NewManager(manager.Opt{
		Database: db,
		RootDir:  rootDir,
		FsDriver: config.FsDriverFusedev,
	})
	require.NoError(t, err)

	// A daemon record whose config.json is missing, serving one snapshot.
	d, err := daemon.NewDaemon(
		daemon.WithSocketDir(rootDir),
		daemon.WithConfigDir(rootDir),
		daemon.WithLogDir(rootDir),
		daemon.WithFsDriver(config.FsDriverFusedev),
		daemon.WithDaemonMode(config.DaemonModeDedicated),
	)
	require.NoError(t, err)
	require.NoError(t, m.AddDaemon(d))
	const snapshotID = "skipped-snapshot"
	require.NoError(t, m.AddRafsInstance(&racache.Rafs{
		SnapshotID: snapshotID,
		DaemonID:   d.ID(),
		FsDriver:   config.FsDriverFusedev,
		ImageID:    "registry.example.com/app:latest",
	}))
	t.Cleanup(func() { racache.RafsGlobalCache.Remove(snapshotID) })

	recovering := map[string]*daemon.Daemon{}
	live := map[string]*daemon.Daemon{}
	require.NoError(t, m.Recover(context.Background(), &recovering, &live))
	require.Nil(t, m.GetByDaemonID(d.ID()))
	require.NotNil(t, racache.RafsGlobalCache.Get(snapshotID))

	fs := &Filesystem{enabledManagers: map[string]*manager.Manager{config.FsDriverFusedev: m}}
	labels := map[string]string{snpkg.TargetRefLabel: "registry.example.com/app:latest"}
	err = fs.Mount(context.Background(), snapshotID, labels, nil)

	// The mount went on to set up a new instance, which stops here because the
	// test has no bootstrap; a failed mount cleans up the new instance.
	require.ErrorContains(t, err, "find bootstrap file")
	require.Nil(t, racache.RafsGlobalCache.Get(snapshotID))

	ds, err := store.NewDaemonRafsStore(db)
	require.NoError(t, err)
	var daemonIDs, snapshotIDs []string
	require.NoError(t, ds.WalkDaemons(context.Background(), func(s *daemon.ConfigState) error {
		daemonIDs = append(daemonIDs, s.ID)
		return nil
	}))
	require.NoError(t, ds.WalkRafsInstances(context.Background(), func(r *racache.Rafs) error {
		snapshotIDs = append(snapshotIDs, r.SnapshotID)
		return nil
	}))
	// The skipped daemon's record is kept; its stale RAFS record is gone, so a
	// successful mount could persist the new instance under the same ID.
	require.Equal(t, []string{d.ID()}, daemonIDs)
	require.Empty(t, snapshotIDs)
}
