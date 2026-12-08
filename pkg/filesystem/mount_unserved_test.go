/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package filesystem

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	snpkg "github.com/containerd/containerd/v2/pkg/snapshotters"
	"github.com/stretchr/testify/require"

	"github.com/containerd/nydus-snapshotter/config"
	"github.com/containerd/nydus-snapshotter/config/daemonconfig"
	"github.com/containerd/nydus-snapshotter/pkg/cache"
	"github.com/containerd/nydus-snapshotter/pkg/daemon"
	"github.com/containerd/nydus-snapshotter/pkg/daemon/types"
	"github.com/containerd/nydus-snapshotter/pkg/manager"
	racache "github.com/containerd/nydus-snapshotter/pkg/rafs"
	"github.com/containerd/nydus-snapshotter/pkg/signature"
	"github.com/containerd/nydus-snapshotter/pkg/store"
)

const (
	unservedSnapshotID = "skipped-snapshot"
	unservedImageRef   = "registry.example.com/app:latest"
)

type unservedFixture struct {
	db *store.Database
	m  *manager.Manager
	fs *Filesystem
	d  *daemon.Daemon
}

// newUnservedFixture records a dedicated fusedev daemon whose config.json is
// missing and the RAFS instance it served, then runs recovery, which skips the
// daemon but caches the instance. setupSocket runs after the daemon's socket
// directory exists and before recovery.
func newUnservedFixture(t *testing.T, setupSocket func(sock string)) *unservedFixture {
	// Not t.TempDir: its path can exceed the unix socket path limit.
	rootDir, err := os.MkdirTemp("", "nydus-unserved")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(rootDir) })

	require.NoError(t, config.ProcessConfigurations(&config.SnapshotterConfig{
		Root:          rootDir,
		DaemonMode:    string(config.DaemonModeDedicated),
		DaemonConfig:  config.DaemonConfig{FsDriver: config.FsDriverFusedev},
		LoggingConfig: config.LoggingConfig{LogDir: filepath.Join(rootDir, "logs")},
	}))

	db, err := store.NewDatabase(rootDir)
	require.NoError(t, err)
	fuseTemplate := &daemonconfig.FuseDaemonConfig{Device: &daemonconfig.DeviceConfig{}}
	fuseTemplate.Device.Backend.BackendType = "registry"
	var template daemonconfig.DaemonConfig = fuseTemplate
	m, err := manager.NewManager(manager.Opt{
		Database:     db,
		RootDir:      rootDir,
		FsDriver:     config.FsDriverFusedev,
		DaemonConfig: &template,
	})
	require.NoError(t, err)

	// The mountpoint a dedicated daemon uses, which the replacement reuses.
	oldMountpoint := filepath.Join(config.GetSnapshotsRootDir(), unservedSnapshotID, "mnt")
	require.NoError(t, os.MkdirAll(oldMountpoint, 0755))
	d, err := daemon.NewDaemon(
		daemon.WithSocketDir(filepath.Join(rootDir, "socket")),
		daemon.WithConfigDir(filepath.Join(rootDir, "config")),
		daemon.WithLogDir(filepath.Join(rootDir, "logs")),
		daemon.WithFsDriver(config.FsDriverFusedev),
		daemon.WithDaemonMode(config.DaemonModeDedicated),
		daemon.WithMountpoint(oldMountpoint),
	)
	require.NoError(t, err)
	require.NoError(t, m.AddDaemon(d))
	require.NoError(t, m.AddRafsInstance(&racache.Rafs{
		SnapshotID: unservedSnapshotID,
		DaemonID:   d.ID(),
		FsDriver:   config.FsDriverFusedev,
		ImageID:    unservedImageRef,
		Mountpoint: oldMountpoint,
	}))
	t.Cleanup(func() { racache.RafsGlobalCache.Remove(unservedSnapshotID) })

	require.NoError(t, os.MkdirAll(filepath.Dir(d.GetAPISock()), 0755))
	setupSocket(d.GetAPISock())

	recovering := map[string]*daemon.Daemon{}
	live := map[string]*daemon.Daemon{}
	require.NoError(t, m.Recover(context.Background(), &recovering, &live))
	require.Nil(t, m.GetByDaemonID(d.ID()))
	require.NotNil(t, racache.RafsGlobalCache.Get(unservedSnapshotID))

	cacheMgr, err := cache.NewManager(cache.Opt{CacheDir: filepath.Join(rootDir, "cache"), Database: db})
	require.NoError(t, err)
	verifier, err := signature.NewVerifier("", false)
	require.NoError(t, err)

	return &unservedFixture{
		db: db,
		m:  m,
		fs: &Filesystem{
			enabledManagers: map[string]*manager.Manager{config.FsDriverFusedev: m},
			cacheMgr:        cacheMgr,
			verifier:        verifier,
		},
		d: d,
	}
}

func (f *unservedFixture) mount() error {
	labels := map[string]string{snpkg.TargetRefLabel: unservedImageRef}
	return f.fs.Mount(context.Background(), unservedSnapshotID, labels, nil)
}

func (f *unservedFixture) stored(t *testing.T) (daemonIDs, snapshotIDs []string) {
	ds, err := store.NewDaemonRafsStore(f.db)
	require.NoError(t, err)
	require.NoError(t, ds.WalkDaemons(context.Background(), func(s *daemon.ConfigState) error {
		daemonIDs = append(daemonIDs, s.ID)
		return nil
	}))
	require.NoError(t, ds.WalkRafsInstances(context.Background(), func(r *racache.Rafs) error {
		snapshotIDs = append(snapshotIDs, r.SnapshotID)
		return nil
	}))
	return daemonIDs, snapshotIDs
}

// A skipped daemon that died left a stale socket behind. Mounting its snapshot
// again clears the socket, drops the stale instance and the daemon's record,
// and mounts the snapshot with a new daemon. The test has no nydusd binary, so the mount gets as far as
// creating the new daemon, its mountpoint and its config, and fails to start it.
func TestMountReplacesRafsOfDeadSkippedDaemon(t *testing.T) {
	f := newUnservedFixture(t, func(sock string) {
		l, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
		require.NoError(t, err)
		l.SetUnlinkOnClose(false)
		require.NoError(t, l.Close())
	})

	bootstrap := filepath.Join(config.GetSnapshotsRootDir(), unservedSnapshotID, "fs", "image", "image.boot")
	require.NoError(t, os.MkdirAll(filepath.Dir(bootstrap), 0755))
	require.NoError(t, writeFakeV5Bootstrap(bootstrap))

	// Mount does not return the error from starting nydusd (that predates
	// this test), so check the state it left instead of its result.
	_ = f.mount()

	require.NoFileExists(t, f.d.GetAPISock(), "the dead daemon's socket should be cleared")
	require.DirExists(t, filepath.Join(config.GetSnapshotsRootDir(), unservedSnapshotID, "mnt"),
		"the new daemon's mountpoint should be set up")

	instance := racache.RafsGlobalCache.Get(unservedSnapshotID)
	require.NotNil(t, instance)
	require.NotEqual(t, f.d.ID(), instance.DaemonID, "the snapshot should be assigned to a new daemon")
	newDaemon := f.m.GetByDaemonID(instance.DaemonID)
	require.NotNil(t, newDaemon)
	require.FileExists(t, newDaemon.ConfigFile(""), "the new daemon's config should be written")

	daemonIDs, _ := f.stored(t)
	require.Equal(t, []string{newDaemon.ID()}, daemonIDs,
		"the dead daemon's record is replaced by the new one's")
}

// A skipped daemon whose API socket still accepts connections keeps its
// instance, and the mount fails with an error that names it, whether the
// daemon answers its state request or not.
func TestMountRefusesRafsOfLiveSkippedDaemon(t *testing.T) {
	for name, handler := range map[string]http.HandlerFunc{
		"answers": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(types.DaemonInfo{ID: "live", State: types.DaemonStateRunning})
		},
		"fails its state request": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newUnservedFixture(t, func(sock string) {
				srv := httptest.NewUnstartedServer(handler)
				l, err := net.Listen("unix", sock)
				require.NoError(t, err)
				srv.Listener = l
				srv.Start()
				t.Cleanup(srv.Close)
			})
			// A mountpoint under a regular file fails statfs with ENOTDIR,
			// so the mount fails differently if its mount is checked before
			// the socket.
			notDir := filepath.Join(t.TempDir(), "file")
			require.NoError(t, os.WriteFile(notDir, nil, 0644))
			racache.RafsGlobalCache.Get(unservedSnapshotID).SetMountpoint(filepath.Join(notDir, "mnt"))

			err := f.mount()

			require.ErrorContains(t, err, f.d.ID())
			require.ErrorContains(t, err, "does not manage")
			require.FileExists(t, f.d.GetAPISock())
			require.NotNil(t, racache.RafsGlobalCache.Get(unservedSnapshotID))

			daemonIDs, snapshotIDs := f.stored(t)
			require.Equal(t, []string{f.d.ID()}, daemonIDs)
			require.Equal(t, []string{unservedSnapshotID}, snapshotIDs)
		})
	}
}

// A skipped daemon whose socket is gone but whose mount still answers may be
// running, so its instance is kept and the mount fails. /proc stands in for
// the daemon's FUSE mount, which the test can't create.
func TestMountRefusesRafsWhoseMountStillAnswers(t *testing.T) {
	if !mountedAt("/proc") {
		t.Skip("/proc is not a mountpoint here")
	}
	f := newUnservedFixture(t, func(string) {})
	racache.RafsGlobalCache.Get(unservedSnapshotID).SetMountpoint("/proc")

	err := f.mount()

	require.ErrorContains(t, err, "still mounted at /proc")
	require.ErrorContains(t, err, f.d.ID())
	instance := racache.RafsGlobalCache.Get(unservedSnapshotID)
	require.NotNil(t, instance)
	require.Equal(t, f.d.ID(), instance.DaemonID)

	daemonIDs, snapshotIDs := f.stored(t)
	require.Equal(t, []string{f.d.ID()}, daemonIDs)
	require.Equal(t, []string{unservedSnapshotID}, snapshotIDs)
}

// mountedAt reports whether mountinfo lists a mount at path, independently of
// the helpers under test.
func mountedAt(path string) bool {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		if fields := strings.Fields(line); len(fields) > 4 && fields[4] == path {
			return true
		}
	}
	return false
}

func TestFuseMountState(t *testing.T) {
	dir := t.TempDir()
	for _, path := range []string{"", dir, filepath.Join(dir, "missing")} {
		state, err := fuseMountState(path)
		require.NoError(t, err, path)
		require.Equal(t, fuseMountAbsent, state, path)
	}
}

// A dead skipped daemon's FUSE mount reports ENOTCONN to statfs, even when
// stat is answered from cached attributes. That mount is detached lazily, so
// containers still holding it can't make the detach fail, and the snapshot is
// mounted with a new daemon.
func TestMountDetachesDisconnectedMountOfDeadSkippedDaemon(t *testing.T) {
	f := newUnservedFixture(t, func(string) {})
	mountpoint := racache.RafsGlobalCache.Get(unservedSnapshotID).GetMountpoint()

	origStatfs, origUnmount := statfs, unmount
	t.Cleanup(func() { statfs, unmount = origStatfs, origUnmount })
	statfs = func(path string, st *syscall.Statfs_t) error {
		if path == mountpoint {
			return syscall.ENOTCONN
		}
		return origStatfs(path, st)
	}
	var detached []string
	unmount = func(path string, flags int) error {
		if flags&syscall.MNT_DETACH == 0 {
			return syscall.EBUSY
		}
		detached = append(detached, path)
		return nil
	}

	bootstrap := filepath.Join(config.GetSnapshotsRootDir(), unservedSnapshotID, "fs", "image", "image.boot")
	require.NoError(t, os.MkdirAll(filepath.Dir(bootstrap), 0755))
	require.NoError(t, writeFakeV5Bootstrap(bootstrap))

	_ = f.mount()

	require.Equal(t, []string{mountpoint}, detached)
	instance := racache.RafsGlobalCache.Get(unservedSnapshotID)
	require.NotNil(t, instance)
	require.NotEqual(t, f.d.ID(), instance.DaemonID, "the snapshot should be assigned to a new daemon")
}
