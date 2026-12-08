/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package snapshot

import (
	"context"
	"time"

	"github.com/containerd/log"

	"github.com/containerd/nydus-snapshotter/pkg/auth"
	"github.com/containerd/nydus-snapshotter/pkg/daemon/types"
	mgr "github.com/containerd/nydus-snapshotter/pkg/manager"
	"github.com/containerd/nydus-snapshotter/pkg/rafs"
)

// startCredentialRenewal initializes the credential store, runs an initial
// reconciliation, and starts a background goroutine that periodically
// renews credentials and hot-reloads running nydusd daemons.
func startCredentialRenewal(ctx context.Context, interval time.Duration, managers []*mgr.Manager) {
	auth.InitCredentialStore(interval)
	reconcileCredentials(ctx, managers)

	log.G(ctx).WithField("interval", interval).Info("credential renewal initialized")
	go credentialRenewalLoop(ctx, interval, managers)
}

// credentialRenewalLoop is the background goroutine that periodically
// reconciles and renews credentials.
func credentialRenewalLoop(ctx context.Context, interval time.Duration, managers []*mgr.Manager) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reconcileCredentials(ctx, managers)
		}
	}
}

// Indirections over the auth package so tests can stand in for the
// renewable providers.
var (
	getStoredCredential = auth.GetStoredCredential
	renewCredential     = auth.RenewCredential
)

// authUpdater pushes a renewed credential to the daemon serving a mount.
type authUpdater interface {
	ID() string
	UpdateAuthConfig(snapshotID string, kc *auth.PassKeyChain) error
}

// reconcileCredentials reconciles the credential store against the live RAFS
// instances by walking managers -> daemons -> rafs, and renews all entries
// that should be active. Stale store entries (refs no longer backed by a
// running rafs) are evicted.
// 4 different situations are possible for each live ref:
// - entry in store, live in RAFS: renew + hot-reload (fusedev only)
// - entry not in store, live in RAFS: add + hot-reload (fusedev only)
// - entry not in store, not live in RAFS: nothing
// - entry in store, not live in RAFS: evict
//
// Only a mount whose credential came from a renewable provider counts as
// live. The renewable providers may answer for a host with a different
// identity than the one a mount was set up with, so pushing their answer to
// a mount that got its credential from labels or the CRI request can take
// away its access to the image. A record written before the source was
// tracked is skipped for the same reason.
func reconcileCredentials(ctx context.Context, managers []*mgr.Manager) {
	live := make(map[string]struct{})

	for _, m := range managers {
		for _, d := range m.ListDaemons() {
			if d.State() != types.DaemonStateRunning {
				continue
			}
			renewDaemonCredentials(ctx, d, d.RafsCache.List(), live)
		}
	}

	auth.EvictStaleCredentials(live)
}

// renewDaemonCredentials renews the credentials of one daemon's RAFS
// instances, pushes the ones that changed, and adds each renewed ref to live.
func renewDaemonCredentials(ctx context.Context, d authUpdater, instances map[string]*rafs.Rafs, live map[string]struct{}) {
	for _, r := range instances {
		if r.ImageID == "" {
			continue
		}

		logger := log.G(ctx).WithField("ref", r.ImageID).WithField("snapshot", r.SnapshotID)
		if !auth.CredentialSource(r.CredentialSource).Renewable() {
			logger.WithField("source", r.CredentialSource).Debug("skipping credential renewal for non-renewable source")
			continue
		}

		live[r.ImageID] = struct{}{}

		old := getStoredCredential(r.ImageID)
		logger.Debug("renewing credential entry")
		kc := renewCredential(r.ImageID)
		if kc == nil || (old != nil && old.ToBase64() == kc.ToBase64()) {
			continue
		}

		if err := d.UpdateAuthConfig(r.SnapshotID, kc); err != nil {
			logger.WithError(err).WithField("daemon", d.ID()).
				Warn("failed to hot-reload auth config")
		}
	}
}
