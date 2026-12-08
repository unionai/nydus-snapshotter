/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"github.com/containerd/log"

	"github.com/containerd/nydus-snapshotter/pkg/auth"
	"github.com/containerd/nydus-snapshotter/pkg/daemon/types"
	mgr "github.com/containerd/nydus-snapshotter/pkg/manager"
	"github.com/containerd/nydus-snapshotter/pkg/rafs"
)

// startCredentialRenewal initializes the credential store and starts a
// background goroutine that reconciles once right away, then periodically
// renews credentials and hot-reloads running nydusd daemons. The returned
// channel is closed when the goroutine exits after ctx is done.
func startCredentialRenewal(ctx context.Context, interval time.Duration, managers []*mgr.Manager) <-chan struct{} {
	auth.InitCredentialStore(interval)

	log.G(ctx).WithField("interval", interval).Info("credential renewal initialized")
	done := make(chan struct{})
	go func() {
		defer close(done)
		credentialRenewalLoop(ctx, interval, managers)
	}()
	return done
}

// credentialRenewalLoop is the background goroutine that reconciles and
// renews credentials. The first pass runs here rather than at startup
// because it can wait on credential plugins, and the snapshotter's socket
// should not wait for them.
func credentialRenewalLoop(ctx context.Context, interval time.Duration, managers []*mgr.Manager) {
	reconcileCredentials(ctx, managers)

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
// providers.
var (
	getStoredCredential = auth.GetStoredCredential
	renewCredential     = auth.RenewCredential
	renewFromKubelet    = auth.RenewFromKubelet
)

// criPushed holds, per snapshot, a fingerprint of the last credential pushed
// to a CRI-sourced mount. Such mounts have no renewal store entry to compare
// against, and the fingerprint keeps the secret itself out of memory.
var criPushed = &fingerprints{m: make(map[string]string)}

// fingerprints is a mutex-guarded map from snapshot ID to fingerprint.
// Reconciliations never overlap, but tests reset it while an earlier test's
// renewal goroutine may still be running.
type fingerprints struct {
	mu sync.Mutex
	m  map[string]string
}

func (f *fingerprints) get(id string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.m[id]
}

func (f *fingerprints) set(id, fp string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.m[id] = fp
}

// retain drops every entry whose snapshot ID is not in keep.
func (f *fingerprints) retain(keep map[string]struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id := range f.m {
		if _, ok := keep[id]; !ok {
			delete(f.m, id)
		}
	}
}

func (f *fingerprints) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.m = make(map[string]string)
}

// authUpdater pushes a renewed credential to the daemon serving a mount.
type authUpdater interface {
	ID() string
	UpdateAuthConfig(snapshotID string, kc *auth.PassKeyChain) error
}

// reconcileRound collects what one reconciliation saw across all daemons.
type reconcileRound struct {
	// live holds the refs of mounts with a renewable source.
	live map[string]struct{}
	// criSeen holds the snapshot IDs of CRI-sourced mounts.
	criSeen map[string]struct{}
	// criRefs holds the refs of CRI-sourced mounts.
	criRefs map[string]struct{}
}

func newReconcileRound() *reconcileRound {
	return &reconcileRound{
		live:    make(map[string]struct{}),
		criSeen: make(map[string]struct{}),
		criRefs: make(map[string]struct{}),
	}
}

// metricRefs returns the refs whose renewal series must be kept: those of
// every mount renewed through either path.
func (r *reconcileRound) metricRefs() map[string]struct{} {
	refs := make(map[string]struct{}, len(r.live)+len(r.criRefs))
	for ref := range r.live {
		refs[ref] = struct{}{}
	}
	for ref := range r.criRefs {
		refs[ref] = struct{}{}
	}
	return refs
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
// tracked is skipped for the same reason. A CRI-sourced mount is renewed
// only from the kubelet credential-provider plugins, and only with the same
// username; see renewCRIMount.
func reconcileCredentials(ctx context.Context, managers []*mgr.Manager) {
	round := newReconcileRound()

	for _, m := range managers {
		for _, d := range m.ListDaemons() {
			reconcileDaemon(ctx, d, d.State() == types.DaemonStateRunning, d.RafsCache.List(), round)
		}
	}

	round.finish()
}

// reconcileDaemon renews a running daemon's mounts. A daemon being restarted
// still serves its mounts afterwards, so they are recorded to keep their
// metrics, fingerprints and store entries through the restart, and renewal
// waits for a pass that finds the daemon running.
func reconcileDaemon(ctx context.Context, d authUpdater, running bool, instances map[string]*rafs.Rafs, round *reconcileRound) {
	if !running {
		round.record(instances)
		return
	}
	renewDaemonCredentials(ctx, d, instances, round)
}

// record marks instances as seen without renewing them.
func (r *reconcileRound) record(instances map[string]*rafs.Rafs) {
	for _, inst := range instances {
		if inst.ImageID == "" {
			continue
		}
		source := auth.CredentialSource(inst.CredentialSource)
		switch {
		case source == auth.CredentialSourceCRI:
			r.criSeen[inst.SnapshotID] = struct{}{}
			r.criRefs[inst.ImageID] = struct{}{}
		case source.Renewable():
			r.live[inst.ImageID] = struct{}{}
		}
	}
}

// finish drops what no mount seen in the round needs any more.
func (r *reconcileRound) finish() {
	auth.EvictStaleCredentials(r.live)
	auth.PruneRenewalMetrics(r.metricRefs())
	criPushed.retain(r.criSeen)
}

// renewDaemonCredentials renews the credentials of one daemon's RAFS
// instances and pushes the ones that changed.
func renewDaemonCredentials(ctx context.Context, d authUpdater, instances map[string]*rafs.Rafs, round *reconcileRound) {
	round.record(instances)
	for _, r := range instances {
		if r.ImageID == "" {
			continue
		}

		logger := log.G(ctx).WithField("ref", r.ImageID).WithField("snapshot", r.SnapshotID)
		source := auth.CredentialSource(r.CredentialSource)
		if source == auth.CredentialSourceCRI {
			renewCRIMount(ctx, d, r)
			continue
		}
		if !source.Renewable() {
			logger.WithField("source", r.CredentialSource).Debug("skipping credential renewal for non-renewable source")
			continue
		}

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

// renewCRIMount renews a mount whose credential came with the CRI request.
// Kubelet builds that credential from its own credential-provider plugins,
// so the snapshotter's kubelet provider, running the same plugins, can
// refresh it. The username check guards against the plugins now answering
// with a different identity than the one kubelet sent, such as when the
// credential came from an imagePullSecret. No other provider is asked: its
// identity for the host can differ from kubelet's.
//
// A CRI-sourced mount does not keep the ref's store entry live, because its
// renewal never reads or writes the store.
func renewCRIMount(ctx context.Context, d authUpdater, r *rafs.Rafs) {
	logger := log.G(ctx).WithField("ref", r.ImageID).WithField("snapshot", r.SnapshotID)
	if r.CredentialUsername == "" {
		// A token without a username names no identity to match.
		logger.Debug("skipping credential renewal for CRI mount without a recorded username")
		return
	}

	// Counting follows RenewCredential: a miss is a failure only for a
	// credential renewed before, which is now going stale. A mount the
	// plugins never covered, such as one using an imagePullSecret, would
	// otherwise report a failure on every tick.
	kc := renewFromKubelet(r.ImageID)
	if kc == nil {
		if criPushed.get(r.SnapshotID) != "" {
			logger.Warn("renewed CRI credential could not be renewed from the kubelet provider")
			auth.CountCRIRenewal(r.ImageID, false)
		}
		return
	}
	if kc.Username != r.CredentialUsername {
		logger.Debug("skipping credential renewal: kubelet provider answered with a different username")
		return
	}
	auth.CountCRIRenewal(r.ImageID, true)

	fp := fingerprint(kc)
	if criPushed.get(r.SnapshotID) == fp {
		return
	}
	if err := d.UpdateAuthConfig(r.SnapshotID, kc); err != nil {
		logger.WithError(err).WithField("daemon", d.ID()).
			Warn("failed to hot-reload auth config")
		return
	}
	criPushed.set(r.SnapshotID, fp)
}

func fingerprint(kc *auth.PassKeyChain) string {
	sum := sha256.Sum256([]byte(kc.ToBase64()))
	return hex.EncodeToString(sum[:])
}
