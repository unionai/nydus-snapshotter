/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package snapshot

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/containerd/nydus-snapshotter/pkg/auth"
	mgr "github.com/containerd/nydus-snapshotter/pkg/manager"
	"github.com/containerd/nydus-snapshotter/pkg/rafs"
)

// TestStartCredentialRenewalLifecycle verifies that the renewal goroutine
// starts, ticks, and stops cleanly on context cancellation. The managers
// list is empty so reconcile is a no-op each tick.
func TestStartCredentialRenewalLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())

	startCredentialRenewal(ctx, 30*time.Millisecond, []*mgr.Manager{})

	// Let it tick a few times without error.
	time.Sleep(100 * time.Millisecond)

	cancel()
	// Give goroutine time to observe cancellation.
	time.Sleep(60 * time.Millisecond)
}

type pushedAuth struct {
	snapshotID string
	username   string
}

// fakeDaemon records the credentials pushed to it instead of calling nydusd.
type fakeDaemon struct {
	pushed []pushedAuth
}

func (f *fakeDaemon) ID() string { return "fake-daemon" }

func (f *fakeDaemon) UpdateAuthConfig(snapshotID string, kc *auth.PassKeyChain) error {
	f.pushed = append(f.pushed, pushedAuth{snapshotID: snapshotID, username: kc.Username})
	return nil
}

// stubRenewal makes the renewable providers answer every ref with renewed and
// the store hold stored for every ref. The kubelet provider is off and no
// CRI mount has been pushed to.
func stubRenewal(t *testing.T, stored, renewed *auth.PassKeyChain) {
	t.Helper()
	oldGet, oldRenew, oldKubelet := getStoredCredential, renewCredential, renewFromKubelet
	t.Cleanup(func() {
		getStoredCredential, renewCredential, renewFromKubelet = oldGet, oldRenew, oldKubelet
		criPushed.reset()
	})
	getStoredCredential = func(string) *auth.PassKeyChain { return stored }
	renewCredential = func(string) *auth.PassKeyChain { return renewed }
	renewFromKubelet = func(string) *auth.PassKeyChain { return nil }
	criPushed.reset()
}

func TestRenewDaemonCredentialsBySource(t *testing.T) {
	const ref = "registry.example.com/team/app:v1"
	stored := &auth.PassKeyChain{Username: "fake-old-user", Password: "fake-old-pass"}
	renewed := &auth.PassKeyChain{Username: "fake-new-user", Password: "fake-new-pass"}

	tests := []struct {
		name       string
		source     auth.CredentialSource
		stored     *auth.PassKeyChain
		renewed    *auth.PassKeyChain
		wantPushed bool
	}{
		{name: "cri is not pushed from the renewable providers", source: auth.CredentialSourceCRI, stored: stored, renewed: renewed},
		{name: "cri with no stored entry is not pushed from the renewable providers", source: auth.CredentialSourceCRI, renewed: renewed},
		{name: "labels is never pushed", source: auth.CredentialSourceLabels, stored: stored, renewed: renewed},
		{name: "labels with no stored entry is never pushed", source: auth.CredentialSourceLabels, renewed: renewed},
		{name: "none is never pushed", source: auth.CredentialSourceNone, renewed: renewed},
		{name: "record without a source is skipped", source: auth.CredentialSourceUnknown, renewed: renewed},
		{name: "renewable is pushed when the credential changes", source: auth.CredentialSourceRenewable, stored: stored, renewed: renewed, wantPushed: true},
		{name: "renewable with no stored entry is pushed", source: auth.CredentialSourceRenewable, renewed: renewed, wantPushed: true},
		{name: "renewable is not pushed when the credential is unchanged", source: auth.CredentialSourceRenewable, stored: renewed, renewed: renewed},
		{name: "renewable is not pushed when renewal finds nothing", source: auth.CredentialSourceRenewable, stored: stored},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stubRenewal(t, tt.stored, tt.renewed)
			d := &fakeDaemon{}
			round := newReconcileRound()
			instances := map[string]*rafs.Rafs{
				"snap-1": {SnapshotID: "snap-1", ImageID: ref, CredentialSource: string(tt.source), CredentialUsername: "fake-new-user"},
			}

			renewDaemonCredentials(t.Context(), d, instances, round)

			if tt.wantPushed {
				assert.Equal(t, []pushedAuth{{snapshotID: "snap-1", username: "fake-new-user"}}, d.pushed)
			} else {
				assert.Empty(t, d.pushed)
			}
			_, isLive := round.live[ref]
			assert.Equal(t, tt.source.Renewable(), isLive,
				"only a renewable mount keeps its store entry from eviction")
		})
	}
}

// A daemon can serve mounts of different sources; only the renewable one is
// pushed.
func TestRenewDaemonCredentialsMixedSources(t *testing.T) {
	stubRenewal(t, nil, &auth.PassKeyChain{Username: "fake-new-user", Password: "fake-new-pass"})
	d := &fakeDaemon{}
	instances := map[string]*rafs.Rafs{
		"snap-cri":       {SnapshotID: "snap-cri", ImageID: "registry.example.com/a:v1", CredentialSource: string(auth.CredentialSourceCRI)},
		"snap-labels":    {SnapshotID: "snap-labels", ImageID: "registry.example.com/b:v1", CredentialSource: string(auth.CredentialSourceLabels)},
		"snap-legacy":    {SnapshotID: "snap-legacy", ImageID: "registry.example.com/c:v1"},
		"snap-renewable": {SnapshotID: "snap-renewable", ImageID: "registry.example.com/d:v1", CredentialSource: string(auth.CredentialSourceRenewable)},
	}

	renewDaemonCredentials(t.Context(), d, instances, newReconcileRound())

	assert.Equal(t, []pushedAuth{{snapshotID: "snap-renewable", username: "fake-new-user"}}, d.pushed)
}

// Two mounts of one ref can have different sources. With the kubelet provider
// off, only the renewable one is pushed, and it alone keeps the ref's store
// entry live.
func TestRenewDaemonCredentialsSharedRef(t *testing.T) {
	const ref = "registry.example.com/team/app:v1"
	stubRenewal(t, nil, &auth.PassKeyChain{Username: "fake-new-user", Password: "fake-new-pass"})

	// Map iteration order is random; repeat so both orders are exercised.
	for i := 0; i < 20; i++ {
		d := &fakeDaemon{}
		round := newReconcileRound()
		instances := map[string]*rafs.Rafs{
			"snap-cri":       {SnapshotID: "snap-cri", ImageID: ref, CredentialSource: string(auth.CredentialSourceCRI)},
			"snap-renewable": {SnapshotID: "snap-renewable", ImageID: ref, CredentialSource: string(auth.CredentialSourceRenewable)},
		}

		renewDaemonCredentials(t.Context(), d, instances, round)

		assert.Equal(t, []pushedAuth{{snapshotID: "snap-renewable", username: "fake-new-user"}}, d.pushed)
		assert.Contains(t, round.live, ref)
	}
}

// stubKubelet makes the kubelet provider answer every ref with kc and counts
// its calls.
func stubKubelet(t *testing.T, kc *auth.PassKeyChain) *int {
	t.Helper()
	calls := 0
	renewFromKubelet = func(string) *auth.PassKeyChain {
		calls++
		return kc
	}
	return &calls
}

func TestRenewCRIMount(t *testing.T) {
	const ref = "registry.example.com/team/app:v1"
	// The renewable providers answer with another identity; a CRI mount must
	// never get it.
	other := &auth.PassKeyChain{Username: "fake-docker-user", Password: "fake-docker-pass"}
	sameUser := &auth.PassKeyChain{Username: "fake-kubelet-user", Password: "fake-token-v2"}
	otherUser := &auth.PassKeyChain{Username: "fake-someone-else", Password: "fake-token-v2"}

	tests := []struct {
		name       string
		recorded   string
		kubelet    *auth.PassKeyChain
		kubeletOff bool
		wantPushed bool
	}{
		{name: "same username is pushed", recorded: "fake-kubelet-user", kubelet: sameUser, wantPushed: true},
		{name: "different username is not pushed", recorded: "fake-kubelet-user", kubelet: otherUser},
		{name: "kubelet provider off is not pushed", recorded: "fake-kubelet-user", kubeletOff: true},
		{name: "kubelet provider has nothing", recorded: "fake-kubelet-user", kubelet: nil},
		{name: "no recorded username is not pushed", recorded: "", kubelet: &auth.PassKeyChain{Password: "fake-token"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stubRenewal(t, other, other)
			if !tt.kubeletOff {
				stubKubelet(t, tt.kubelet)
			}
			d := &fakeDaemon{}
			round := newReconcileRound()
			instances := map[string]*rafs.Rafs{
				"snap-cri": {SnapshotID: "snap-cri", ImageID: ref, CredentialSource: string(auth.CredentialSourceCRI), CredentialUsername: tt.recorded},
			}

			renewDaemonCredentials(t.Context(), d, instances, round)

			if tt.wantPushed {
				assert.Equal(t, []pushedAuth{{snapshotID: "snap-cri", username: "fake-kubelet-user"}}, d.pushed)
			} else {
				assert.Empty(t, d.pushed)
			}
			assert.NotContains(t, round.live, ref, "a CRI mount does not keep the store entry live")
			assert.Contains(t, round.criSeen, "snap-cri")
		})
	}
}

// The kubelet provider caches its answer, so most ticks return the credential
// already pushed. Only a new credential is pushed again.
func TestRenewCRIMountPushesOnlyChanges(t *testing.T) {
	const ref = "registry.example.com/team/app:v1"
	stubRenewal(t, nil, nil)
	v1 := &auth.PassKeyChain{Username: "fake-kubelet-user", Password: "fake-token-v1"}
	v2 := &auth.PassKeyChain{Username: "fake-kubelet-user", Password: "fake-token-v2"}
	current := v1
	renewFromKubelet = func(string) *auth.PassKeyChain { return current }

	d := &fakeDaemon{}
	instances := map[string]*rafs.Rafs{
		"snap-cri": {SnapshotID: "snap-cri", ImageID: ref, CredentialSource: string(auth.CredentialSourceCRI), CredentialUsername: "fake-kubelet-user"},
	}

	renewDaemonCredentials(t.Context(), d, instances, newReconcileRound())
	renewDaemonCredentials(t.Context(), d, instances, newReconcileRound())
	assert.Len(t, d.pushed, 1, "the same credential is pushed once")

	current = v2
	renewDaemonCredentials(t.Context(), d, instances, newReconcileRound())
	assert.Len(t, d.pushed, 2, "a new credential is pushed")
	criPushed.mu.Lock()
	for _, fp := range criPushed.m {
		assert.NotContains(t, fp, "fake-token", "only a fingerprint of the secret is kept")
	}
	criPushed.mu.Unlock()
}

// A failed push is retried on the next tick.
func TestRenewCRIMountRetriesFailedPush(t *testing.T) {
	stubRenewal(t, nil, nil)
	stubKubelet(t, &auth.PassKeyChain{Username: "fake-kubelet-user", Password: "fake-token"})
	d := &failingDaemon{failures: 1}
	instances := map[string]*rafs.Rafs{
		"snap-cri": {SnapshotID: "snap-cri", ImageID: "registry.example.com/team/app:v1", CredentialSource: string(auth.CredentialSourceCRI), CredentialUsername: "fake-kubelet-user"},
	}

	renewDaemonCredentials(t.Context(), d, instances, newReconcileRound())
	renewDaemonCredentials(t.Context(), d, instances, newReconcileRound())

	assert.Equal(t, 2, d.attempts)
}

type failingDaemon struct {
	failures int
	attempts int
}

func (f *failingDaemon) ID() string { return "fake-daemon" }

func (f *failingDaemon) UpdateAuthConfig(string, *auth.PassKeyChain) error {
	f.attempts++
	if f.attempts <= f.failures {
		return errors.New("fake push failure")
	}
	return nil
}

// The fingerprint of a CRI mount that is gone is dropped on the next
// reconciliation.
func TestReconcileDropsGoneCRIMounts(t *testing.T) {
	stubRenewal(t, nil, nil)
	criPushed.set("snap-gone", "fingerprint")

	reconcileCredentials(t.Context(), nil)

	assert.Empty(t, criPushed.get("snap-gone"))
}
