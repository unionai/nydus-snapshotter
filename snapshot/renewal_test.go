/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package snapshot

import (
	"context"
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
// the store hold stored for every ref.
func stubRenewal(t *testing.T, stored, renewed *auth.PassKeyChain) {
	t.Helper()
	oldGet, oldRenew := getStoredCredential, renewCredential
	t.Cleanup(func() { getStoredCredential, renewCredential = oldGet, oldRenew })
	getStoredCredential = func(string) *auth.PassKeyChain { return stored }
	renewCredential = func(string) *auth.PassKeyChain { return renewed }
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
		{name: "cri is never pushed", source: auth.CredentialSourceCRI, stored: stored, renewed: renewed},
		{name: "cri with no stored entry is never pushed", source: auth.CredentialSourceCRI, renewed: renewed},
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
			live := make(map[string]struct{})
			instances := map[string]*rafs.Rafs{
				"snap-1": {SnapshotID: "snap-1", ImageID: ref, CredentialSource: string(tt.source)},
			}

			renewDaemonCredentials(t.Context(), d, instances, live)

			if tt.wantPushed {
				assert.Equal(t, []pushedAuth{{snapshotID: "snap-1", username: "fake-new-user"}}, d.pushed)
			} else {
				assert.Empty(t, d.pushed)
			}
			_, isLive := live[ref]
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

	renewDaemonCredentials(t.Context(), d, instances, make(map[string]struct{}))

	assert.Equal(t, []pushedAuth{{snapshotID: "snap-renewable", username: "fake-new-user"}}, d.pushed)
}

// Two mounts of one ref can have different sources. Only the renewable one is
// pushed, and it alone keeps the ref's store entry live.
func TestRenewDaemonCredentialsSharedRef(t *testing.T) {
	const ref = "registry.example.com/team/app:v1"
	stubRenewal(t, nil, &auth.PassKeyChain{Username: "fake-new-user", Password: "fake-new-pass"})

	// Map iteration order is random; repeat so both orders are exercised.
	for i := 0; i < 20; i++ {
		d := &fakeDaemon{}
		live := make(map[string]struct{})
		instances := map[string]*rafs.Rafs{
			"snap-cri":       {SnapshotID: "snap-cri", ImageID: ref, CredentialSource: string(auth.CredentialSourceCRI)},
			"snap-renewable": {SnapshotID: "snap-renewable", ImageID: ref, CredentialSource: string(auth.CredentialSourceRenewable)},
		}

		renewDaemonCredentials(t.Context(), d, instances, live)

		assert.Equal(t, []pushedAuth{{snapshotID: "snap-renewable", username: "fake-new-user"}}, d.pushed)
		assert.Contains(t, live, ref)
	}
}
