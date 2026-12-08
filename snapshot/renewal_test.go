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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/containerd/nydus-snapshotter/pkg/auth"
	mgr "github.com/containerd/nydus-snapshotter/pkg/manager"
	"github.com/containerd/nydus-snapshotter/pkg/metrics/data"
	"github.com/containerd/nydus-snapshotter/pkg/rafs"
)

// TestStartCredentialRenewalLifecycle verifies that the renewal goroutine
// starts, ticks, and stops cleanly on context cancellation. The managers
// list is empty so reconcile is a no-op each tick.
func TestStartCredentialRenewalLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())

	done := startCredentialRenewal(ctx, 30*time.Millisecond, []*mgr.Manager{})

	// Let it tick a few times without error.
	time.Sleep(100 * time.Millisecond)

	cancel()
	// Wait for the goroutine to exit, so no late pass can prune state that
	// later tests set up.
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("renewal goroutine did not stop after cancellation")
	}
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

// renewalCounts returns the renewal counter values for ref, keyed by result.
// A missing key means the series does not exist.
func renewalCounts(t *testing.T, ref string) map[string]float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(data.CredentialRenewals)
	families, err := reg.Gather()
	require.NoError(t, err)

	counts := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["image_ref"] == ref {
				counts[labels["result"]] = m.GetCounter().GetValue()
			}
		}
	}
	return counts
}

func criMount(id, ref string) *rafs.Rafs {
	return &rafs.Rafs{SnapshotID: id, ImageID: ref, CredentialSource: string(auth.CredentialSourceCRI), CredentialUsername: "fake-kubelet-user"}
}

func TestRenewCRIMountMetrics(t *testing.T) {
	t.Cleanup(func() { auth.PruneRenewalMetrics(map[string]struct{}{}) })
	sameUser := &auth.PassKeyChain{Username: "fake-kubelet-user", Password: "fake-token"}

	t.Run("an answer with the recorded username counts as success, changed or not", func(t *testing.T) {
		const ref = "registry.example.com/team/app:cri-success"
		stubRenewal(t, nil, nil)
		stubKubelet(t, sameUser)
		instances := map[string]*rafs.Rafs{"snap-cri": criMount("snap-cri", ref)}

		renewDaemonCredentials(t.Context(), &fakeDaemon{}, instances, newReconcileRound())
		renewDaemonCredentials(t.Context(), &fakeDaemon{}, instances, newReconcileRound())

		assert.Equal(t, map[string]float64{"success": 2}, renewalCounts(t, ref))
	})

	t.Run("a different username creates no series", func(t *testing.T) {
		const ref = "registry.example.com/team/app:cri-pull-secret"
		stubRenewal(t, nil, nil)
		stubKubelet(t, &auth.PassKeyChain{Username: "fake-someone-else", Password: "fake-token"})

		renewDaemonCredentials(t.Context(), &fakeDaemon{}, map[string]*rafs.Rafs{"snap-cri": criMount("snap-cri", ref)}, newReconcileRound())

		assert.Empty(t, renewalCounts(t, ref))
	})

	t.Run("no answer for a mount never renewed creates no series", func(t *testing.T) {
		const ref = "registry.example.com/team/app:cri-never-covered"
		stubRenewal(t, nil, nil)
		stubKubelet(t, nil)

		renewDaemonCredentials(t.Context(), &fakeDaemon{}, map[string]*rafs.Rafs{"snap-cri": criMount("snap-cri", ref)}, newReconcileRound())

		assert.Empty(t, renewalCounts(t, ref))
	})

	t.Run("no answer after a failed push is not a failure", func(t *testing.T) {
		const ref = "registry.example.com/team/app:cri-push-failed"
		stubRenewal(t, nil, nil)
		current := sameUser
		renewFromKubelet = func(string) *auth.PassKeyChain { return current }
		instances := map[string]*rafs.Rafs{"snap-cri": criMount("snap-cri", ref)}

		renewDaemonCredentials(t.Context(), &failingDaemon{failures: 1}, instances, newReconcileRound())
		current = nil
		renewDaemonCredentials(t.Context(), &fakeDaemon{}, instances, newReconcileRound())

		assert.Equal(t, map[string]float64{"success": 1}, renewalCounts(t, ref))
	})

	t.Run("a different username after a renewal is not a failure", func(t *testing.T) {
		const ref = "registry.example.com/team/app:cri-user-changed"
		stubRenewal(t, nil, nil)
		current := sameUser
		renewFromKubelet = func(string) *auth.PassKeyChain { return current }
		instances := map[string]*rafs.Rafs{"snap-cri": criMount("snap-cri", ref)}

		renewDaemonCredentials(t.Context(), &fakeDaemon{}, instances, newReconcileRound())
		current = &auth.PassKeyChain{Username: "fake-someone-else", Password: "fake-token"}
		renewDaemonCredentials(t.Context(), &fakeDaemon{}, instances, newReconcileRound())

		assert.Equal(t, map[string]float64{"success": 1}, renewalCounts(t, ref))
	})

	t.Run("no answer after a renewal counts as failure", func(t *testing.T) {
		const ref = "registry.example.com/team/app:cri-going-stale"
		stubRenewal(t, nil, nil)
		current := sameUser
		renewFromKubelet = func(string) *auth.PassKeyChain { return current }
		instances := map[string]*rafs.Rafs{"snap-cri": criMount("snap-cri", ref)}

		renewDaemonCredentials(t.Context(), &fakeDaemon{}, instances, newReconcileRound())
		current = nil
		renewDaemonCredentials(t.Context(), &fakeDaemon{}, instances, newReconcileRound())

		assert.Equal(t, map[string]float64{"success": 1, "failure": 1}, renewalCounts(t, ref))
	})
}

// A ref's renewal series live as long as any renewable or CRI mount of it.
func TestRenewalMetricsFollowLastMount(t *testing.T) {
	const ref = "registry.example.com/team/app:shared-metrics"
	t.Cleanup(func() { auth.PruneRenewalMetrics(map[string]struct{}{}) })
	stubRenewal(t, nil, nil)
	// Stand in for RenewCredential, which counts its own success.
	renewCredential = func(ref string) *auth.PassKeyChain {
		auth.CountCRIRenewal(ref, true)
		return &auth.PassKeyChain{Username: "fake-docker-user", Password: "fake-docker-pass"}
	}
	stubKubelet(t, &auth.PassKeyChain{Username: "fake-kubelet-user", Password: "fake-token"})

	renewable := &rafs.Rafs{SnapshotID: "snap-renewable", ImageID: ref, CredentialSource: string(auth.CredentialSourceRenewable)}
	cri := criMount("snap-cri", ref)
	tick := func(instances ...*rafs.Rafs) {
		round := newReconcileRound()
		m := map[string]*rafs.Rafs{}
		for _, r := range instances {
			m[r.SnapshotID] = r
		}
		renewDaemonCredentials(t.Context(), &fakeDaemon{}, m, round)
		round.finish()
	}

	tick(renewable, cri)
	assert.Equal(t, map[string]float64{"success": 2}, renewalCounts(t, ref))

	tick(cri)
	assert.Equal(t, map[string]float64{"success": 3}, renewalCounts(t, ref), "kept while the CRI mount remains")

	tick(renewable)
	assert.Equal(t, map[string]float64{"success": 4}, renewalCounts(t, ref), "kept while the renewable mount remains")

	tick()
	assert.Empty(t, renewalCounts(t, ref), "deleted with the last mount")
}

// A pass that finds the daemon restarting keeps its mounts' series and
// fingerprints without renewing them, so a miss after the restart still
// counts as a failure.
func TestReconcileKeepsMountsOfRestartingDaemon(t *testing.T) {
	const ref = "registry.example.com/team/app:daemon-restarting"
	t.Cleanup(func() { auth.PruneRenewalMetrics(map[string]struct{}{}) })
	stubRenewal(t, nil, nil)
	calls := stubKubelet(t, &auth.PassKeyChain{Username: "fake-kubelet-user", Password: "fake-token"})
	instances := map[string]*rafs.Rafs{"snap-cri": criMount("snap-cri", ref)}
	cache := rafs.NewRafsCache()
	cache.Add(criMount("snap-cri", ref))

	running := func() {
		round := newReconcileRound()
		renewDaemonCredentials(t.Context(), &fakeDaemon{}, instances, round)
		round.finish()
	}
	restarting := func() {
		round := newReconcileRound()
		round.record(mountKeys(&cache), false)
		round.finish()
	}

	running()
	require.Equal(t, map[string]float64{"success": 1}, renewalCounts(t, ref))

	restarting()
	assert.Equal(t, 1, *calls, "no provider is asked for a daemon that is not running")
	assert.Equal(t, map[string]float64{"success": 1}, renewalCounts(t, ref), "series kept through the restart")
	assert.NotEmpty(t, criPushed.get("snap-cri"), "fingerprint kept through the restart")

	renewFromKubelet = func(string) *auth.PassKeyChain { return nil }
	running()
	assert.Equal(t, map[string]float64{"success": 1, "failure": 1}, renewalCounts(t, ref))
}

// A renewable mount on a daemon that is not running keeps its ref's series
// but not its store entry, which nothing renews in the meantime.
func TestRecordIdleRenewableMount(t *testing.T) {
	const ref = "registry.example.com/team/app:idle-renewable"
	cache := rafs.NewRafsCache()
	cache.Add(&rafs.Rafs{SnapshotID: "snap-renewable", ImageID: ref, CredentialSource: string(auth.CredentialSourceRenewable)})

	round := newReconcileRound()
	round.record(mountKeys(&cache), false)

	assert.NotContains(t, round.live, ref, "the store entry may be evicted")
	assert.Contains(t, round.metricRefs(), ref, "the series are kept")
}
