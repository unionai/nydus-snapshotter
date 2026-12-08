/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package auth

import (
	"testing"
	"time"

	"github.com/containerd/containerd/v2/pkg/reference"
	"github.com/containerd/stargz-snapshotter/service/resolver"
	"github.com/stretchr/testify/assert"

	"github.com/containerd/nydus-snapshotter/pkg/label"
)

// withCRICredential makes the CRI provider answer every host with a fake
// credential for the duration of the test.
func withCRICredential(t *testing.T) {
	t.Helper()
	old := credentials
	credentials = []resolver.Credential{
		func(string, reference.Spec) (string, string, error) {
			return "fake-cri-user", "fake-cri-pass", nil
		},
	}
	t.Cleanup(func() { credentials = old })
}

func TestGetRegistryKeyChainReportsSource(t *testing.T) {
	const ref = "registry.example.com/team/app:v1"
	fakeLabels := map[string]string{
		label.NydusImagePullUsername: "fake-label-user",
		label.NydusImagePullSecret:   "fake-label-pass",
	}
	renewable := &mockProvider{creds: &PassKeyChain{Username: "fake-docker-user", Password: "fake-docker-pass"}}

	tests := []struct {
		name       string
		labels     map[string]string
		cri        bool
		cached     bool
		providers  []AuthProvider
		wantUser   string
		wantSource CredentialSource
	}{
		{
			name:       "labels win over cri and renewable providers",
			labels:     fakeLabels,
			cri:        true,
			providers:  []AuthProvider{NewLabelsProvider(), NewCRIProvider(), renewable},
			wantUser:   "fake-label-user",
			wantSource: CredentialSourceLabels,
		},
		{
			name:       "cri",
			cri:        true,
			providers:  []AuthProvider{NewLabelsProvider(), NewCRIProvider(), renewable},
			wantUser:   "fake-cri-user",
			wantSource: CredentialSourceCRI,
		},
		{
			name:       "renewable provider",
			providers:  []AuthProvider{NewLabelsProvider(), NewCRIProvider(), renewable},
			wantUser:   "fake-docker-user",
			wantSource: CredentialSourceRenewable,
		},
		{
			name:       "cri wins over a renewal store entry",
			cri:        true,
			cached:     true,
			providers:  []AuthProvider{NewLabelsProvider(), NewCRIProvider(), renewable},
			wantUser:   "fake-cri-user",
			wantSource: CredentialSourceCRI,
		},
		{
			name:       "labels win over a renewal store entry",
			labels:     fakeLabels,
			cached:     true,
			providers:  []AuthProvider{NewLabelsProvider(), NewCRIProvider(), renewable},
			wantUser:   "fake-label-user",
			wantSource: CredentialSourceLabels,
		},
		{
			name:       "renewal store hit without cri or labels",
			cached:     true,
			providers:  []AuthProvider{NewLabelsProvider(), NewCRIProvider(), renewable},
			wantUser:   "fake-cached-user",
			wantSource: CredentialSourceRenewable,
		},
		{
			name:       "unrecognized non-renewable provider",
			providers:  []AuthProvider{&mockNonRenewableProvider{creds: &PassKeyChain{Username: "fake-other-user", Password: "x"}}},
			wantUser:   "fake-other-user",
			wantSource: CredentialSourceOther,
		},
		{
			name:       "no credential",
			providers:  []AuthProvider{NewLabelsProvider(), NewCRIProvider(), &mockProvider{}},
			wantSource: CredentialSourceNone,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldStore := renewalStore
			t.Cleanup(func() { renewalStore = oldStore })
			renewalStore = newCredentialStore(5 * time.Minute)
			if tt.cached {
				renewalStore.Add(ref, &PassKeyChain{Username: "fake-cached-user", Password: "fake-cached-pass"})
			}
			if tt.cri {
				withCRICredential(t)
			}

			kc, source := getRegistryKeyChainFromProviders(ref, tt.labels, tt.providers)
			assert.Equal(t, tt.wantSource, source)
			if tt.wantUser == "" {
				assert.Nil(t, kc)
			} else if assert.NotNil(t, kc) {
				assert.Equal(t, tt.wantUser, kc.Username)
			}
			assert.Equal(t, tt.wantSource == CredentialSourceRenewable, source.Renewable())
		})
	}
}

func TestCredentialSourceRenewable(t *testing.T) {
	for _, s := range []CredentialSource{
		CredentialSourceUnknown, CredentialSourceNone, CredentialSourceLabels,
		CredentialSourceCRI, CredentialSourceOther,
	} {
		assert.False(t, s.Renewable(), "source %q", s)
	}
	assert.True(t, CredentialSourceRenewable.Renewable())
}

func TestOriginOfRecordsUsernameOnlyForCRI(t *testing.T) {
	kc := &PassKeyChain{Username: "fake-user", Password: "fake-pass"}
	assert.Equal(t, CredentialOrigin{Source: CredentialSourceCRI, Username: "fake-user"}, OriginOf(kc, CredentialSourceCRI))
	assert.Equal(t, CredentialOrigin{Source: CredentialSourceRenewable}, OriginOf(kc, CredentialSourceRenewable))
	assert.Equal(t, CredentialOrigin{Source: CredentialSourceLabels}, OriginOf(kc, CredentialSourceLabels))
	assert.Equal(t, CredentialOrigin{Source: CredentialSourceNone}, OriginOf(nil, CredentialSourceNone))
}

func TestRenewFromKubelet(t *testing.T) {
	const ref = "registry.example.com/team/app:v1"
	oldProvider, oldStore := kubeletRenewalProvider, renewalStore
	t.Cleanup(func() { kubeletRenewalProvider, renewalStore = oldProvider, oldStore })
	renewalStore = newCredentialStore(5 * time.Minute)

	kubeletRenewalProvider = func() AuthProvider { return nil }
	assert.Nil(t, RenewFromKubelet(ref), "provider not configured")

	want := &PassKeyChain{Username: "fake-kubelet-user", Password: "fake-token"}
	kubeletRenewalProvider = func() AuthProvider { return &mockProvider{creds: want} }
	assert.Equal(t, want, RenewFromKubelet(ref))
	assert.Nil(t, renewalStore.Get(ref), "a CRI mount's renewal stays out of the store")
}
