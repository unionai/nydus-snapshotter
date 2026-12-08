/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package auth

import (
	"sync"
	"time"

	"github.com/containerd/log"
	"github.com/containerd/nydus-snapshotter/pkg/metrics/data"
)

// renewalStore is the global credential store. It is nil when credential
// renewal is disabled (the default).
var renewalStore *credentialStore

// InitCredentialStore creates the global credential store without starting
// any background goroutine. The caller is responsible for driving renewal
// (e.g., from snapshot/renewal.go).
func InitCredentialStore(interval time.Duration) {
	renewalStore = newCredentialStore(interval)
}

// GetStoredCredential returns the cached keychain for ref from the global
// store, or nil if not present or the store is not initialized.
func GetStoredCredential(ref string) *PassKeyChain {
	if renewalStore == nil {
		return nil
	}
	return renewalStore.Get(ref)
}

// RenewCredential fetches fresh credentials for ref from the renewable
// provider list and caches them in the global store. Returns the keychain
// on success or nil on failure. Emits renewal metrics.
//
// A miss only warrants a warning and a failure count when a previously stored
// credential could not be renewed: that entry is about to go stale. When the
// store never had the ref — e.g. only non-renewable providers like the CRI
// keychain are configured, or the image is public — finding nothing is the
// expected outcome, so the miss is logged at debug level and not counted. A
// failure series is therefore only created for a ref in the store, and is
// deleted with it when the entry is evicted.
func RenewCredential(ref string) *PassKeyChain {
	stored := GetStoredCredential(ref)
	kc, _, err := fetchFromProviders(
		&AuthRequest{Ref: ref, ValidUntil: time.Now().Add(renewalStore.renewInterval)},
		renewableProviders(),
	)
	if kc != nil {
		data.CredentialRenewals.WithLabelValues(ref, "success").Inc()
		return kc
	}

	logger := log.L.WithField("ref", ref)
	if err != nil {
		logger = logger.WithError(err)
	}
	if stored != nil {
		logger.Warn("stored credential could not be renewed from any provider")
		data.CredentialRenewals.WithLabelValues(ref, "failure").Inc()
	} else {
		logger.Debug("credential renewal returned no credentials from any provider")
	}
	return nil
}

// EvictStaleCredentials removes store entries whose ref is not present in
// liveRefs. Entries added recently (within interval/2) are kept to avoid
// racing with a concurrent image pull: GetRegistryKeyChain adds the ref to
// the store on the first layer fetch, but the RAFS entry is only created
// later when the mount completes. Evicting here would cause redundant
// provider lookups for every remaining layer fetch in the pull.
func EvictStaleCredentials(liveRefs map[string]struct{}) {
	if renewalStore == nil {
		return
	}
	grace := renewalStore.renewInterval / 2
	for _, entry := range renewalStore.Entries() {
		if _, live := liveRefs[entry.ref]; !live && time.Since(entry.renewedAt) >= grace {
			renewalStore.Remove(entry.ref)
		}
	}
}

// --- credentialEntry ---

// credentialEntry holds a cached credential and the time it was last
// successfully renewed.
type credentialEntry struct {
	ref       string
	keychain  *PassKeyChain
	renewedAt time.Time
}

// --- credentialStore ---

// credentialStore is a concurrency-safe in-memory store for renewable
// credentials keyed by image ref.
type credentialStore struct {
	mu            sync.RWMutex
	entries       map[string]*credentialEntry
	renewInterval time.Duration
}

func newCredentialStore(renewInterval time.Duration) *credentialStore {
	return &credentialStore{
		entries:       make(map[string]*credentialEntry),
		renewInterval: renewInterval,
	}
}

// Add inserts or updates a credential entry for the given ref.
func (s *credentialStore) Add(ref string, kc *PassKeyChain) {
	s.mu.Lock()
	defer s.mu.Unlock()

	log.L.WithField("ref", ref).Debug("adding credential entry to store")
	s.entries[ref] = &credentialEntry{
		ref:       ref,
		keychain:  kc,
		renewedAt: time.Now(),
	}
	data.CredentialStoreEntries.WithLabelValues(ref).Set(1)
}

// Get returns the cached keychain for ref, or nil if not present.
func (s *credentialStore) Get(ref string) *PassKeyChain {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.entries[ref]
	if !ok {
		return nil
	}
	return entry.keychain
}

// Remove deletes the entry for the given ref.
func (s *credentialStore) Remove(ref string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	log.L.WithField("ref", ref).Debug("removing credential entry from store")
	delete(s.entries, ref)
	data.CredentialStoreEntries.DeleteLabelValues(ref)
	data.CredentialRenewals.DeleteLabelValues(ref, "success")
	data.CredentialRenewals.DeleteLabelValues(ref, "failure")
}

// Entries returns a snapshot of all current entries.
func (s *credentialStore) Entries() []credentialEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]credentialEntry, 0, len(s.entries))
	for _, e := range s.entries {
		result = append(result, *e)
	}
	return result
}

// kubeletRenewalProvider returns the kubelet credential-provider plugin
// provider, or nil when it is not configured. It is a variable so tests can
// substitute a fake.
var kubeletRenewalProvider = func() AuthProvider {
	kubeletProviderMu.Lock()
	defer kubeletProviderMu.Unlock()
	if kubeletProvider == nil {
		return nil
	}
	return kubeletProvider
}

// RenewFromKubelet asks only the kubelet credential-provider plugins for ref.
// It serves mounts whose credential came with the CRI request: kubelet runs
// the same plugins to build that credential, so their answer can stand in
// for it, while the other renewable providers may answer with a different
// identity. The result is not added to the renewal store, which only holds
// credentials for mounts with a renewable source. Returns nil when the
// provider is not configured or has no credential.
func RenewFromKubelet(ref string) *PassKeyChain {
	p := kubeletRenewalProvider()
	if p == nil {
		return nil
	}
	req := &AuthRequest{Ref: ref}
	if renewalStore != nil {
		req.ValidUntil = time.Now().Add(renewalStore.renewInterval)
	}
	kc, err := p.GetCredentials(req)
	if kc == nil {
		logger := log.L.WithField("ref", ref)
		if err != nil {
			logger = logger.WithError(err)
		}
		logger.Debug("kubelet credential provider returned no credentials")
	}
	return kc
}
