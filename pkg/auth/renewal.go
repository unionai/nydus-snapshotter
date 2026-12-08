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
// failure series is therefore only created for a ref in the store. A ref's
// series are deleted by PruneRenewalMetrics once no mount uses the ref.
func RenewCredential(ref string) *PassKeyChain {
	stored := GetStoredCredential(ref)
	kc, _, err := fetchFromProviders(
		&AuthRequest{Ref: ref, ValidUntil: time.Now().Add(renewalStore.renewInterval)},
		renewableProviders(),
	)
	if kc != nil {
		countRenewal(ref, true)
		return kc
	}

	logger := log.L.WithField("ref", ref)
	if err != nil {
		logger = logger.WithError(err)
	}
	if stored != nil {
		logger.Warn("stored credential could not be renewed from any provider")
		countRenewal(ref, false)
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

// renewalSeries tracks the refs that have renewal count series, so they can
// be deleted once no mount uses the ref. A ref can be renewed through the
// store and through the kubelet provider for CRI mounts at once, so its
// series cannot follow the store entry's lifetime.
var renewalSeries = struct {
	mu   sync.Mutex
	refs map[string]struct{}
}{refs: make(map[string]struct{})}

func countRenewal(ref string, success bool) {
	result := "failure"
	if success {
		result = "success"
	}
	renewalSeries.mu.Lock()
	defer renewalSeries.mu.Unlock()
	renewalSeries.refs[ref] = struct{}{}
	data.CredentialRenewals.WithLabelValues(ref, result).Inc()
}

// CountCRIRenewal counts a renewal attempt for a mount whose credential came
// with the CRI request. The caller decides what counts: see renewCRIMount.
func CountCRIRenewal(ref string, success bool) {
	countRenewal(ref, success)
}

// PruneRenewalMetrics deletes the renewal count series of every ref not in
// liveRefs, which must hold the refs of all mounts that renewal still serves.
func PruneRenewalMetrics(liveRefs map[string]struct{}) {
	renewalSeries.mu.Lock()
	defer renewalSeries.mu.Unlock()
	for ref := range renewalSeries.refs {
		if _, live := liveRefs[ref]; live {
			continue
		}
		data.CredentialRenewals.DeleteLabelValues(ref, "success")
		data.CredentialRenewals.DeleteLabelValues(ref, "failure")
		delete(renewalSeries.refs, ref)
	}
}
