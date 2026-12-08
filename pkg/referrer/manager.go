/*
 * Copyright (c) 2023. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package referrer

import (
	"context"
	"sync"

	"github.com/containerd/log"
	"github.com/containerd/nydus-snapshotter/pkg/auth"
	"github.com/containerd/nydus-snapshotter/pkg/errdefs"
	"github.com/golang/groupcache/lru"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/pkg/errors"
	"golang.org/x/sync/singleflight"
)

type noReferrers struct{}

type Manager struct {
	insecure bool
	cache    *lru.Cache
	mu       sync.Mutex
	sg       singleflight.Group
}

func NewManager(insecure bool) *Manager {
	manager := Manager{
		insecure: insecure,
		cache:    lru.New(500),
		sg:       singleflight.Group{},
	}

	return &manager
}

// CheckReferrer attempts to fetch the referrers and parse out
// the nydus image by specified manifest digest.
func (manager *Manager) CheckReferrer(ctx context.Context, ref string, manifestDigest digest.Digest) (*ocispec.Descriptor, error) {
	metaLayer, err, _ := manager.sg.Do(manifestDigest.String(), func() (interface{}, error) {
		// Try to get nydus metadata layer descriptor from LRU cache.
		if hit, ok := manager.cacheGet(manifestDigest); ok {
			if desc, ok := hit.(ocispec.Descriptor); ok {
				return &desc, nil
			} else if _, ok = hit.(noReferrers); ok {
				return nil, errdefs.ErrNotFound
			}
		}

		keyChain, err := auth.GetKeyChainByRef(ref, nil)
		if err != nil {
			return nil, errors.Wrap(err, "get key chain")
		}

		// No LRU cache found, try to fetch referrers and parse out
		// the nydus metadata layer descriptor.
		referrer := newReferrer(keyChain, manager.insecure)
		metaLayer, err := referrer.checkReferrer(ctx, ref, manifestDigest)
		if err != nil {
			// Cache only a completed lookup that found no nydus referrer. Any
			// other failure, such as an auth error, a rate limit, a cancelled
			// request or a listed referrer that could not be read, is retried
			// by the next check.
			if errors.Is(err, errNoNydusReferrer) {
				manager.cacheSet(manifestDigest, noReferrers{})
			}
			return nil, errors.Wrap(err, "check referrer")
		} else {
			// FIXME: how to invalidate the LRU cache if referrers update?
			manager.cacheSet(manifestDigest, *metaLayer)
		}

		return metaLayer, nil
	})

	if err != nil {
		log.L.WithField("ref", ref).WithError(err).Warn("check referrer")
		return nil, err
	}

	return metaLayer.(*ocispec.Descriptor), nil
}

func (manager *Manager) RemoveReferrer(ctx context.Context, manifestDigest digest.Digest) error {
	log.L.WithField("manifestDigest", manifestDigest).Debug("Removing from referrer cache")
	manager.mu.Lock()
	manager.cache.Remove(manifestDigest)
	manager.mu.Unlock()
	return nil
}

// TryFetchMetadata try to fetch and unpack nydus metadata file to specified path.
func (manager *Manager) TryFetchMetadata(ctx context.Context, ref string, manifestDigest digest.Digest, metadataPath string) error {
	metaLayer, err := manager.CheckReferrer(ctx, ref, manifestDigest)
	if err != nil {
		return errors.Wrap(err, "check referrer")
	}

	keyChain, err := auth.GetKeyChainByRef(ref, nil)
	if err != nil {
		return errors.Wrap(err, "get key chain")
	}

	referrer := newReferrer(keyChain, manager.insecure)
	return referrer.fetchMetadata(ctx, ref, *metaLayer, metadataPath)
}

func (manager *Manager) cacheGet(key lru.Key) (interface{}, bool) {
	manager.mu.Lock()
	result, ok := manager.cache.Get(key)
	manager.mu.Unlock()
	return result, ok
}

func (manager *Manager) cacheSet(key lru.Key, value interface{}) {
	manager.mu.Lock()
	manager.cache.Add(key, value)
	manager.mu.Unlock()
}
