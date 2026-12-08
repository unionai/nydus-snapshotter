/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package referrer

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"

	"github.com/containerd/nydus-snapshotter/pkg/errdefs"
)

// fakeRegistry serves the referrers API for repository "app". Each digest's
// response is chosen by status: 404 for both the referrers API and the tag
// fallback, 200 with an empty index, or any other status for both endpoints.
type fakeRegistry struct {
	mu       sync.Mutex
	status   map[digest.Digest]int
	requests map[digest.Digest]*atomic.Int32
}

func newFakeRegistry(t *testing.T) (*fakeRegistry, string) {
	r := &fakeRegistry{
		status:   map[digest.Digest]int{},
		requests: map[digest.Digest]*atomic.Int32{},
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(r.serve))
	t.Cleanup(srv.Close)
	return r, strings.TrimPrefix(srv.URL, "https://") + "/app:latest"
}

func (r *fakeRegistry) set(dgst digest.Digest, status int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.status[dgst] = status
	r.requests[dgst] = &atomic.Int32{}
}

func (r *fakeRegistry) count(dgst digest.Digest) int32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.requests[dgst].Load()
}

func (r *fakeRegistry) serve(w http.ResponseWriter, req *http.Request) {
	var dgst digest.Digest
	switch {
	case strings.HasPrefix(req.URL.Path, "/v2/app/referrers/"):
		dgst = digest.Digest(strings.TrimPrefix(req.URL.Path, "/v2/app/referrers/"))
	case strings.HasPrefix(req.URL.Path, "/v2/app/manifests/sha256-"):
		dgst = digest.Digest("sha256:" + strings.TrimPrefix(req.URL.Path, "/v2/app/manifests/sha256-"))
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}

	r.mu.Lock()
	status, ok := r.status[dgst]
	if ok {
		r.requests[dgst].Add(1)
	}
	r.mu.Unlock()
	if !ok {
		status = http.StatusNotFound
	}

	if status == http.StatusOK {
		w.Header().Set("Content-Type", ocispec.MediaTypeImageIndex)
		_ = json.NewEncoder(w).Encode(ocispec.Index{MediaType: ocispec.MediaTypeImageIndex})
		return
	}
	w.WriteHeader(status)
}

func testDigest(i int) digest.Digest {
	return digest.FromString(fmt.Sprintf("manifest-%d", i))
}

func TestCheckReferrerCachesOnlyConfirmedAbsence(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		wantCached  bool
		wantErrNotF bool
	}{
		{name: "404 from both endpoints is cached", status: http.StatusNotFound, wantCached: true, wantErrNotF: true},
		{name: "empty referrer list is cached", status: http.StatusOK, wantCached: true, wantErrNotF: true},
		{name: "unauthorized is retried", status: http.StatusUnauthorized},
		{name: "rate limit is retried", status: http.StatusTooManyRequests},
		{name: "server error is retried", status: http.StatusInternalServerError},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg, ref := newFakeRegistry(t)
			dgst := testDigest(1000 + i)
			reg.set(dgst, tt.status)
			m := NewManager(true)

			_, err := m.CheckReferrer(context.Background(), ref, dgst)
			require.Error(t, err)
			require.Equal(t, tt.wantErrNotF, errdefs.IsNotFound(err), "error: %v", err)
			first := reg.count(dgst)
			require.Positive(t, first)

			_, err = m.CheckReferrer(context.Background(), ref, dgst)
			require.Error(t, err)
			if tt.wantCached {
				require.Equal(t, first, reg.count(dgst), "second lookup should be served from the cache")
				require.True(t, errdefs.IsNotFound(err))
			} else {
				require.Greater(t, reg.count(dgst), first, "second lookup should reach the registry again")
			}
		})
	}
}
