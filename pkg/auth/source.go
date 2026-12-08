/*
 * Copyright (c) 2026. Nydus Developers. All rights reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package auth

// CredentialSource records which kind of provider supplied a mount's registry
// credential. Renewal must only replace a credential that a renewable
// provider supplied: asking the renewable providers about a credential that
// came from elsewhere can return a different identity, one that may not be
// allowed to read the image.
type CredentialSource string

const (
	// CredentialSourceUnknown is the zero value. Records written before the
	// source was tracked carry it.
	CredentialSourceUnknown CredentialSource = ""
	// CredentialSourceNone means no provider had a credential, as for a
	// public image.
	CredentialSourceNone CredentialSource = "none"
	// CredentialSourceLabels means the credential came from snapshot labels.
	CredentialSourceLabels CredentialSource = "labels"
	// CredentialSourceCRI means the credential came with the CRI pull request.
	CredentialSourceCRI CredentialSource = "cri"
	// CredentialSourceRenewable means a renewable provider supplied the
	// credential, directly or through the renewal store.
	CredentialSourceRenewable CredentialSource = "renewable"
	// CredentialSourceOther means a provider that is none of the above and
	// cannot renew supplied the credential.
	CredentialSourceOther CredentialSource = "other"
)

// CredentialOrigin describes where a mount's credential came from without
// carrying its secret.
type CredentialOrigin struct {
	Source CredentialSource
	// Username is set only for a CRI credential, whose renewal must keep
	// the same identity.
	Username string
}

// OriginOf builds the origin to record for a credential from source.
func OriginOf(kc *PassKeyChain, source CredentialSource) CredentialOrigin {
	origin := CredentialOrigin{Source: source}
	if source == CredentialSourceCRI && kc != nil {
		origin.Username = kc.Username
	}
	return origin
}

// Renewable reports whether the renewal loop may replace a credential from
// this source.
func (s CredentialSource) Renewable() bool {
	return s == CredentialSourceRenewable
}

// sourceOf classifies the provider that supplied a credential. A nil provider
// means none did.
func sourceOf(p AuthProvider) CredentialSource {
	if p == nil {
		return CredentialSourceNone
	}
	if isRenewable(p) {
		return CredentialSourceRenewable
	}
	switch p.(type) {
	case *LabelsProvider:
		return CredentialSourceLabels
	case *CRIProvider:
		return CredentialSourceCRI
	default:
		return CredentialSourceOther
	}
}

func isRenewable(p AuthProvider) bool {
	rp, ok := p.(RenewableProvider)
	return ok && rp.CanRenew()
}
