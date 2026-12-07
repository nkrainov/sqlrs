package managedidentity

import "context"

// BaseSelection is the cache owner's non-secret resolution, shared by planning
// and execution. Key is derived from the exact selector and committed identity.
// See docs/architecture/managed-database-identity-internals.md, cache and recovery.
type BaseSelection struct {
	IdentityBinding
	Key string
}

// Owner fixes the authorized store domain and effective initialization policy.
// Callers supply an immutable image digest, never a username or password.
type Owner struct {
	service    *Service
	domain     string
	initDigest map[string]string
}

func NewEngineOwner(service *Service, domain string, initDigest map[string]string) (*Owner, error) {
	if service == nil || !referencePattern.MatchString(domain) || len(initDigest) == 0 {
		return nil, ErrInvalid
	}
	digests := make(map[string]string, len(initDigest))
	for kind, digest := range initDigest {
		if !SupportedEngine(kind) || !digestPattern.MatchString(digest) {
			return nil, ErrInvalid
		}
		digests[kind] = digest
	}
	return &Owner{service: service, domain: domain, initDigest: digests}, nil
}

// selector builds the base selector of one engine; the engine's init digest
// must be part of the owner.
func (o *Owner) selector(engineKind, imageDigest string) (BaseSelector, error) {
	digest, ok := o.initDigest[engineKind]
	if !ok {
		return BaseSelector{}, ErrInvalid
	}
	return BaseSelector{DomainRef: o.domain, EngineKind: engineKind, ImageDigest: imageDigest, InitSpecDigest: digest, PolicyVersion: PolicyVersion}, nil
}

// ResolveBaseFor resolves the managed base of one engine. It may reserve
// metadata only. The identity service has no runtime, queue, state-publication
// or secret-storage capability.
func (o *Owner) ResolveBaseFor(ctx context.Context, engineKind, imageDigest string) (BaseSelection, error) {
	selector, err := o.selector(engineKind, imageDigest)
	if err != nil {
		return BaseSelection{}, err
	}
	if err := selector.Validate(); err != nil {
		return BaseSelection{}, err
	}
	binding, err := o.service.ResolveOrReserveBase(ctx, selector)
	if err != nil {
		return BaseSelection{}, err
	}
	return selectedBase(selector, binding), nil
}

// RestoreBaseFor is a read-only restore of one engine's base, even when a
// committed job's lineage disappeared. Looking up the full original selector
// prevents changing policy/image/domain under an otherwise valid lineage.
// Missing metadata never triggers generation. The expected identity must
// belong to the same engine.
func (o *Owner) RestoreBaseFor(ctx context.Context, engineKind, imageDigest string, expected IdentityBinding) (BaseSelection, error) {
	if expected.Validate() != nil || expected.EngineKind != engineKind {
		return BaseSelection{}, ErrInvalid
	}
	return o.RestoreStoredFor(ctx, engineKind, imageDigest, expected.LineageRef, expected.IdentityDigest)
}

// RestoreStoredFor resolves the normalized reference/digest retained by a
// queued job of one engine. The authoritative row supplies the username; the
// job cannot override it.
func (o *Owner) RestoreStoredFor(ctx context.Context, engineKind, imageDigest, lineage, digest string) (BaseSelection, error) {
	selector, err := o.selector(engineKind, imageDigest)
	if err != nil || selector.Validate() != nil || !referencePattern.MatchString(lineage) || !digestPattern.MatchString(digest) {
		return BaseSelection{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return BaseSelection{}, err
	}
	record, err := o.service.store.Find(ctx, selector)
	if err != nil {
		return BaseSelection{}, safeStoreError(err)
	}
	binding, err := resolved(ctx, record, selector, lineage)
	if err != nil {
		return BaseSelection{}, err
	}
	if binding.IdentityDigest != digest {
		return BaseSelection{}, ErrInvalid
	}
	return selectedBase(selector, binding), nil
}

// selectedBase only accepts values validated by ResolveOrReserveBase/resolved.
func selectedBase(selector BaseSelector, binding IdentityBinding) BaseSelection {
	key, _ := BaseKey(selector, binding)
	return BaseSelection{IdentityBinding: binding, Key: key}
}
