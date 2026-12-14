package session

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"sync"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/dataplane/txn"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
)

type catalogCollationKey struct {
	identity    txn.CatalogReadIdentity
	temporary   uint64
	descriptors model.DescriptorLimits
}

// cachedCatalogCollations is immutable after construction so cache hits share
// its lookup map and fingerprint without copying or locking.
type cachedCatalogCollations struct {
	byID        map[model.CollationID]builtin.ICUCollationSpec
	fingerprint [sha256.Size]byte
}

type catalogCollationEntry struct {
	key        catalogCollationKey
	collations *cachedCatalogCollations
}

// catalogCollationCache retains the most recently scanned user-collation maps.
// The mutex is never held across catalog I/O.
type catalogCollationCache struct {
	mu      sync.Mutex
	entries []catalogCollationEntry
	scans   uint64
}

const catalogCollationCacheEntries = 4

func (cache *catalogCollationCache) load(key catalogCollationKey, shouldStore func() bool, build func() (*cachedCatalogCollations, error)) (*cachedCatalogCollations, error) {
	cache.mu.Lock()
	for index := range cache.entries {
		if cache.entries[index].key != key {
			continue
		}
		entry := cache.entries[index]
		copy(cache.entries[1:index+1], cache.entries[:index])
		cache.entries[0] = entry
		cache.mu.Unlock()
		return entry.collations, nil
	}
	cache.scans++
	cache.mu.Unlock()

	collations, err := build()
	if err != nil {
		return nil, err
	}
	if shouldStore != nil && !shouldStore() {
		return collations, nil
	}

	cache.mu.Lock()
	defer cache.mu.Unlock()
	for index := range cache.entries {
		if cache.entries[index].key == key {
			entry := cache.entries[index]
			copy(cache.entries[1:index+1], cache.entries[:index])
			cache.entries[0] = entry
			return entry.collations, nil
		}
	}
	if len(cache.entries) < catalogCollationCacheEntries {
		cache.entries = append(cache.entries, catalogCollationEntry{})
	}
	copy(cache.entries[1:], cache.entries[:len(cache.entries)-1])
	cache.entries[0] = catalogCollationEntry{key: key, collations: collations}
	return collations, nil
}

// collationAwareTypeResolver wraps a builtin.TypeResolver and also implements
// builtin.CollationResolver for user-created MVCC catalog collations scanned
// from the same snapshot.
type collationAwareTypeResolver struct {
	builtin.TypeResolver
	collations  map[model.CollationID]builtin.ICUCollationSpec
	fingerprint [sha256.Size]byte
}

func (r *collationAwareTypeResolver) ResolveCollation(id model.CollationID) (builtin.ICUCollationSpec, bool) {
	if r == nil || len(r.collations) == 0 {
		return builtin.ICUCollationSpec{}, false
	}
	spec, ok := r.collations[id]
	return spec, ok
}

func (r *collationAwareTypeResolver) CollationFingerprint() [sha256.Size]byte {
	if r == nil {
		return [sha256.Size]byte{}
	}
	return r.fingerprint
}

// ResolveCollation forwards catalog collation lookups to the statement-pinned
// runtime so the session's shared KeyEncoder always sees the active snapshot's
// custom collations.
func (r *sessionTypeResolver) ResolveCollation(id model.CollationID) (builtin.ICUCollationSpec, bool) {
	if r == nil || r.owner == nil || r.owner.statementTypes == nil {
		return builtin.ICUCollationSpec{}, false
	}
	cr, ok := r.owner.statementTypes.(builtin.CollationResolver)
	if !ok {
		return builtin.ICUCollationSpec{}, false
	}
	return cr.ResolveCollation(id)
}

func (r *sessionTypeResolver) CollationFingerprint() [sha256.Size]byte {
	if r == nil || r.owner == nil || r.owner.statementTypes == nil {
		return [sha256.Size]byte{}
	}
	cr, ok := r.owner.statementTypes.(builtin.CollationResolver)
	if !ok {
		return [sha256.Size]byte{}
	}
	return cr.CollationFingerprint()
}

func wrapWithCatalogCollations(ctx context.Context, snapshot *catalog.CatalogSnapshot, limits model.DescriptorLimits, base builtin.TypeResolver) (builtin.TypeResolver, error) {
	return wrapWithCachedCatalogCollations(ctx, snapshot, limits, base, nil, catalogCollationKey{})
}

func wrapWithCachedCatalogCollations(ctx context.Context, snapshot *catalog.CatalogSnapshot, limits model.DescriptorLimits, base builtin.TypeResolver, cache *catalogCollationCache, key catalogCollationKey) (builtin.TypeResolver, error) {
	if snapshot == nil || base == nil {
		return base, nil
	}
	var cached *cachedCatalogCollations
	var err error
	if cache != nil && key.identity != (txn.CatalogReadIdentity{}) {
		cached, err = cache.load(key, func() bool {
			return snapshot.CatalogIdentity() == key.identity
		}, func() (*cachedCatalogCollations, error) {
			specs, scanErr := scanCatalogCollations(ctx, snapshot, limits)
			if scanErr != nil {
				return nil, scanErr
			}
			return buildCatalogCollations(specs), nil
		})
	} else {
		specs, scanErr := scanCatalogCollations(ctx, snapshot, limits)
		if scanErr != nil {
			return nil, scanErr
		}
		cached = buildCatalogCollations(specs)
	}
	if err != nil {
		return nil, err
	}
	if cached == nil || len(cached.byID) == 0 {
		return base, nil
	}
	return &collationAwareTypeResolver{
		TypeResolver: base,
		collations:   cached.byID,
		fingerprint:  cached.fingerprint,
	}, nil
}

func buildCatalogCollations(specs []builtin.ICUCollationSpec) *cachedCatalogCollations {
	if len(specs) == 0 {
		return nil
	}
	byID := make(map[model.CollationID]builtin.ICUCollationSpec, len(specs))
	ids := make([]model.CollationID, 0, len(specs))
	for _, spec := range specs {
		byID[spec.ID] = spec
		ids = append(ids, spec.ID)
	}
	slices.Sort(ids)
	h := sha256.New()
	var buf [8]byte
	for _, id := range ids {
		spec := byID[id]
		binary.LittleEndian.PutUint64(buf[:], uint64(spec.ID))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(spec.Locale))
		if spec.Deterministic {
			_, _ = h.Write([]byte{1})
		} else {
			_, _ = h.Write([]byte{0})
		}
	}
	var fp [sha256.Size]byte
	copy(fp[:], h.Sum(nil))
	return &cachedCatalogCollations{
		byID:        byID,
		fingerprint: fp,
	}
}

func scanCatalogCollations(ctx context.Context, snapshot *catalog.CatalogSnapshot, limits model.DescriptorLimits) ([]builtin.ICUCollationSpec, error) {
	var specs []builtin.ICUCollationSpec
	err := snapshot.ScanNamespace(ctx, 0, model.ObjectSchema, func(schema catalog.PublishedDescriptor) error {
		return snapshot.ScanNamespace(ctx, schema.Descriptor.ID(), model.ObjectCollation, func(published catalog.PublishedDescriptor) error {
			if len(specs) >= limits.MaxItems {
				return &model.Error{Code: "54000", Message: "collation descriptor limit exceeded"}
			}
			meta, ok := published.Descriptor.Collation()
			if !ok {
				return nil
			}
			specs = append(specs, builtin.ICUCollationSpec{
				ID:            model.CollationID(published.Descriptor.ID()),
				Name:          published.Descriptor.Name().Name,
				Locale:        meta.Locale,
				Deterministic: meta.Deterministic,
			})
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return specs, nil
}
