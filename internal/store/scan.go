package store

import (
	"slices"
)

// ScanKeys returns up to limit live keys strictly after cursor with
// the given prefix, in ascending order, plus whether more matches
// exist beyond them. It is the store half of OpScan.
//
// Memory is bounded by limit per shard, not by the match set: each
// shard contributes only its smallest limit+1 candidates, which
// always contain the global first limit+1. Keys present for the
// whole scan appear exactly once; concurrent inserts may or may not
// appear, deletes may drop keys not yet reached — the cursor (last
// key returned) stays meaningful either way.
func (s *Store) ScanKeys(cursor, prefix string, limit int) ([]string, bool) {
	if limit < 1 {
		return nil, false
	}

	now := s.clock.Now()
	var all []string
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		part := make([]string, 0, limit+1)
		for key, idx := range sh.index {
			if key <= cursor || (prefix != "" && key[:min(len(prefix), len(key))] != prefix) {
				continue
			}

			e := sh.nodes[idx].entry
			if e.Tombstone || e.Expired(now) {
				continue
			}
			part = append(part, key)
		}

		sh.mu.RUnlock()
		slices.Sort(part)
		if len(part) > limit+1 {
			part = part[:limit+1]
		}
		all = append(all, part...)
	}

	slices.Sort(all)
	if len(all) > limit {
		return all[:limit], true
	}
	return all, false
}
