package settings

import (
	"context"
	"errors"
	"fmt"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
)

// PatroniConfigStore is where Patroni's cluster-wide config lives: Patroni
// and every member's agent write it, so each write names the revision it
// edited.
type PatroniConfigStore interface {
	GetRevisioned(ctx context.Context, key string) (etcdmgr.RevisionedValue, error)
	PutIfModRev(ctx context.Context, key, value string, modRev int64) error
}

// patroniConfigAttempts bounds how often a write of Patroni's config reads it
// again after another writer changed it between the read and the write.
const patroniConfigAttempts = 5

// UpdatePatroniConfig applies edit to the config at key and writes the result
// only if no one wrote key since it was read; a conflict reads it again and
// edits that. edit gets the current value ("" when key does not exist) and
// returns the new value and whether to write it. It reports whether a value
// was written.
func UpdatePatroniConfig(ctx context.Context, st PatroniConfigStore, key string,
	edit func(raw string) (string, bool, error)) (bool, error) {
	for attempt := 0; attempt < patroniConfigAttempts; attempt++ {
		cur, err := st.GetRevisioned(ctx, key)
		if err != nil {
			return false, fmt.Errorf("read Patroni DCS config: %w", err)
		}
		next, write, err := edit(cur.Value)
		if err != nil || !write {
			return false, err
		}
		err = st.PutIfModRev(ctx, key, next, cur.ModRev)
		if errors.Is(err, etcdmgr.ErrChanged) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("write Patroni DCS config: %w", err)
		}
		return true, nil
	}
	return false, fmt.Errorf("Patroni DCS config changed beside each of %d writes", patroniConfigAttempts)
}
