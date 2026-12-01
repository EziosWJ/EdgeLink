package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

func testConfigTime() time.Time {
	return time.Date(2026, 12, 1, 8, 30, 15, 123_000_000, time.UTC)
}

func TestConfigDraftGetSaveAndOptimisticLock(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	at := testConfigTime()

	if _, found, err := s.GetDraft(ctx); err != nil || found {
		t.Fatalf("GetDraft before first save = (found %v, err %v), want (false, nil)", found, err)
	}

	original := []byte(`{"schema_version":1,"channels":[]}`)
	payload := bytes.Clone(original)
	if err := s.SaveDraft(ctx, 1, 0, payload, at); err != nil {
		t.Fatalf("SaveDraft: %v", err)
	}
	payload[0] = 'X' // stored bytes must be a copy of the caller's slice

	draft, found, err := s.GetDraft(ctx)
	if err != nil || !found {
		t.Fatalf("GetDraft = (found %v, err %v), want found", found, err)
	}
	if draft.SchemaVersion != 1 || draft.BaseRevision != 0 {
		t.Fatalf("draft header = (schema %d, base %d), want (1, 0)", draft.SchemaVersion, draft.BaseRevision)
	}
	if !bytes.Equal(draft.Payload, original) {
		t.Fatalf("draft payload = %q, want %q", draft.Payload, original)
	}
	if !draft.UpdatedAt.Equal(at) {
		t.Fatalf("draft updated_at = %v, want %v", draft.UpdatedAt, at)
	}

	// A revision becomes active; the draft was edited from revision 0.
	revision, err := s.CreateRevision(ctx, 1, []byte(`{"schema_version":1,"revision":1}`),
		"initial", RevisionStatusActive, at.Add(time.Minute))
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	stale := []byte(`{"schema_version":1,"stale":true}`)
	if err := s.SaveDraft(ctx, 1, 0, stale, at.Add(time.Minute)); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("SaveDraft with stale base = %v, want ErrRevisionConflict", err)
	}
	draft, found, err = s.GetDraft(ctx)
	if err != nil || !found {
		t.Fatalf("GetDraft after conflict = (found %v, err %v), want found", found, err)
	}
	if draft.BaseRevision != 0 || !bytes.Equal(draft.Payload, original) {
		t.Fatalf("conflicting save changed the draft: base %d, payload %q", draft.BaseRevision, draft.Payload)
	}

	current := []byte(`{"schema_version":1,"revision":1,"channels":[]}`)
	updatedAt := at.Add(2 * time.Minute)
	if err := s.SaveDraft(ctx, 1, revision, current, updatedAt); err != nil {
		t.Fatalf("SaveDraft with current base: %v", err)
	}
	draft, found, err = s.GetDraft(ctx)
	if err != nil || !found {
		t.Fatalf("GetDraft after update = (found %v, err %v), want found", found, err)
	}
	if draft.BaseRevision != revision || !bytes.Equal(draft.Payload, current) || !draft.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("updated draft = %+v, want base %d payload %q at %v", draft, revision, current, updatedAt)
	}

	// Activating a newer revision invalidates the draft's new base again.
	next, err := s.CreateRevision(ctx, 1, []byte(`{"schema_version":1,"revision":2}`),
		"second", RevisionStatusSuperseded, at.Add(3*time.Minute))
	if err != nil {
		t.Fatalf("CreateRevision second: %v", err)
	}
	if err := s.ActivateRevision(ctx, next); err != nil {
		t.Fatalf("ActivateRevision: %v", err)
	}
	if err := s.SaveDraft(ctx, 1, revision, current, updatedAt); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("SaveDraft after activation = %v, want ErrRevisionConflict", err)
	}
	if err := s.SaveDraft(ctx, 1, next, current, updatedAt.Add(time.Minute)); err != nil {
		t.Fatalf("SaveDraft against newly active revision: %v", err)
	}
}

func TestConfigValidation(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	at := testConfigTime()

	for _, tc := range []struct {
		name    string
		schema  int
		payload []byte
	}{
		{"zero schema", 0, []byte(`{}`)},
		{"negative schema", -2, []byte(`{}`)},
		{"nil payload", 1, nil},
		{"blank payload", 1, []byte(" \n\t")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := s.SaveDraft(ctx, tc.schema, 0, tc.payload, at); err == nil {
				t.Fatal("SaveDraft accepted invalid input")
			}
			if _, err := s.CreateRevision(ctx, tc.schema, tc.payload, "", RevisionStatusActive, at); err == nil {
				t.Fatal("CreateRevision accepted invalid input")
			}
			if _, _, err := s.EnsureFirstRevision(ctx, tc.schema, tc.payload, "", at); err == nil {
				t.Fatal("EnsureFirstRevision accepted invalid input")
			}
		})
	}
	if _, err := s.CreateRevision(ctx, 1, []byte(`{}`), "", "bogus", at); err == nil {
		t.Fatal("CreateRevision accepted an unknown status")
	}
	items, hasMore, err := s.ListRevisions(ctx, 0, 0)
	if err != nil || hasMore || len(items) != 0 {
		t.Fatalf("ListRevisions after rejected writes = (%d items, hasMore %v, err %v), want empty", len(items), hasMore, err)
	}
}

func TestConfigRevisionActivationKeepsSingleActive(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	at := testConfigTime()

	payload1 := []byte(`{"schema_version":1,"revision":1}`)
	payload2 := []byte(`{"schema_version":1,"revision":2}`)
	first, err := s.CreateRevision(ctx, 1, payload1, "first", RevisionStatusActive, at)
	if err != nil {
		t.Fatalf("CreateRevision first: %v", err)
	}
	second, err := s.CreateRevision(ctx, 1, payload2, "second", RevisionStatusSuperseded, at.Add(time.Second))
	if err != nil {
		t.Fatalf("CreateRevision second: %v", err)
	}
	if second <= first {
		t.Fatalf("revision numbers did not increase: %d then %d", first, second)
	}

	if err := s.ActivateRevision(ctx, second); err != nil {
		t.Fatalf("ActivateRevision: %v", err)
	}
	active, found, err := s.ActiveRevision(ctx)
	if err != nil || !found {
		t.Fatalf("ActiveRevision = (found %v, err %v), want found", found, err)
	}
	if active.Revision != second || active.Status != RevisionStatusActive {
		t.Fatalf("active revision = %+v, want revision %d active", active, second)
	}
	old, found, err := s.GetRevision(ctx, first)
	if err != nil || !found {
		t.Fatalf("GetRevision(%d) = (found %v, err %v), want found", first, found, err)
	}
	if old.Status != RevisionStatusSuperseded {
		t.Fatalf("old revision status = %q, want %q", old.Status, RevisionStatusSuperseded)
	}
	if !bytes.Equal(old.Payload, payload1) || !bytes.Equal(active.Payload, payload2) {
		t.Fatalf("activation mutated payloads: old %q, active %q", old.Payload, active.Payload)
	}
	var activeCount int
	if err := s.read.QueryRowContext(ctx, `SELECT COUNT(*) FROM config_revisions WHERE status = ?`,
		RevisionStatusActive).Scan(&activeCount); err != nil {
		t.Fatal(err)
	}
	if activeCount != 1 {
		t.Fatalf("active revision count = %d, want 1", activeCount)
	}

	if err := s.ActivateRevision(ctx, second+100); !errors.Is(err, ErrRevisionNotFound) {
		t.Fatalf("ActivateRevision(unknown) = %v, want ErrRevisionNotFound", err)
	}
	active, found, err = s.ActiveRevision(ctx)
	if err != nil || !found || active.Revision != second {
		t.Fatalf("failed activation changed state: %+v, found %v, err %v", active, found, err)
	}
}

func TestMarkRevisionFailed(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	at := testConfigTime()

	revision, err := s.CreateRevision(ctx, 1, []byte(`{"schema_version":1}`), "first", RevisionStatusActive, at)
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	if err := s.MarkRevisionFailed(ctx, revision); err != nil {
		t.Fatalf("MarkRevisionFailed: %v", err)
	}
	got, found, err := s.GetRevision(ctx, revision)
	if err != nil || !found {
		t.Fatalf("GetRevision = (found %v, err %v), want found", found, err)
	}
	if got.Status != RevisionStatusFailed {
		t.Fatalf("status = %q, want %q", got.Status, RevisionStatusFailed)
	}
	if _, found, err := s.ActiveRevision(ctx); err != nil || found {
		t.Fatalf("ActiveRevision after failing the only revision = (found %v, err %v), want none", found, err)
	}
	if err := s.MarkRevisionFailed(ctx, revision+100); !errors.Is(err, ErrRevisionNotFound) {
		t.Fatalf("MarkRevisionFailed(unknown) = %v, want ErrRevisionNotFound", err)
	}
}

func TestListRevisionsCursor(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	at := testConfigTime()

	const count = 5
	revisions := make([]int64, 0, count)
	for i := 0; i < count; i++ {
		revision, err := s.CreateRevision(ctx, 1, []byte(fmt.Sprintf(`{"revision":%d}`, i+1)),
			fmt.Sprintf("r%d", i+1), RevisionStatusSuperseded, at.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatalf("CreateRevision %d: %v", i, err)
		}
		revisions = append(revisions, revision)
	}

	page, hasMore, err := s.ListRevisions(ctx, 2, 0)
	if err != nil {
		t.Fatalf("ListRevisions first page: %v", err)
	}
	if !hasMore || !slices.Equal(revisionIDs(page), []int64{revisions[4], revisions[3]}) {
		t.Fatalf("first page = %v (hasMore %v), want %v (true)", revisionIDs(page), hasMore, []int64{revisions[4], revisions[3]})
	}
	if !bytes.Equal(page[0].Payload, []byte(`{"revision":5}`)) {
		t.Fatalf("page payload = %q, want revision 5 payload", page[0].Payload)
	}

	page, hasMore, err = s.ListRevisions(ctx, 2, revisions[3])
	if err != nil {
		t.Fatalf("ListRevisions second page: %v", err)
	}
	if !hasMore || !slices.Equal(revisionIDs(page), []int64{revisions[2], revisions[1]}) {
		t.Fatalf("second page = %v (hasMore %v), want %v (true)", revisionIDs(page), hasMore, []int64{revisions[2], revisions[1]})
	}

	page, hasMore, err = s.ListRevisions(ctx, 2, revisions[1])
	if err != nil {
		t.Fatalf("ListRevisions last page: %v", err)
	}
	if hasMore || !slices.Equal(revisionIDs(page), []int64{revisions[0]}) {
		t.Fatalf("last page = %v (hasMore %v), want %v (false)", revisionIDs(page), hasMore, []int64{revisions[0]})
	}

	all, hasMore, err := s.ListRevisions(ctx, 0, 0)
	if err != nil || hasMore || len(all) != count {
		t.Fatalf("default limit = (%d items, hasMore %v, err %v), want %d items", len(all), hasMore, err, count)
	}
	capped, hasMore, err := s.ListRevisions(ctx, 5000, 0)
	if err != nil || hasMore || len(capped) != count {
		t.Fatalf("oversized limit = (%d items, hasMore %v, err %v), want %d items", len(capped), hasMore, err, count)
	}
	empty, hasMore, err := s.ListRevisions(ctx, 10, revisions[0])
	if err != nil || hasMore || len(empty) != 0 {
		t.Fatalf("cursor at oldest revision = (%d items, hasMore %v, err %v), want empty", len(empty), hasMore, err)
	}
}

func TestEnsureFirstRevisionImportsExactlyOnce(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	at := testConfigTime()

	original := []byte(`{"schema_version":1,"imported":true}`)
	payload := bytes.Clone(original)
	first, created, err := s.EnsureFirstRevision(ctx, 1, payload, "import -config", at)
	if err != nil {
		t.Fatalf("EnsureFirstRevision: %v", err)
	}
	if !created || first <= 0 {
		t.Fatalf("EnsureFirstRevision = (revision %d, created %v), want new revision", first, created)
	}
	payload[0] = 'X'

	again, created, err := s.EnsureFirstRevision(ctx, 1, []byte(`{"schema_version":1,"other":true}`), "again", at.Add(time.Minute))
	if err != nil {
		t.Fatalf("EnsureFirstRevision second call: %v", err)
	}
	if created || again != first {
		t.Fatalf("EnsureFirstRevision second call = (revision %d, created %v), want (%d, false)", again, created, first)
	}
	items, hasMore, err := s.ListRevisions(ctx, 0, 0)
	if err != nil || hasMore || len(items) != 1 {
		t.Fatalf("revisions after second EnsureFirstRevision = (%d items, hasMore %v, err %v), want 1", len(items), hasMore, err)
	}
	active, found, err := s.ActiveRevision(ctx)
	if err != nil || !found {
		t.Fatalf("ActiveRevision = (found %v, err %v), want found", found, err)
	}
	if active.Revision != first || active.Status != RevisionStatusActive ||
		active.Comment != "import -config" || !bytes.Equal(active.Payload, original) ||
		!active.CreatedAt.Equal(at) {
		t.Fatalf("imported revision = %+v, want revision %d active with the original payload", active, first)
	}

	// With no active revision left, the next import is allowed to create one.
	if err := s.MarkRevisionFailed(ctx, first); err != nil {
		t.Fatalf("MarkRevisionFailed: %v", err)
	}
	replacement, created, err := s.EnsureFirstRevision(ctx, 1, []byte(`{"schema_version":1,"recovered":true}`), "recover", at.Add(2*time.Minute))
	if err != nil {
		t.Fatalf("EnsureFirstRevision after failure: %v", err)
	}
	if !created || replacement <= first {
		t.Fatalf("EnsureFirstRevision after failure = (revision %d, created %v), want a new revision", replacement, created)
	}
	active, found, err = s.ActiveRevision(ctx)
	if err != nil || !found || active.Revision != replacement {
		t.Fatalf("active after recovery = %+v, found %v, err %v, want revision %d", active, found, err, replacement)
	}
}

func TestEnsureFirstRevisionConcurrentCallersCreateOnce(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	at := testConfigTime()

	const workers = 8
	type result struct {
		revision int64
		created  bool
		err      error
	}
	results := make(chan result, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			revision, created, err := s.EnsureFirstRevision(ctx, 1, []byte(`{"schema_version":1}`), "race", at)
			results <- result{revision: revision, created: created, err: err}
		}()
	}
	wg.Wait()
	close(results)

	var (
		got          []result
		createdCount int
		wantRevision int64
	)
	for res := range results {
		if res.err != nil {
			t.Fatalf("EnsureFirstRevision: %v", res.err)
		}
		got = append(got, res)
		if res.created {
			createdCount++
			wantRevision = res.revision
		}
	}
	if createdCount != 1 {
		t.Fatalf("created count = %d, want exactly 1", createdCount)
	}
	for _, res := range got {
		if res.revision != wantRevision {
			t.Fatalf("callers observed revisions %d and %d, want the same revision", res.revision, wantRevision)
		}
	}
	items, hasMore, err := s.ListRevisions(ctx, 0, 0)
	if err != nil || hasMore || len(items) != 1 {
		t.Fatalf("revisions after race = (%d items, hasMore %v, err %v), want 1", len(items), hasMore, err)
	}
}

func TestConfigPayloadsAreCopied(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	at := testConfigTime()

	draftPayload := []byte(`{"draft":true}`)
	draftOriginal := bytes.Clone(draftPayload)
	if err := s.SaveDraft(ctx, 1, 0, draftPayload, at); err != nil {
		t.Fatalf("SaveDraft: %v", err)
	}
	draftPayload[0] = 'X'
	draft, _, err := s.GetDraft(ctx)
	if err != nil {
		t.Fatalf("GetDraft: %v", err)
	}
	draft.Payload[0] = 'Y'
	draft, _, err = s.GetDraft(ctx)
	if err != nil {
		t.Fatalf("GetDraft second read: %v", err)
	}
	if !bytes.Equal(draft.Payload, draftOriginal) {
		t.Fatalf("draft payload = %q, want %q", draft.Payload, draftOriginal)
	}

	revisionPayload := []byte(`{"revision":true}`)
	revisionOriginal := bytes.Clone(revisionPayload)
	revision, err := s.CreateRevision(ctx, 1, revisionPayload, "copy", RevisionStatusSuperseded, at)
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	revisionPayload[0] = 'X'
	stored, found, err := s.GetRevision(ctx, revision)
	if err != nil || !found {
		t.Fatalf("GetRevision = (found %v, err %v), want found", found, err)
	}
	stored.Payload[0] = 'Y'
	stored, found, err = s.GetRevision(ctx, revision)
	if err != nil || !found {
		t.Fatalf("GetRevision second read = (found %v, err %v), want found", found, err)
	}
	if !bytes.Equal(stored.Payload, revisionOriginal) {
		t.Fatalf("revision payload = %q, want %q", stored.Payload, revisionOriginal)
	}
}

func revisionIDs(items []ConfigRevision) []int64 {
	ids := make([]int64, len(items))
	for i, item := range items {
		ids[i] = item.Revision
	}
	return ids
}
