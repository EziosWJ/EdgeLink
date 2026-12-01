package storage

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"
)

func TestForwardFIFOAcrossRestartDuringBackoff(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	now := time.Now()
	head, err := s.EnqueueForward(ctx, "fwd_a", "first", []byte("first"), now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnqueueForward(ctx, "fwd_a", "second", []byte("second"), now); err != nil {
		t.Fatal(err)
	}
	due := now.Add(time.Minute)
	if err := s.RetryForward(ctx, head, 1, due, "offline"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if messages, err := reopened.FetchForward(ctx, "fwd_a", now, 10); err != nil || len(messages) != 0 {
		t.Fatalf("queue skipped the head during backoff: %+v, %v", messages, err)
	}
	messages, err := reopened.FetchForward(ctx, "fwd_a", due, 10)
	if err != nil || len(messages) != 2 || messages[0].MsgID != "first" || messages[1].MsgID != "second" {
		t.Fatalf("queue did not resume in order: %+v, %v", messages, err)
	}
}

func TestForwardQueueEnqueueFetchAckRetry(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)

	payload := []byte("hello")
	id1, err := s.EnqueueForward(ctx, "fwd_a", "msg-1", payload, now)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := s.EnqueueForward(ctx, "fwd_a", "msg-2", []byte("world!"), now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnqueueForward(ctx, "fwd_a", "msg-3", []byte("later"), now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnqueueForward(ctx, "fwd_b", "msg-b", []byte("x"), now); err != nil {
		t.Fatal(err)
	}
	// Enqueue must copy the caller's buffer.
	payload[0] = 'X'

	messages, err := s.FetchForward(ctx, "fwd_a", now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 2 {
		t.Fatalf("fetched %d messages, want 2", len(messages))
	}
	if messages[0].ID != id1 || messages[1].ID != id2 {
		t.Fatalf("IDs = %d,%d, want %d,%d", messages[0].ID, messages[1].ID, id1, id2)
	}
	if messages[0].MsgID != "msg-1" || messages[1].MsgID != "msg-2" {
		t.Fatalf("msg IDs = %q,%q", messages[0].MsgID, messages[1].MsgID)
	}
	if string(messages[0].Payload) != "hello" {
		t.Fatalf("stored payload = %q, want hello (caller buffer was not copied)", messages[0].Payload)
	}
	if messages[0].PayloadBytes != 5 || messages[1].PayloadBytes != 6 {
		t.Fatalf("payload bytes = %d,%d, want 5,6", messages[0].PayloadBytes, messages[1].PayloadBytes)
	}
	if messages[0].CreatedAt.UnixMilli() != now.UnixMilli() {
		t.Fatalf("created at = %v, want %v", messages[0].CreatedAt, now)
	}
	if messages[0].NextRetryAt.UnixMilli() != now.UnixMilli() {
		t.Fatalf("next retry at = %v, want %v", messages[0].NextRetryAt, now)
	}
	if messages[0].Attempts != 0 || messages[0].LastError != "" {
		t.Fatalf("fresh message attempts=%d last_error=%q", messages[0].Attempts, messages[0].LastError)
	}

	// Fetch must return fresh copies as well.
	messages[0].Payload[0] = 'Z'
	refetched, err := s.FetchForward(ctx, "fwd_a", now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if string(refetched[0].Payload) != "hello" {
		t.Fatalf("refetched payload = %q, want hello", refetched[0].Payload)
	}
	if limited, err := s.FetchForward(ctx, "fwd_a", now, 1); err != nil || len(limited) != 1 {
		t.Fatalf("limited fetch = %d messages, %v, want 1", len(limited), err)
	}

	// ACK is idempotent.
	if err := s.AckForward(ctx, id1); err != nil {
		t.Fatal(err)
	}
	if err := s.AckForward(ctx, id1); err != nil {
		t.Fatalf("second ACK failed: %v", err)
	}

	total, err := s.ForwardBacklog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if total != 3 {
		t.Fatalf("total backlog = %d, want 3", total)
	}
	target, err := s.ForwardTargetBacklog(ctx, "fwd_a")
	if err != nil {
		t.Fatal(err)
	}
	if target != 2 {
		t.Fatalf("fwd_a backlog = %d, want 2", target)
	}

	nextRetry := now.Add(500 * time.Millisecond)
	if err := s.RetryForward(ctx, id2, 2, nextRetry, "boom"); err != nil {
		t.Fatal(err)
	}
	// The retried row and the future row are not yet due.
	due, err := s.FetchForward(ctx, "fwd_a", now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 0 {
		t.Fatalf("fetched %d not-yet-due messages", len(due))
	}
	due, err = s.FetchForward(ctx, "fwd_a", now.Add(time.Second), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 1 {
		t.Fatalf("fetched %d due messages, want 1", len(due))
	}
	if due[0].MsgID != "msg-2" || due[0].Attempts != 2 || due[0].LastError != "boom" {
		t.Fatalf("retried message = %+v", due[0])
	}
	if due[0].NextRetryAt.UnixMilli() != nextRetry.UnixMilli() {
		t.Fatalf("next retry = %v, want %v", due[0].NextRetryAt, nextRetry)
	}
	// Retrying or acknowledging an unknown row is harmless.
	if err := s.RetryForward(ctx, 99999, 1, now, "ghost"); err != nil {
		t.Fatalf("retry unknown id: %v", err)
	}
	if err := s.AckForward(ctx, 99999); err != nil {
		t.Fatalf("ack unknown id: %v", err)
	}
}

func TestForwardQuotaPerTargetItems(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	now := time.Now()
	for i := 0; i < 5; i++ {
		if _, err := s.EnqueueForward(ctx, "fwd_a", fmt.Sprintf("msg-%d", i), []byte("0123456789"), now); err != nil {
			t.Fatal(err)
		}
	}
	before := s.ForwardEvicted()
	evicted, err := s.EnforceForwardQuota(ctx, "fwd_a", 2, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if evicted != 3 {
		t.Fatalf("evicted = %d, want 3", evicted)
	}
	if delta := s.ForwardEvicted() - before; delta != 3 {
		t.Fatalf("counter delta = %d, want 3", delta)
	}
	if stats := s.Stats(); stats.ForwardEvicted != s.ForwardEvicted() {
		t.Fatalf("Stats forward_evicted = %d, accessor = %d", stats.ForwardEvicted, s.ForwardEvicted())
	}
	messages, err := s.FetchForward(ctx, "fwd_a", now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 2 || messages[0].MsgID != "msg-3" || messages[1].MsgID != "msg-4" {
		t.Fatalf("remaining messages = %+v, want msg-3,msg-4", messages)
	}
	if evicted, err := s.EnforceForwardQuota(ctx, "fwd_a", 2, 0, 0); err != nil || evicted != 0 {
		t.Fatalf("second enforcement evicted=%d err=%v, want 0,nil", evicted, err)
	}
}

func TestForwardQuotaPerTargetBytes(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	now := time.Now()
	for i := 0; i < 5; i++ {
		if _, err := s.EnqueueForward(ctx, "fwd_a", fmt.Sprintf("msg-%d", i), bytes.Repeat([]byte("x"), 10), now); err != nil {
			t.Fatal(err)
		}
	}
	evicted, err := s.EnforceForwardQuota(ctx, "fwd_a", 0, 25, 0)
	if err != nil {
		t.Fatal(err)
	}
	if evicted != 3 {
		t.Fatalf("evicted = %d, want 3", evicted)
	}
	messages, err := s.FetchForward(ctx, "fwd_a", now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 2 || messages[0].MsgID != "msg-3" {
		t.Fatalf("remaining messages = %+v, want msg-3,msg-4", messages)
	}
	// 20 remaining bytes now exceed a 15 byte limit.
	if evicted, err := s.EnforceForwardQuota(ctx, "fwd_a", 0, 15, 0); err != nil || evicted != 1 {
		t.Fatalf("byte trim evicted=%d err=%v, want 1,nil", evicted, err)
	}
	// Zero limits disable enforcement.
	if evicted, err := s.EnforceForwardQuota(ctx, "fwd_a", 0, 0, 0); err != nil || evicted != 0 {
		t.Fatalf("no-limit enforcement evicted=%d err=%v, want 0,nil", evicted, err)
	}
}

func TestForwardQuotaGlobalTrimIsFIFOAcrossTargets(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	now := time.Now()
	for i := 0; i < 3; i++ {
		if _, err := s.EnqueueForward(ctx, "fwd_a", fmt.Sprintf("a-%d", i), bytes.Repeat([]byte("a"), 10), now); err != nil {
			t.Fatal(err)
		}
		if _, err := s.EnqueueForward(ctx, "fwd_b", fmt.Sprintf("b-%d", i), bytes.Repeat([]byte("b"), 10), now); err != nil {
			t.Fatal(err)
		}
	}
	// Six rows of 10 bytes exceed a 25 byte global limit; the four oldest
	// rows (a-0,b-0,a-1,b-1) are removed.
	evicted, err := s.EnforceForwardQuota(ctx, "fwd_a", 0, 0, 25)
	if err != nil {
		t.Fatal(err)
	}
	if evicted != 4 {
		t.Fatalf("evicted = %d, want 4", evicted)
	}
	for target, want := range map[string]string{"fwd_a": "a-2", "fwd_b": "b-2"} {
		messages, err := s.FetchForward(ctx, target, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(messages) != 1 || messages[0].MsgID != want {
			t.Fatalf("%s remaining = %+v, want %s", target, messages, want)
		}
	}
}
