package usage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
)

type fakeSender struct {
	failNext        bool
	customRespFn    func(req *sentinelv1.ReportUsageBatchRequest) *sentinelv1.ReportUsageBatchResponse
	batches         []*sentinelv1.ReportUsageBatchRequest
	duringFlushHook func()
}

func (f *fakeSender) ReportUsageBatch(_ context.Context, req *sentinelv1.ReportUsageBatchRequest) (*sentinelv1.ReportUsageBatchResponse, error) {
	if f.duringFlushHook != nil {
		f.duringFlushHook()
	}
	if f.failNext {
		return nil, errors.New("arbiter unreachable")
	}
	f.batches = append(f.batches, req)
	if f.customRespFn != nil {
		return f.customRespFn(req), nil
	}
	acked := make([]string, 0, len(req.Events))
	for _, ev := range req.Events {
		acked = append(acked, ev.EventId)
	}
	return &sentinelv1.ReportUsageBatchResponse{
		AcceptedCount: int32(len(req.Events)),
		AckedEventIds: acked,
	}, nil
}

// Regression test for Defects 11, 13, 14:
// Durable epoch/checkpoint persistence across drain+restart, corruption recovery, and event-ID ack validation.
func TestCrashSafeCheckpointCorruptionAndEventIDAcks(t *testing.T) {
	dir := t.TempDir()

	// NextNodeEpoch persists strictly increasing epochs across restarts
	e1, err := NextNodeEpoch(dir, "gw-1")
	if err != nil || e1 != 1 {
		t.Fatalf("expected epoch=1, got %d err=%v", e1, err)
	}
	e2, err := NextNodeEpoch(dir, "gw-1")
	if err != nil || e2 != 2 {
		t.Fatalf("expected epoch=2 after restart, got %d err=%v", e2, err)
	}

	s1, err := NewSpool(dir, "gw-1", 10, 64*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s1.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}
	if err := s1.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}

	// Simulate torn tail line corruption on disk
	spoolFile := filepath.Join(dir, "gw-1-usage.jsonl")
	f, err := os.OpenFile(spoolFile, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"corrupt_partial_line":`)
	_ = f.Close()

	// Recover after crash: skips corrupt line cleanly and retains valid 2 records
	s2, err := NewSpool(dir, "gw-1", 10, 64*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	if s2.CorruptedLinesRecovered() != 1 {
		t.Fatalf("expected 1 corrupted line recovered, got %d", s2.CorruptedLinesRecovered())
	}
	if s2.PendingCount() != 2 {
		t.Fatalf("expected 2 recovered events, got %d", s2.PendingCount())
	}

	// Defect 14: Reject bogus/empty acknowledgement without deleting records!
	badSender := &fakeSender{
		customRespFn: func(req *sentinelv1.ReportUsageBatchRequest) *sentinelv1.ReportUsageBatchResponse {
			return &sentinelv1.ReportUsageBatchResponse{AcceptedCount: 2} // missing AckedEventIds!
		},
	}
	repBad := NewReporter(s2, badSender, "gw-1", 10, 10, 50*time.Millisecond)
	if err := repBad.FlushOnce(context.Background()); !errors.Is(err, ErrInvalidAckResponse) {
		t.Fatalf("defect 14 regression: expected ErrInvalidAckResponse, got %v", err)
	}
	if s2.PendingCount() != 2 {
		t.Fatalf("events must NOT be deleted on invalid ack, pending=%d", s2.PendingCount())
	}

	// Verify corrupted line was explicitly quarantined on disk!
	qBytes, err := os.ReadFile(filepath.Join(dir, "gw-1-corrupt.jsonl"))
	if err != nil || !strings.Contains(string(qBytes), "corrupt_partial_line") {
		t.Fatalf("expected corrupted line quarantined in gw-1-corrupt.jsonl, err=%v content=%q", err, string(qBytes))
	}

	// Partial ack + retryable event: only explicitly acked event is deleted; retryable enters backoff!
	partialSender := &fakeSender{
		customRespFn: func(req *sentinelv1.ReportUsageBatchRequest) *sentinelv1.ReportUsageBatchResponse {
			if len(req.Events) == 2 {
				return &sentinelv1.ReportUsageBatchResponse{
					AcceptedCount:     1,
					AckedEventIds:     []string{req.Events[0].EventId},
					RetryableEventIds: []string{req.Events[1].EventId},
				}
			}
			return &sentinelv1.ReportUsageBatchResponse{
				AcceptedCount: 1,
				AckedEventIds: []string{req.Events[0].EventId},
			}
		},
	}
	repGood := NewReporter(s2, partialSender, "gw-1", 10, 10, 50*time.Millisecond)
	if err := repGood.FlushOnce(context.Background()); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if s2.PendingCount() != 1 {
		t.Fatalf("expected retryable event retained under backoff, pending=%d", s2.PendingCount())
	}
	batchesBeforeImmediateRetry := len(partialSender.batches)
	if err := repGood.FlushOnce(context.Background()); err != nil {
		t.Fatalf("immediate second flush failed: %v", err)
	}
	if len(partialSender.batches) != batchesBeforeImmediateRetry {
		t.Fatalf("retryable event caused immediate retry loop without backoff: batches %d -> %d",
			batchesBeforeImmediateRetry, len(partialSender.batches))
	}

	time.Sleep(240 * time.Millisecond)
	if err := repGood.FlushOnce(context.Background()); err != nil {
		t.Fatalf("post-backoff flush failed: %v", err)
	}
	if s2.PendingCount() != 0 {
		t.Fatalf("expected all events drained after retryable backoff elapsed, got %d", s2.PendingCount())
	}

	// Reopen with empty spool under same epoch -> sequence checkpoint must continue at 3!
	s3, err := NewSpool(dir, "gw-1", 10, 64*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s3.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}
	b := s3.AcquireBatch(1)
	if len(b) != 1 || b[0].SequenceNo != 3 {
		t.Fatalf("defect 13 regression: expected sequence_no=3 from checkpoint after empty spool restart, got %+v", b)
	}
}

// Regression test for Defect 12:
// Concurrent non-critical shedding during an in-flight batch must NEVER evict or mis-ack in-flight records.
func TestInFlightEventsProtectedFromConcurrentEviction(t *testing.T) {
	s, err := NewSpool("", "gw-1", 1, 520, true)
	if err != nil {
		t.Fatal(err)
	}
	// Append 1 non-critical and 1 critical event (~180 bytes each -> ~360 bytes total)
	if err := s.Append(EventRecord{TenantID: "t1", Allowed: false, StatusCode: 429, Critical: false}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}

	var appendErr error
	sender := &fakeSender{
		duringFlushHook: func() {
			// While batch [ev1, ev2] is in flight, append a new critical event forcing eviction check.
			// ev1 (non-critical) IS IN FLIGHT, so it must NOT be evicted mid-flight!
			appendErr = s.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true})
		},
	}
	rep := NewReporter(s, sender, "gw-1", 1, 2, 50*time.Millisecond)
	if err := rep.FlushOnce(context.Background()); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if !errors.Is(appendErr, ErrSpoolFull) {
		t.Fatalf("defect 12 regression: expected concurrent append to respect in-flight protection (ErrSpoolFull), got %v", appendErr)
	}
	if s.PendingCount() != 0 {
		t.Fatalf("expected all in-flight records cleanly acked, pending=%d", s.PendingCount())
	}
}

func TestSpoolHandlesDiskErrorsCorruptCheckpointDuplicateAcksAndConcurrency(t *testing.T) {
	// 1. Corrupt checkpoint file must fail startup loudly rather than resetting sequence to 1.
	corruptDir := t.TempDir()
	ckptPath := filepath.Join(corruptDir, "gw-ckpt-seq.ckpt")
	if err := os.WriteFile(ckptPath, []byte(`{"broken":`), 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSpool(corruptDir, "gw-ckpt", 1, 64*1024, true); !errors.Is(err, ErrCorruptCheckpoint) {
		t.Fatalf("expected ErrCorruptCheckpoint on corrupt checkpoint, got %v", err)
	}

	// 2. Corrupt epoch file must error cleanly rather than silently regressing epoch to 1.
	epochDir := t.TempDir()
	epochPath := filepath.Join(epochDir, "gw-ep-epoch.json")
	if err := os.WriteFile(epochPath, []byte(`not-json`), 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := NextNodeEpoch(epochDir, "gw-ep"); err == nil {
		t.Fatal("expected NextNodeEpoch to reject corrupt epoch JSON")
	}

	// 3. Compaction failure retains queue state safely; duplicate ack stays idempotent.
	dir := t.TempDir()
	s, err := NewSpool(dir, "gw-comp", 2, 64*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}
	batch := s.AcquireBatch(1)
	if len(batch) != 1 {
		t.Fatalf("expected batch of 1, got %d", len(batch))
	}
	// Block atomic rename target (<file>.tmp) by making <file>.tmp a non-empty directory.
	tmpLockDir := filepath.Join(dir, "gw-comp-usage.jsonl.tmp")
	if err := os.MkdirAll(filepath.Join(tmpLockDir, "nested"), 0o750); err != nil {
		t.Fatal(err)
	}
	ackResp := &sentinelv1.ReportUsageBatchResponse{
		AcceptedCount: 1,
		AckedEventIds: []string{batch[0].EventID},
	}
	if err := s.AcknowledgeEvents(batch, ackResp); err == nil {
		t.Fatal("expected AcknowledgeEvents to propagate compaction write failure")
	}
	if s.PendingCount() != 2 {
		t.Fatalf("failed compaction must NOT lose pending records in memory, pending=%d", s.PendingCount())
	}

	// Clear write obstruction, ack succeeds, and duplicate ack of same batch stays harmlessly idempotent!
	_ = os.RemoveAll(tmpLockDir)
	batch2 := s.AcquireBatch(1)
	if err := s.AcknowledgeEvents(batch2, &sentinelv1.ReportUsageBatchResponse{
		AcceptedCount: 1,
		AckedEventIds: []string{batch2[0].EventID},
	}); err != nil {
		t.Fatalf("expected AcknowledgeEvents to recover cleanly: %v", err)
	}
	if err := s.AcknowledgeEvents(batch2, &sentinelv1.ReportUsageBatchResponse{
		AcceptedCount: 1,
		AckedEventIds: []string{batch2[0].EventID},
	}); err != nil {
		t.Fatalf("duplicate AcknowledgeEvents failed: %v", err)
	}
	if s.PendingCount() != 1 {
		t.Fatalf("expected 1 unacked event remaining after duplicate ack, got %d", s.PendingCount())
	}

	// 4. Concurrent appending + flushing preserves monotonic strictly-increasing SequenceNo without gaps/duplicates.
	concDir := t.TempDir()
	sc, err := NewSpool(concDir, "gw-conc", 5, 1024*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	sender := &fakeSender{}
	rep := NewReporter(sc, sender, "gw-conc", 5, 5, 10*time.Millisecond)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				_ = rep.Record(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true})
			}
		}()
	}
	wg.Wait()
	if err := rep.FlushOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	seenSeq := make(map[int64]bool)
	for _, b := range sender.batches {
		for _, ev := range b.Events {
			if seenSeq[ev.SequenceNo] {
				t.Fatalf("duplicate sequence_no %d during concurrent append/flush", ev.SequenceNo)
			}
			seenSeq[ev.SequenceNo] = true
		}
	}
	if len(seenSeq) != 60 || sc.PendingCount() != 0 {
		t.Fatalf("expected 60 unique monotonic events flushed, seen=%d pending=%d", len(seenSeq), sc.PendingCount())
	}
}
