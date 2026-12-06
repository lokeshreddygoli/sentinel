package usage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
)

type fakeSender struct {
	failNext        bool
	customRespFn    func(req *sentinelv1.ReportUsageBatchRequest) *sentinelv1.ReportUsageBatchResponse
	batches         []*sentinelv1.ReportUsageBatchRequest
	duringFlushHook func()
	mu              sync.Mutex
}

func (f *fakeSender) ReportUsageBatch(_ context.Context, req *sentinelv1.ReportUsageBatchRequest) (*sentinelv1.ReportUsageBatchResponse, error) {
	if f.duringFlushHook != nil {
		f.duringFlushHook()
	}
	if f.failNext {
		return nil, errors.New("arbiter unreachable")
	}
	f.mu.Lock()
	f.batches = append(f.batches, req)
	f.mu.Unlock()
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

type faultInjectFile struct {
	inner       spoolFile
	onWrite     func(p []byte) error
	onSync      func() error
	onTruncate  func(size int64) error
	onClose     func() error
	writeCounts *atomic.Int64
	syncCounts  *atomic.Int64
}

func (f *faultInjectFile) Write(p []byte) (int, error) {
	if f.writeCounts != nil {
		f.writeCounts.Add(1)
	}
	if f.onWrite != nil {
		if err := f.onWrite(p); err != nil {
			return 0, err
		}
	}
	return f.inner.Write(p)
}

func (f *faultInjectFile) Sync() error {
	if f.syncCounts != nil {
		f.syncCounts.Add(1)
	}
	if f.onSync != nil {
		if err := f.onSync(); err != nil {
			return err
		}
	}
	return f.inner.Sync()
}

func (f *faultInjectFile) Truncate(size int64) error {
	if f.onTruncate != nil {
		if err := f.onTruncate(size); err != nil {
			return err
		}
	}
	return f.inner.Truncate(size)
}
func (f *faultInjectFile) Stat() (os.FileInfo, error) { return f.inner.Stat() }
func (f *faultInjectFile) Close() error {
	err := f.inner.Close()
	if f.onClose != nil {
		if cErr := f.onClose(); cErr != nil && err == nil {
			err = cErr
		}
	}
	return err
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
	if err := s1.Close(); err != nil {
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
	defer s2.Close()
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
	_ = s2.Close()

	// Reopen with empty spool under same epoch -> sequence checkpoint must continue at 3!
	s3, err := NewSpool(dir, "gw-1", 10, 64*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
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
	s, err := NewSpool(dir, "gw-comp", 2, 768, true)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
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
	defer sc.Close()
	sender := &fakeSender{}
	rep := NewReporter(sc, sender, "gw-conc", 5, 5, 10*time.Millisecond)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				if err := rep.Record(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
					t.Errorf("concurrent record failed: %v", err)
				}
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

// Regression test for Priority 0:
// Critical usage records MUST NOT be acknowledged before durable fsync, even when > 8 records are
// already pending, and MUST survive abrupt OS process termination (SIGKILL / TerminateProcess)
// without Close() or FlushOnce(), and recover without duplication.
func TestAbruptProcessTerminationSurvivesMoreThanEightPendingAndDeduplicates(t *testing.T) {
	if os.Getenv("SENTINEL_SPOOL_KILL_HELPER") == "1" {
		dir := os.Getenv("SENTINEL_SPOOL_TEST_DIR")
		count, _ := strconv.Atoi(os.Getenv("SENTINEL_SPOOL_TEST_COUNT"))
		sp, err := NewSpool(dir, "gw-kill", 1, 4*1024*1024, true)
		if err != nil {
			fmt.Fprintf(os.Stderr, "helper NewSpool failed: %v\n", err)
			os.Exit(2)
		}
		rep := NewReporter(sp, nil, "gw-kill", 1, 100, time.Hour)
		for i := 1; i <= count; i++ {
			if err := rep.Record(EventRecord{
				TenantID:   "tenant-abrupt",
				RouteID:    "route-1",
				PolicyID:   "pol-1",
				LeaseID:    "lease-1",
				Cost:       1,
				Allowed:    true,
				StatusCode: 200,
				Critical:   true,
				RequestID:  fmt.Sprintf("req-%d", i),
			}); err != nil {
				fmt.Fprintf(os.Stderr, "helper Record(%d) failed: %v\n", i, err)
				os.Exit(3)
			}
		}
		// Intentionally do NOT call sp.Close() or rep.FlushOnce().
		// Signal parent that all `count` critical events were acknowledged, then sleep to be killed abruptly.
		fmt.Println("ACKED")
		_ = os.Stdout.Sync()
		time.Sleep(30 * time.Second)
		os.Exit(0)
	}

	dir := t.TempDir()
	const expectedRecords = 32 // strictly > 8 pending records

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAbruptProcessTerminationSurvivesMoreThanEightPendingAndDeduplicates$")
	cmd.Env = append(os.Environ(),
		"SENTINEL_SPOOL_KILL_HELPER=1",
		"SENTINEL_SPOOL_TEST_DIR="+dir,
		fmt.Sprintf("SENTINEL_SPOOL_TEST_COUNT=%d", expectedRecords),
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderrBuf strings.Builder
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	// Wait for child to print "ACKED" (meaning all 32 critical Record() calls returned nil).
	buf := make([]byte, 64)
	n, readErr := stdout.Read(buf)
	if readErr != nil || !strings.Contains(string(buf[:n]), "ACKED") {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("helper failed before ACKED: readErr=%v out=%q stderr=%s", readErr, string(buf[:n]), stderrBuf.String())
	}

	// Abruptly terminate child process (SIGKILL / TerminateProcess) without graceful shutdown.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill helper failed: %v", err)
	}
	_ = cmd.Wait()

	// Restart recovery: open fresh spool on same directory; ALL 32 critical records must survive.
	recovered, err := NewSpool(dir, "gw-kill", 1, 4*1024*1024, true)
	if err != nil {
		t.Fatalf("restart NewSpool failed: %v", err)
	}
	defer recovered.Close()

	if recovered.PendingCount() != expectedRecords {
		t.Fatalf("durability loss after abrupt termination: expected %d records (>8), got %d", expectedRecords, recovered.PendingCount())
	}

	// Deduplicating Arbiter simulation + duplicate delivery test
	var mu sync.Mutex
	ingested := make(map[string]int64)
	deliveries := 0
	dedupSender := &fakeSender{
		customRespFn: func(req *sentinelv1.ReportUsageBatchRequest) *sentinelv1.ReportUsageBatchResponse {
			mu.Lock()
			defer mu.Unlock()
			deliveries++
			acked := make([]string, 0, len(req.Events))
			for _, ev := range req.Events {
				dedupKey := fmt.Sprintf("%s:%d:%d", ev.GatewayId, ev.NodeEpoch, ev.SequenceNo)
				if _, seen := ingested[dedupKey]; !seen {
					ingested[dedupKey] = ev.Cost
				}
				acked = append(acked, ev.EventId)
			}
			return &sentinelv1.ReportUsageBatchResponse{
				AcceptedCount: int32(len(acked)),
				AckedEventIds: acked,
			}
		},
	}

	// Simulate first delivery succeeding at Arbiter, then ACK lost in transit (error before AcknowledgeEvents),
	// followed by second delivery after restart recovery -> zero duplication!
	batch := recovered.AcquireBatch(100)
	if len(batch) != expectedRecords {
		t.Fatalf("expected batch of %d recovered events, got %d", expectedRecords, len(batch))
	}
	pbEvs := make([]*sentinelv1.UsageEvent, 0, len(batch))
	for i, ev := range batch {
		if ev.SequenceNo != int64(i+1) {
			t.Fatalf("expected contiguous sequence %d, got %d", i+1, ev.SequenceNo)
		}
		pbEvs = append(pbEvs, &sentinelv1.UsageEvent{
			EventId: ev.EventID, GatewayId: ev.GatewayID, NodeEpoch: ev.NodeEpoch,
			SequenceNo: ev.SequenceNo, TenantId: ev.TenantID, Cost: ev.Cost, Critical: ev.Critical,
		})
	}
	// First delivery succeeds at server, caller drops response and releases in-flight
	_, _ = dedupSender.ReportUsageBatch(context.Background(), &sentinelv1.ReportUsageBatchRequest{
		GatewayId: "gw-kill", NodeEpoch: 1, Events: pbEvs,
	})
	recovered.ReleaseBatchInFlight(batch)

	// Normal reporter flush re-delivers and acknowledges
	rep := NewReporter(recovered, dedupSender, "gw-kill", 1, 16, 20*time.Millisecond)
	if err := rep.FlushOnce(context.Background()); err != nil {
		t.Fatalf("FlushOnce failed: %v", err)
	}
	if recovered.PendingCount() != 0 {
		t.Fatalf("expected 0 pending after flush, got %d", recovered.PendingCount())
	}
	if len(ingested) != expectedRecords || deliveries < 2 {
		t.Fatalf("expected %d unique deduplicated records across >=2 deliveries, got unique=%d deliveries=%d", expectedRecords, len(ingested), deliveries)
	}

	// Appending after recovery must continue monotonically at sequence 33.
	if err := recovered.Append(EventRecord{TenantID: "tenant-abrupt", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}
	nextBatch := recovered.AcquireBatch(1)
	if len(nextBatch) != 1 || nextBatch[0].SequenceNo != expectedRecords+1 {
		t.Fatalf("expected post-recovery sequence %d, got %+v", expectedRecords+1, nextBatch)
	}
}

// Regression test verifying durable group commit using deterministic synchronization barriers:
//  1. A leader enters Sync() after Write() and blocks on a barrier channel; zero callers are acked before Sync() completes.
//  2. Concurrent followers coalesce into the next active batch, execute a single Write(), block in Sync(), and
//     cannot return from Append until Sync() succeeds.
func TestDurableGroupCommitBatchingAndSyncBeforeAck(t *testing.T) {
	dir := t.TempDir()
	var writeCount atomic.Int64
	var syncCount atomic.Int64
	var syncCompleted atomic.Int64

	syncEntered := make(chan int64, 16)
	syncRelease := make(chan struct{}, 16)

	hooks := ioHooks{
		openAppend: func(path string) (spoolFile, error) {
			f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
			if err != nil {
				return nil, err
			}
			return &faultInjectFile{
				inner:       f,
				writeCounts: &writeCount,
				syncCounts:  &syncCount,
				onSync: func() error {
					seq := syncCount.Load()
					syncEntered <- seq
					<-syncRelease
					return nil
				},
			}, nil
		},
		writeFileAtomic: writeFileAtomic,
	}

	sp, err := newSpoolWithHooks(dir, "gw-gc", 1, 16*1024*1024, true, hooks)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()

	type appendResult struct {
		id  int
		err error
	}
	ackedCh := make(chan appendResult, 64)

	// 1. Start batch-1 leader and block deterministically inside Sync() AFTER Write().
	go func() {
		err := sp.Append(EventRecord{
			TenantID: "t-gc", Cost: 1, Allowed: true, StatusCode: 200, Critical: true, RequestID: "leader-1",
		})
		if err == nil && syncCompleted.Load() < 1 {
			t.Errorf("batch-1 leader acknowledged before syncCompleted advanced")
		}
		ackedCh <- appendResult{id: 0, err: err}
	}()

	select {
	case seq := <-syncEntered:
		if seq != 1 {
			t.Fatalf("expected sync #1, got %d", seq)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for batch-1 leader to enter Sync()")
	}

	// Leader has already called Write() and is blocked inside Sync().
	// Verify zero records have been acknowledged yet.
	select {
	case res := <-ackedCh:
		t.Fatalf("critical Append returned before Sync() completed: %+v", res)
	case <-time.After(30 * time.Millisecond):
	}

	// 2. While batch-1 is blocked inside Sync(), enqueue 24 concurrent callers into batch-2.
	const followers = 24
	for i := 1; i <= followers; i++ {
		id := i
		go func() {
			err := sp.Append(EventRecord{
				TenantID:   "t-gc",
				Cost:       1,
				Allowed:    true,
				StatusCode: 200,
				Critical:   true,
				RequestID:  fmt.Sprintf("follower-%d", id),
			})
			if err == nil && syncCompleted.Load() < 2 {
				t.Errorf("follower %d acknowledged before batch-2 Sync() completed (syncCompleted=%d)", id, syncCompleted.Load())
			}
			ackedCh <- appendResult{id: id, err: err}
		}()
	}

	// Deterministically wait until all 24 batch-2 callers are queued in activeBatch (queuedBytes grows for all 24).
	deadline := time.Now().Add(3 * time.Second)
	for {
		sp.mu.Lock()
		b2Count := 0
		if sp.activeBatch != nil {
			b2Count = len(sp.activeBatch.reqs)
		}
		sp.mu.Unlock()
		if b2Count == followers {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d callers to coalesce into batch-2 (got %d)", followers, b2Count)
		}
		time.Sleep(1 * time.Millisecond)
	}

	// Confirm STILL zero acknowledgements while batch-1 Sync() is blocked.
	select {
	case res := <-ackedCh:
		t.Fatalf("caller %d acknowledged before batch-1 Sync() released", res.id)
	case <-time.After(20 * time.Millisecond):
	}

	// 3. Complete batch-1 Sync(): leader unblocks, and batch-2 enters Sync() after coalescing all 24 into ONE Write().
	syncCompleted.Store(1)
	syncRelease <- struct{}{}

	select {
	case res := <-ackedCh:
		if res.err != nil || res.id != 0 {
			t.Fatalf("unexpected batch-1 result: %+v", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for batch-1 leader ack")
	}

	select {
	case seq := <-syncEntered:
		if seq != 2 {
			t.Fatalf("expected sync #2 for coalesced batch-2, got %d", seq)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for batch-2 leader to enter Sync()")
	}

	// Batch-2 Write() has ALREADY executed (writeCount == 2), and batch-2 is blocked inside Sync().
	// Prove ZERO of the 24 batch-2 callers can be acknowledged before batch-2 Sync() finishes!
	if writeCount.Load() != 2 {
		t.Fatalf("expected exactly 2 Write() calls (batch-1 + coalesced batch-2), got %d", writeCount.Load())
	}
	select {
	case res := <-ackedCh:
		t.Fatalf("batch-2 caller %d acknowledged after Write() before Sync() completed!", res.id)
	case <-time.After(30 * time.Millisecond):
	}

	// 4. Release batch-2 Sync(): all 24 coalesced callers must now succeed.
	syncCompleted.Store(2)
	syncRelease <- struct{}{}

	total := 1 + followers
	for i := 0; i < followers; i++ {
		select {
		case res := <-ackedCh:
			if res.err != nil {
				t.Fatalf("batch-2 caller %d failed: %v", res.id, res.err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for batch-2 acknowledgements (%d/%d)", i, followers)
		}
	}

	if sp.PendingCount() != total {
		t.Fatalf("expected %d pending events, got %d", total, sp.PendingCount())
	}
	if syncCount.Load() != 2 || writeCount.Load() != 2 {
		t.Fatalf("expected exactly 2 group-commit Write+Sync cycles for %d records, got writes=%d syncs=%d",
			total, writeCount.Load(), syncCount.Load())
	}
	if err := sp.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen from disk without flush and verify all 25 records persisted with unique monotonic sequences 1..25
	reopened, err := NewSpool(dir, "gw-gc", 1, 16*1024*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.PendingCount() != total {
		t.Fatalf("expected %d records on disk after reopen, got %d", total, reopened.PendingCount())
	}
	batch := reopened.AcquireBatch(total)
	seen := make(map[int64]bool, total)
	for _, ev := range batch {
		seen[ev.SequenceNo] = true
	}
	if len(seen) != total {
		t.Fatalf("expected %d unique sequence numbers on disk, got %d", total, len(seen))
	}
}

// Regression test for disk write, sync, checkpoint, and close error propagation + fail-closed group batches.
func TestDiskWriteSyncCheckpointAndCloseErrorPropagation(t *testing.T) {
	dir := t.TempDir()
	var failWrite atomic.Bool
	var failSync atomic.Bool
	var failClose atomic.Bool
	var failCheckpoint atomic.Bool

	hooks := ioHooks{
		openAppend: func(path string) (spoolFile, error) {
			f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
			if err != nil {
				return nil, err
			}
			return &faultInjectFile{
				inner: f,
				onWrite: func([]byte) error {
					if failWrite.Load() {
						return errors.New("simulated ENOSPC write error")
					}
					return nil
				},
				onSync: func() error {
					if failSync.Load() {
						time.Sleep(2 * time.Millisecond)
						return errors.New("simulated EIO fsync error")
					}
					return nil
				},
				onClose: func() error {
					if failClose.Load() {
						return errors.New("simulated close error")
					}
					return nil
				},
			}, nil
		},
		writeFileAtomic: func(targetPath string, data []byte) error {
			if failCheckpoint.Load() && strings.HasSuffix(targetPath, "-seq.ckpt") {
				return errors.New("simulated checkpoint disk error")
			}
			return writeFileAtomic(targetPath, data)
		},
	}

	sp, err := newSpoolWithHooks(dir, "gw-err", 1, 1024*1024, true, hooks)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Seed 1 good critical record
	if err := sp.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}

	// 2. Write failure must fail closed and leave pending count unchanged at 1
	failWrite.Store(true)
	if err := sp.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err == nil {
		t.Fatal("expected write failure to propagate from Append")
	}
	if sp.PendingCount() != 1 {
		t.Fatalf("failed write must not enter pending queue, pending=%d", sp.PendingCount())
	}
	failWrite.Store(false)

	// 3. Sync failure during a concurrent batch must fail closed for ALL callers in the batch
	//    and roll back the file cleanly so no unacknowledged ghost records remain on disk.
	failSync.Store(true)
	const batchCallers = 10
	errs := make(chan error, batchCallers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < batchCallers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- sp.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true})
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for e := range errs {
		if e == nil {
			t.Fatal("expected every caller in failed-fsync batch to receive error")
		}
	}
	if sp.PendingCount() != 1 {
		t.Fatalf("failed fsync batch must not commit any records to pending, pending=%d", sp.PendingCount())
	}
	failSync.Store(false)

	// 4. Checkpoint write error must propagate from AcknowledgeEvents without dropping pending record
	batch := sp.AcquireBatch(10)
	if len(batch) != 1 {
		t.Fatalf("expected 1 batch item, got %d", len(batch))
	}
	failCheckpoint.Store(true)
	if err := sp.AcknowledgeEvents(batch, &sentinelv1.ReportUsageBatchResponse{
		AcceptedCount: 1,
		AckedEventIds: []string{batch[0].EventID},
	}); err == nil {
		t.Fatal("expected checkpoint write error to propagate from AcknowledgeEvents")
	}
	if sp.PendingCount() != 1 {
		t.Fatalf("failed checkpoint must keep record in pending, got %d", sp.PendingCount())
	}
	failCheckpoint.Store(false)

	// 5. Close error propagation
	failClose.Store(true)
	if err := sp.Close(); err == nil {
		t.Fatal("expected Close to propagate underlying close error")
	}
	failClose.Store(false)

	// 6. Reopen from disk: only the 1 truly synced critical record should exist (no failed batch ghosts)
	reopened, err := NewSpool(dir, "gw-err", 1, 1024*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.PendingCount() != 1 {
		t.Fatalf("expected exactly 1 durable record on disk after failed write/sync rollback, got %d", reopened.PendingCount())
	}
}

// Regression test verifying disk persistence/sync is completely separated from blocking network RPCs,
// and graceful shutdown drains without losing acknowledged critical records even if Arbiter is down.
func TestDelayedNetworkDoesNotBlockDiskPersistenceAndShutdownPreservesCriticalRecords(t *testing.T) {
	dir := t.TempDir()
	sp, err := NewSpool(dir, "gw-net", 1, 4*1024*1024, true)
	if err != nil {
		t.Fatal(err)
	}

	rpcStarted := make(chan struct{})
	releaseRPC := make(chan struct{})
	var closeOnce sync.Once
	slowSender := &fakeSender{
		customRespFn: func(req *sentinelv1.ReportUsageBatchRequest) *sentinelv1.ReportUsageBatchResponse {
			closeOnce.Do(func() { close(rpcStarted) })
			<-releaseRPC
			acked := make([]string, 0, len(req.Events))
			for _, ev := range req.Events {
				acked = append(acked, ev.EventId)
			}
			return &sentinelv1.ReportUsageBatchResponse{AcceptedCount: int32(len(acked)), AckedEventIds: acked}
		},
	}

	rep := NewReporter(sp, slowSender, "gw-net", 1, 5, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	go rep.Run(ctx)

	// Seed initial record to trigger slow RPC
	if err := rep.Record(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}
	<-rpcStarted

	// While ReportUsageBatch is blocked on the network, appending 20 more critical records (>8)
	// must complete rapidly with durable fsync and zero network blocking.
	appendStart := time.Now()
	for i := 0; i < 20; i++ {
		if err := rep.Record(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
			t.Fatalf("Record %d failed during slow network: %v", i, err)
		}
	}
	if elapsed := time.Since(appendStart); elapsed > 2*time.Second {
		t.Fatalf("disk persistence appeared stalled behind blocked network RPC: took %v", elapsed)
	}

	// Unblock slow RPC and verify graceful shutdown flushes all 21 records
	close(releaseRPC)
	cancel()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	if err := rep.WaitFlush(waitCtx); err != nil {
		t.Fatalf("WaitFlush failed on shutdown: %v", err)
	}
	if err := sp.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if sp.PendingCount() != 0 {
		t.Fatalf("expected all 21 critical records flushed on graceful shutdown, pending=%d", sp.PendingCount())
	}

	// Now test shutdown when Arbiter is completely unreachable:
	// WaitFlush surfaces the RPC error, Close succeeds, and all records remain intact on disk.
	dir2 := t.TempDir()
	sp2, err := NewSpool(dir2, "gw-down", 1, 4*1024*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	downSender := &fakeSender{failNext: true}
	rep2 := NewReporter(sp2, downSender, "gw-down", 1, 10, 20*time.Millisecond)
	ctx2, cancel2 := context.WithCancel(context.Background())
	go rep2.Run(ctx2)

	for i := 0; i < 12; i++ {
		if err := rep2.Record(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
			t.Fatal(err)
		}
	}
	cancel2()
	waitCtx2, waitCancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel2()
	if err := rep2.WaitFlush(waitCtx2); err == nil {
		t.Fatal("expected WaitFlush to return error when Arbiter is unreachable on shutdown")
	}
	if err := sp2.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify all 12 critical records survived on disk for recovery
	reopened2, err := NewSpool(dir2, "gw-down", 1, 4*1024*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened2.Close()
	if reopened2.PendingCount() != 12 {
		t.Fatalf("expected 12 critical records preserved on disk after unreachable-Arbiter shutdown, got %d", reopened2.PendingCount())
	}
}

// Regression tests for appendEventJSON: guarantees valid RFC 8259 JSON round-tripping across
// control characters (\a, \b, \f, \n, \r, \t, \v, NUL, \x1b), quotes, backslashes, HTML chars,
// Unicode line separators, emojis, invalid UTF-8 bytes, and out-of-range timestamps.
func TestAppendEventJSONRoundTripAllSupportedInputs(t *testing.T) {
	baseTime := time.Date(2026, 12, 6, 18, 30, 45, 123456789, time.UTC)
	cases := []struct {
		name string
		rec  EventRecord
	}{
		{
			name: "control_chars_and_escapes",
			rec: EventRecord{
				EventID:       "ev-\x00-\a-\b-\f-\n-\r-\t-\v-\x1b-\x1f",
				GatewayID:     `gw-"quoted"\slash/`,
				NodeEpoch:     42,
				SequenceNo:    7,
				TenantID:      "<tenant>&\"1\"",
				RouteID:       "route\u2028line\u2029sep",
				PolicyID:      "pol-日本語-🚀",
				LeaseID:       "lease\t\r\n",
				Cost:          5,
				Allowed:       true,
				StatusCode:    200,
				Critical:      true,
				LatencyMicros: 987654,
				OccurredAt:    baseTime,
				TraceID:       "trace\x01\x02",
				RequestID:     "req\\\"\x7f",
			},
		},
		{
			name: "invalid_utf8_bytes_replaced_validly",
			rec: EventRecord{
				EventID:    string([]byte{'e', 'v', '-', 0xff, 0xfe, 0x80}),
				GatewayID:  "gw-utf8",
				NodeEpoch:  1,
				SequenceNo: 2,
				TenantID:   string([]byte{'t', 0xc3, 0x28}),
				OccurredAt: baseTime.In(time.FixedZone("IST", 5*3600+30*60)),
				TraceID:    string([]byte{0xed, 0xa0, 0x80}),
				RequestID:  "ok",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := appendEventJSON(nil, &tc.rec)
			if err != nil {
				t.Fatalf("appendEventJSON failed: %v", err)
			}
			if !json.Valid(raw) {
				t.Fatalf("appendEventJSON emitted invalid JSON: %q", string(raw))
			}
			var decoded EventRecord
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("json.Unmarshal failed on %q: %v", string(raw), err)
			}
			stdRaw, stdErr := json.Marshal(tc.rec)
			if stdErr != nil {
				t.Fatalf("json.Marshal failed: %v", stdErr)
			}
			if gotTrimmed := strings.TrimSpace(string(raw)); gotTrimmed != string(stdRaw) {
				t.Fatalf("encoding parity mismatch with encoding/json:\n got: %s\nwant: %s", gotTrimmed, string(stdRaw))
			}
			var stdDecoded EventRecord
			if err := json.Unmarshal(stdRaw, &stdDecoded); err != nil {
				t.Fatalf("json.Unmarshal(stdRaw) failed: %v", err)
			}
			if decoded.EventID != stdDecoded.EventID || decoded.GatewayID != stdDecoded.GatewayID ||
				decoded.TenantID != stdDecoded.TenantID || decoded.RouteID != stdDecoded.RouteID ||
				decoded.PolicyID != stdDecoded.PolicyID || decoded.LeaseID != stdDecoded.LeaseID ||
				decoded.NodeEpoch != stdDecoded.NodeEpoch || decoded.SequenceNo != stdDecoded.SequenceNo ||
				decoded.Cost != stdDecoded.Cost || decoded.Allowed != stdDecoded.Allowed ||
				decoded.StatusCode != stdDecoded.StatusCode || decoded.Critical != stdDecoded.Critical ||
				decoded.LatencyMicros != stdDecoded.LatencyMicros || !decoded.OccurredAt.Equal(stdDecoded.OccurredAt) ||
				decoded.TraceID != stdDecoded.TraceID || decoded.RequestID != stdDecoded.RequestID {
				t.Fatalf("round-trip mismatch:\n got: %+v\nwant: %+v", decoded, stdDecoded)
			}
		})
	}

	// Out-of-range year must return an explicit error rather than emitting unparseable JSON.
	badYear := EventRecord{
		EventID:    "ev-bad-year",
		GatewayID:  "gw-1",
		NodeEpoch:  1,
		SequenceNo: 1,
		OccurredAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	if _, err := appendEventJSON(nil, &badYear); err == nil {
		t.Fatal("expected appendEventJSON to reject out-of-range year 10000")
	}
}

func FuzzAppendEventJSON(f *testing.F) {
	f.Add("ev-1", "gw-1", int64(1), int64(1), "t1", "r1", "p1", "l1", int64(1), true, int32(200), true, int64(10), int64(1765000000), "tr", "rq")
	f.Add("a\x00\a\v\x1b\"", "gw\\/\b\f\n\r\t", int64(-5), int64(999), "<>&\u2028\u2029", string([]byte{0xff, 0xfe}), "p", "l", int64(0), false, int32(429), false, int64(0), int64(0), "", "")
	f.Fuzz(func(t *testing.T, eventID, gwID string, epoch, seq int64, tenantID, routeID, policyID, leaseID string, cost int64, allowed bool, status int32, critical bool, lat int64, unixSec int64, traceID, reqID string) {
		// Clamp unix seconds into valid [0001, 9999] RFC3339 range unless testing rejection.
		ts := time.Unix(unixSec%(253402300799), 0).UTC()
		if ts.Year() < 0 {
			ts = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		}
		rec := EventRecord{
			EventID:       eventID,
			GatewayID:     gwID,
			NodeEpoch:     epoch,
			SequenceNo:    seq,
			TenantID:      tenantID,
			RouteID:       routeID,
			PolicyID:      policyID,
			LeaseID:       leaseID,
			Cost:          cost,
			Allowed:       allowed,
			StatusCode:    status,
			Critical:      critical,
			LatencyMicros: lat,
			OccurredAt:    ts,
			TraceID:       traceID,
			RequestID:     reqID,
		}
		raw, err := appendEventJSON(nil, &rec)
		if err != nil {
			t.Fatalf("unexpected error for valid year %d: %v", ts.Year(), err)
		}
		if !json.Valid(raw) {
			t.Fatalf("emitted invalid JSON %q", string(raw))
		}
		var out EventRecord
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("json.Unmarshal failed: %v (raw=%q)", err, string(raw))
		}
		if utf8.ValidString(eventID) && out.EventID != eventID {
			t.Fatalf("EventID mismatch: got %q want %q", out.EventID, eventID)
		}
		if utf8.ValidString(gwID) && out.GatewayID != gwID {
			t.Fatalf("GatewayID mismatch: got %q want %q", out.GatewayID, gwID)
		}
		if out.NodeEpoch != epoch || out.SequenceNo != seq || out.Cost != cost ||
			out.Allowed != allowed || out.StatusCode != status || out.Critical != critical ||
			out.LatencyMicros != lat || !out.OccurredAt.Equal(ts) {
			t.Fatalf("scalar field mismatch: got %+v want %+v", out, rec)
		}
	})
}

// Regression test proving failed rollback/truncation errors are propagated, storage is marked
// unhealthy, and all subsequent operations fail closed.
func TestFailedRollbackTruncationMarksStorageUnhealthyAndFailsClosed(t *testing.T) {
	dir := t.TempDir()
	var failSync atomic.Bool
	var failTruncate atomic.Bool

	hooks := ioHooks{
		openAppend: func(path string) (spoolFile, error) {
			f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
			if err != nil {
				return nil, err
			}
			return &faultInjectFile{
				inner: f,
				onSync: func() error {
					if failSync.Load() {
						return errors.New("simulated EIO fsync error")
					}
					return nil
				},
				onTruncate: func(int64) error {
					if failTruncate.Load() {
						return errors.New("simulated EIO truncate rollback error")
					}
					return nil
				},
			}, nil
		},
		writeFileAtomic: writeFileAtomic,
	}

	sp, err := newSpoolWithHooks(dir, "gw-rb", 1, 1024*1024, true, hooks)
	if err != nil {
		t.Fatal(err)
	}
	if !sp.Healthy() {
		t.Fatal("expected new spool to be healthy")
	}

	// Seed 1 good critical record
	if err := sp.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true}); err != nil {
		t.Fatal(err)
	}

	// Inject BOTH fsync failure and rollback Truncate failure
	failSync.Store(true)
	failTruncate.Store(true)
	err = sp.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true})
	if err == nil {
		t.Fatal("expected Append to return error when sync and rollback truncate both fail")
	}
	if !strings.Contains(err.Error(), "rollback truncate failed") {
		t.Fatalf("expected rollback truncation error to be propagated, got: %v", err)
	}
	if sp.Healthy() {
		t.Fatal("expected spool to be marked unhealthy after failed rollback truncation")
	}
	if sp.HealthError() == nil {
		t.Fatal("expected HealthError() to be non-nil")
	}

	// Clear injected disk faults: spool MUST remain unhealthy and fail closed!
	failSync.Store(false)
	failTruncate.Store(false)
	err2 := sp.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true})
	if !errors.Is(err2, ErrSpoolUnhealthy) {
		t.Fatalf("expected subsequent Append to fail closed with ErrSpoolUnhealthy, got: %v", err2)
	}
	if errSync := sp.SyncIfDirty(true); !errors.Is(errSync, ErrSpoolUnhealthy) {
		t.Fatalf("expected SyncIfDirty to fail closed with ErrSpoolUnhealthy, got: %v", errSync)
	}
	if sp.PendingCount() != 1 {
		t.Fatalf("expected failed batch not to enter pending, got %d", sp.PendingCount())
	}
	if errClose := sp.Close(); !errors.Is(errClose, ErrSpoolUnhealthy) {
		t.Fatalf("expected Close on unhealthy spool to surface ErrSpoolUnhealthy, got: %v", errClose)
	}
}

// Regression test verifying non-critical (429) events never block behind an active critical fsync,
// while still being drained by SyncIfDirty and FlushOnce.
func TestNonCriticalEventsDoNotBlockBehindCriticalFsync(t *testing.T) {
	dir := t.TempDir()
	inSync := make(chan struct{}, 4)
	releaseSync := make(chan struct{})

	hooks := ioHooks{
		openAppend: func(path string) (spoolFile, error) {
			f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
			if err != nil {
				return nil, err
			}
			return &faultInjectFile{
				inner: f,
				onSync: func() error {
					select {
					case inSync <- struct{}{}:
					default:
					}
					<-releaseSync
					return nil
				},
			}, nil
		},
		writeFileAtomic: writeFileAtomic,
	}

	sp, err := newSpoolWithHooks(dir, "gw-nc", 1, 4*1024*1024, true, hooks)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()

	critDone := make(chan error, 1)
	go func() {
		critDone <- sp.Append(EventRecord{TenantID: "t1", Cost: 1, Allowed: true, StatusCode: 200, Critical: true})
	}()
	<-inSync

	// While critical fsync is blocked, 50 non-critical (429) appends must complete without blocking.
	doneNonCrit := make(chan error, 1)
	go func() {
		for i := 0; i < 50; i++ {
			if err := sp.Append(EventRecord{TenantID: "t1", Cost: 0, Allowed: false, StatusCode: 429, Critical: false}); err != nil {
				doneNonCrit <- err
				return
			}
		}
		doneNonCrit <- nil
	}()
	select {
	case err := <-doneNonCrit:
		if err != nil {
			t.Fatalf("non-critical Append failed: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("non-critical 429 Append blocked behind critical fsync")
	}

	close(releaseSync)
	if err := <-critDone; err != nil {
		t.Fatalf("critical Append failed: %v", err)
	}
	if err := sp.SyncIfDirty(true); err != nil {
		t.Fatalf("SyncIfDirty failed: %v", err)
	}
	if sp.PendingCount() != 51 {
		t.Fatalf("expected 51 pending records (1 critical + 50 non-critical), got %d", sp.PendingCount())
	}
}
