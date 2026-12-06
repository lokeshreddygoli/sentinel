package usage

import (
	"context"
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

func (f *faultInjectFile) Truncate(size int64) error  { return f.inner.Truncate(size) }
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
	s, err := NewSpool(dir, "gw-comp", 2, 64*1024, true)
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

// Regression test verifying durable group commit:
// 1. Concurrent critical appends coalesce into fewer fsync calls than total critical appends.
// 2. Every critical append waits for fsync before returning.
// 3. Delayed sync holds callers until sync completes and does not drop records.
func TestDurableGroupCommitBatchingAndSyncBeforeAck(t *testing.T) {
	dir := t.TempDir()
	var writeCount atomic.Int64
	var syncCount atomic.Int64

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
					// Simulate realistic fsync latency (~4ms) so concurrent callers coalesce.
					time.Sleep(4 * time.Millisecond)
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

	const workers = 24
	const perWorker = 8
	const total = workers * perWorker

	var ackedCount atomic.Int64
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startGate
			for i := 0; i < perWorker; i++ {
				err := sp.Append(EventRecord{
					TenantID:   "t-gc",
					Cost:       1,
					Allowed:    true,
					StatusCode: 200,
					Critical:   true,
					RequestID:  fmt.Sprintf("w%d-%d", id, i),
				})
				if err != nil {
					t.Errorf("Append failed: %v", err)
					return
				}
				// Verify syncCount has already advanced when Append returns!
				if syncCount.Load() < 1 {
					t.Errorf("critical Append returned before any Sync() completed")
					return
				}
				ackedCount.Add(1)
			}
		}(w)
	}
	close(startGate)
	wg.Wait()

	if ackedCount.Load() != total {
		t.Fatalf("expected %d acked critical events, got %d", total, ackedCount.Load())
	}
	if sp.PendingCount() != total {
		t.Fatalf("expected %d pending events, got %d", total, sp.PendingCount())
	}
	syncs := syncCount.Load()
	if syncs == 0 || syncs >= total {
		t.Fatalf("expected group commit batching (1 <= syncs < %d), got syncs=%d writes=%d", total, syncs, writeCount.Load())
	}
	if err := sp.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen from disk without flush and verify all 192 records persisted with unique monotonic sequences 1..192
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
