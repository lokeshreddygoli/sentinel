package usage

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	ErrSpoolFull          = errors.New("durable usage spool capacity exceeded")
	ErrInvalidAckResponse = errors.New("invalid usage acknowledgement response from arbiter")
	ErrCorruptCheckpoint  = errors.New("corrupt usage spool checkpoint")
)

// EventRecord is the durable JSON-lines representation of a usage event in Tollgate's local spool.
type EventRecord struct {
	EventID       string    `json:"eventId"`
	GatewayID     string    `json:"gatewayId"`
	NodeEpoch     int64     `json:"nodeEpoch"`
	SequenceNo    int64     `json:"sequenceNo"`
	TenantID      string    `json:"tenantId"`
	RouteID       string    `json:"routeId"`
	PolicyID      string    `json:"policyId"`
	LeaseID       string    `json:"leaseId"`
	Cost          int64     `json:"cost"`
	Allowed       bool      `json:"allowed"`
	StatusCode    int32     `json:"statusCode"`
	Critical      bool      `json:"critical"`
	LatencyMicros int64     `json:"latencyMicros"`
	OccurredAt    time.Time `json:"occurredAt"`
	TraceID       string    `json:"traceId"`
	RequestID     string    `json:"requestId"`
}

type spoolCheckpoint struct {
	NodeEpoch    int64 `json:"nodeEpoch"`
	NextSequence int64 `json:"nextSequence"`
}

// NextNodeEpoch atomically loads and increments a durable per-gateway node epoch on startup,
// guaranteeing strictly increasing fencing epochs across restarts even if wall clocks regress.
func NextNodeEpoch(spoolDir, gatewayID string) (int64, error) {
	if spoolDir == "" {
		return time.Now().UnixMilli(), nil
	}
	if err := os.MkdirAll(spoolDir, 0o750); err != nil {
		return 0, fmt.Errorf("create spool dir: %w", err)
	}
	epochPath := filepath.Join(spoolDir, fmt.Sprintf("%s-epoch.json", gatewayID))
	var state struct {
		Epoch int64 `json:"epoch"`
	}
	raw, err := os.ReadFile(epochPath)
	if err == nil {
		if uErr := json.Unmarshal(raw, &state); uErr != nil || state.Epoch < 1 {
			tmpRaw, tmpErr := os.ReadFile(epochPath + ".tmp")
			if tmpErr != nil || json.Unmarshal(tmpRaw, &state) != nil || state.Epoch < 1 {
				return 0, fmt.Errorf("corrupted node epoch state at %s", epochPath)
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return 0, fmt.Errorf("read node epoch %s: %w", epochPath, err)
	} else if tmpRaw, tmpErr := os.ReadFile(epochPath + ".tmp"); tmpErr == nil {
		if uErr := json.Unmarshal(tmpRaw, &state); uErr != nil || state.Epoch < 1 {
			return 0, fmt.Errorf("corrupted backup node epoch state at %s.tmp", epochPath)
		}
	}
	next := state.Epoch + 1
	if next < 1 {
		next = 1
	}
	state.Epoch = next
	encoded, err := json.Marshal(state)
	if err != nil {
		return 0, err
	}
	if err := writeFileAtomic(epochPath, encoded); err != nil {
		return 0, err
	}
	return next, nil
}

// Spool buffers usage events durably on disk with bounded capacity, atomic checkpoints, corruption
// quarantine/recovery, in-flight eviction protection, retryable backoff, and event-ID acknowledgements.
type Spool struct {
	mu                      sync.Mutex
	filePath                string
	file                    *os.File
	writer                  *bufio.Writer
	checkpointPath          string
	quarantinePath          string
	maxBytes                int64
	failClosedOnFull        bool
	gatewayID               string
	nodeEpoch               int64
	nextSeq                 int64
	pending                 []EventRecord
	pendingCount            atomic.Int64
	pendingBytes            int64
	inFlight                map[string]bool
	retryAfter              map[string]time.Time
	retryAttempts           map[string]int
	droppedNonCrit          int64
	corruptedLinesRecovered int64
	unsyncedCritical        int
	uncompactedAckedBytes   int64
	lastSyncAt              time.Time
	writeBuf                bytes.Buffer
	seqPrefix               string
}

// NewSpool initializes a crash-safe bounded durable usage spool.
func NewSpool(spoolDir, gatewayID string, nodeEpoch int64, maxBytes int64, failClosedOnFull bool) (*Spool, error) {
	if maxBytes <= 0 {
		maxBytes = 64 * 1024 * 1024
	}
	s := &Spool{
		maxBytes:         maxBytes,
		failClosedOnFull: failClosedOnFull,
		gatewayID:        gatewayID,
		nodeEpoch:        nodeEpoch,
		nextSeq:          1,
		inFlight:         make(map[string]bool),
		retryAfter:       make(map[string]time.Time),
		retryAttempts:    make(map[string]int),
		lastSyncAt:       time.Now(),
		seqPrefix:        fmt.Sprintf("%s:%d:", gatewayID, nodeEpoch),
	}
	if spoolDir != "" {
		if err := os.MkdirAll(spoolDir, 0o750); err != nil {
			return nil, fmt.Errorf("create spool dir: %w", err)
		}
		s.filePath = filepath.Join(spoolDir, fmt.Sprintf("%s-usage.jsonl", gatewayID))
		s.checkpointPath = filepath.Join(spoolDir, fmt.Sprintf("%s-seq.ckpt", gatewayID))
		s.quarantinePath = filepath.Join(spoolDir, fmt.Sprintf("%s-corrupt.jsonl", gatewayID))
		if err := s.loadCheckpointAndSpool(); err != nil {
			return nil, err
		}
		if err := s.openAppendFileLocked(); err != nil {
			return nil, err
		}
	}
	s.pendingCount.Store(int64(len(s.pending)))
	return s, nil
}

func (s *Spool) openAppendFileLocked() error {
	if s.filePath == "" || s.file != nil {
		return nil
	}
	f, err := os.OpenFile(s.filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return fmt.Errorf("open spool file: %w", err)
	}
	s.file = f
	s.writer = bufio.NewWriterSize(f, 64*1024)
	return nil
}

func (s *Spool) closeAppendFileLocked() error {
	if s.writer != nil {
		if err := s.writer.Flush(); err != nil {
			_ = s.file.Close()
			s.writer = nil
			s.file = nil
			return err
		}
		s.writer = nil
	}
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

// SyncIfDirty flushes OS-buffered spool appends to disk periodically or when forced.
func (s *Spool) SyncIfDirty(force bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writer != nil && s.writer.Buffered() > 0 {
		if err := s.writer.Flush(); err != nil {
			return err
		}
	}
	if s.file == nil || s.unsyncedCritical == 0 {
		return nil
	}
	if !force && time.Since(s.lastSyncAt) < 50*time.Millisecond {
		return nil
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	s.unsyncedCritical = 0
	s.lastSyncAt = time.Now()
	return nil
}

// Close syncs and closes the underlying spool file handle.
func (s *Spool) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var flushErr error
	if s.writer != nil {
		flushErr = s.writer.Flush()
		s.writer = nil
	}
	if s.file == nil {
		return flushErr
	}
	var syncErr error
	if s.unsyncedCritical > 0 {
		syncErr = s.file.Sync()
		s.unsyncedCritical = 0
	}
	closeErr := s.file.Close()
	s.file = nil
	if flushErr != nil {
		return flushErr
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func (s *Spool) loadCheckpointAndSpool() error {
	// Recover atomic checkpoint if crash occurred after drain; never reset sequence on corrupt checkpoint.
	ckptValid := false
	ckptExist := false
	for _, p := range []string{s.checkpointPath, s.checkpointPath + ".tmp"} {
		raw, err := os.ReadFile(p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read spool checkpoint %s: %w", p, err)
		}
		ckptExist = true
		var ckpt spoolCheckpoint
		if json.Unmarshal(raw, &ckpt) == nil && ckpt.NextSequence >= 1 {
			ckptValid = true
			if ckpt.NodeEpoch == s.nodeEpoch && ckpt.NextSequence > s.nextSeq {
				s.nextSeq = ckpt.NextSequence
			}
		}
	}
	if ckptExist && !ckptValid {
		return ErrCorruptCheckpoint
	}

	// Recover orphaned .tmp spool if primary file is missing or empty after crash during compaction.
	if info, err := os.Stat(s.filePath); errors.Is(err, os.ErrNotExist) || (err == nil && info.Size() == 0) {
		tmpPath := s.filePath + ".tmp"
		if tmpInfo, tmpErr := os.Stat(tmpPath); tmpErr == nil && tmpInfo.Size() > 0 {
			if renErr := os.Rename(tmpPath, s.filePath); renErr != nil {
				return fmt.Errorf("recover orphaned spool tmp: %w", renErr)
			}
		}
	}

	f, err := os.Open(s.filePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open existing spool: %w", err)
	}

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var corruptLines [][]byte
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec EventRecord
		if err := json.Unmarshal(line, &rec); err != nil || rec.SequenceNo < 1 || rec.GatewayID == "" || rec.EventID == "" {
			cp := make([]byte, len(line))
			copy(cp, line)
			corruptLines = append(corruptLines, cp)
			s.corruptedLinesRecovered++
			continue
		}
		s.pending = append(s.pending, rec)
		s.pendingBytes += int64(len(line) + 1)
		if rec.NodeEpoch == s.nodeEpoch && rec.SequenceNo >= s.nextSeq {
			s.nextSeq = rec.SequenceNo + 1
		}
	}
	scanErr := scanner.Err()
	closeErr := f.Close()
	if scanErr != nil {
		return scanErr
	}
	if closeErr != nil {
		return closeErr
	}
	if len(corruptLines) > 0 {
		if err := s.quarantineCorruptLinesLocked(corruptLines); err != nil {
			return fmt.Errorf("quarantine corrupt spool lines: %w", err)
		}
		if err := s.persistCheckpointLocked(); err != nil {
			return err
		}
		_, err := s.rewriteSpoolSliceLocked(s.pending)
		return err
	}
	return nil
}

func (s *Spool) quarantineCorruptLinesLocked(lines [][]byte) error {
	if s.quarantinePath == "" || len(lines) == 0 {
		return nil
	}
	qf, err := os.OpenFile(s.quarantinePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return err
	}
	for _, l := range lines {
		if _, wErr := qf.Write(append(l, '\n')); wErr != nil {
			_ = qf.Close()
			return wErr
		}
	}
	if sErr := qf.Sync(); sErr != nil {
		_ = qf.Close()
		return sErr
	}
	return qf.Close()
}

// Append assigns a monotonic sequence number and durably appends the record to the spool.
func (s *Spool) Append(rec EventRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec.GatewayID = s.gatewayID
	rec.NodeEpoch = s.nodeEpoch
	rec.SequenceNo = s.nextSeq
	if rec.EventID == "" {
		rec.EventID = s.seqPrefix + strconv.FormatInt(rec.SequenceNo, 10)
	}
	if rec.OccurredAt.IsZero() {
		rec.OccurredAt = time.Now().UTC()
	}

	if !rec.Critical && s.maxBytes >= 1024*1024 && s.pendingBytes >= s.maxBytes/4 {
		s.droppedNonCrit++
		return nil
	}

	s.writeBuf.Reset()
	appendEventJSON(&s.writeBuf, &rec)
	lineLen := int64(s.writeBuf.Len())

	if s.pendingBytes+lineLen > s.maxBytes {
		if !rec.Critical {
			s.droppedNonCrit++
			return nil
		}
		if err := s.shedNonCriticalLocked(lineLen); err != nil {
			return fmt.Errorf("shed non-critical spool entries: %w", err)
		}
		if s.pendingBytes+lineLen > s.maxBytes {
			if s.failClosedOnFull {
				return ErrSpoolFull
			}
			// Drop oldest non-in-flight record only when failClosedOnFull is disabled.
			evicted, evErr := s.evictOldestNonInFlightLocked()
			if evErr != nil {
				return fmt.Errorf("evict oldest spool record: %w", evErr)
			}
			if !evicted {
				return ErrSpoolFull
			}
		}
	}

	if s.filePath != "" {
		if s.file == nil {
			if err := s.openAppendFileLocked(); err != nil {
				return err
			}
		}
		if _, writeErr := s.writer.Write(s.writeBuf.Bytes()); writeErr != nil {
			return writeErr
		}
		if len(s.pending) <= 8 {
			if flushErr := s.writer.Flush(); flushErr != nil {
				return flushErr
			}
		}
		if rec.Critical {
			s.unsyncedCritical++
		}
	}

	s.nextSeq++
	s.pending = append(s.pending, rec)
	s.pendingBytes += lineLen
	s.pendingCount.Store(int64(len(s.pending)))
	return nil
}

func appendEventJSON(buf *bytes.Buffer, rec *EventRecord) {
	b := buf.AvailableBuffer()
	b = append(b, `{"eventId":`...)
	b = strconv.AppendQuote(b, rec.EventID)
	b = append(b, `,"gatewayId":`...)
	b = strconv.AppendQuote(b, rec.GatewayID)
	b = append(b, `,"nodeEpoch":`...)
	b = strconv.AppendInt(b, rec.NodeEpoch, 10)
	b = append(b, `,"sequenceNo":`...)
	b = strconv.AppendInt(b, rec.SequenceNo, 10)
	b = append(b, `,"tenantId":`...)
	b = strconv.AppendQuote(b, rec.TenantID)
	b = append(b, `,"routeId":`...)
	b = strconv.AppendQuote(b, rec.RouteID)
	b = append(b, `,"policyId":`...)
	b = strconv.AppendQuote(b, rec.PolicyID)
	b = append(b, `,"leaseId":`...)
	b = strconv.AppendQuote(b, rec.LeaseID)
	b = append(b, `,"cost":`...)
	b = strconv.AppendInt(b, rec.Cost, 10)
	b = append(b, `,"allowed":`...)
	b = strconv.AppendBool(b, rec.Allowed)
	b = append(b, `,"statusCode":`...)
	b = strconv.AppendInt(b, int64(rec.StatusCode), 10)
	b = append(b, `,"critical":`...)
	b = strconv.AppendBool(b, rec.Critical)
	b = append(b, `,"latencyMicros":`...)
	b = strconv.AppendInt(b, rec.LatencyMicros, 10)
	b = append(b, `,"occurredAt":"`...)
	b = rec.OccurredAt.AppendFormat(b, time.RFC3339Nano)
	b = append(b, `","traceId":`...)
	b = strconv.AppendQuote(b, rec.TraceID)
	b = append(b, `,"requestId":`...)
	b = strconv.AppendQuote(b, rec.RequestID)
	b = append(b, "}\n"...)
	_, _ = buf.Write(b)
}

func (s *Spool) shedNonCriticalLocked(needed int64) error {
	target := needed
	if minBatch := s.maxBytes / 8; minBatch > target {
		target = minBatch
	}
	kept := make([]EventRecord, 0, len(s.pending))
	freed := int64(0)
	dropped := int64(0)
	for _, item := range s.pending {
		// Never evict an event currently in flight over gRPC!
		if !item.Critical && !s.inFlight[item.EventID] && freed < target {
			raw, err := json.Marshal(item)
			if err != nil {
				return err
			}
			freed += int64(len(raw) + 1)
			dropped++
			continue
		}
		kept = append(kept, item)
	}
	if freed > 0 {
		newBytes, err := s.rewriteSpoolSliceLocked(kept)
		if err != nil {
			return err
		}
		s.pending = kept
		s.pendingCount.Store(int64(len(kept)))
		s.pendingBytes = newBytes
		s.droppedNonCrit += dropped
	}
	return nil
}

func (s *Spool) evictOldestNonInFlightLocked() (bool, error) {
	for idx, item := range s.pending {
		if !s.inFlight[item.EventID] {
			kept := make([]EventRecord, 0, len(s.pending)-1)
			kept = append(kept, s.pending[:idx]...)
			kept = append(kept, s.pending[idx+1:]...)
			newBytes, err := s.rewriteSpoolSliceLocked(kept)
			if err != nil {
				return false, err
			}
			s.pending = kept
			s.pendingCount.Store(int64(len(kept)))
			s.pendingBytes = newBytes
			return true, nil
		}
	}
	return false, nil
}

// AcquireBatch returns up to maxItems buffered events not in-flight and not in retry backoff.
func (s *Spool) AcquireBatch(maxItems int) []EventRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return nil
	}
	now := time.Now().UTC()
	limit := maxItems
	if limit <= 0 || limit > len(s.pending) {
		limit = len(s.pending)
	}
	out := make([]EventRecord, 0, limit)
	for _, rec := range s.pending {
		if s.inFlight[rec.EventID] {
			continue
		}
		if until, delayed := s.retryAfter[rec.EventID]; delayed && now.Before(until) {
			continue
		}
		s.inFlight[rec.EventID] = true
		out = append(out, rec)
		if len(out) >= limit {
			break
		}
	}
	return out
}

// ReleaseBatchInFlight clears in-flight markers without deleting records (called on RPC/validation error).
func (s *Spool) ReleaseBatchInFlight(batch []EventRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range batch {
		delete(s.inFlight, rec.EventID)
	}
}

// AcknowledgeEvents validates Arbiter's event-ID ack/quarantine/retryable response against sentBatch,
// updates backoff for retryable events, persists monotonic sequence checkpoint before compaction,
// and retains full memory consistency if disk compaction fails.
func (s *Spool) AcknowledgeEvents(sentBatch []EventRecord, resp *sentinelv1.ReportUsageBatchResponse) error {
	if len(sentBatch) == 0 {
		return nil
	}
	if resp == nil {
		s.ReleaseBatchInFlight(sentBatch)
		return ErrInvalidAckResponse
	}

	sentSet := make(map[string]struct{}, len(sentBatch))
	for _, rec := range sentBatch {
		sentSet[rec.EventID] = struct{}{}
	}

	confirmed := make(map[string]struct{}, len(resp.AckedEventIds)+len(resp.QuarantinedEventIds))
	for _, id := range resp.AckedEventIds {
		if _, ok := sentSet[id]; !ok {
			s.ReleaseBatchInFlight(sentBatch)
			return fmt.Errorf("%w: unexpected acked event_id %q", ErrInvalidAckResponse, id)
		}
		confirmed[id] = struct{}{}
	}
	for _, id := range resp.QuarantinedEventIds {
		if _, ok := sentSet[id]; !ok {
			s.ReleaseBatchInFlight(sentBatch)
			return fmt.Errorf("%w: unexpected quarantined event_id %q", ErrInvalidAckResponse, id)
		}
		confirmed[id] = struct{}{}
	}

	retryableSet := make(map[string]struct{}, len(resp.RetryableEventIds))
	for _, id := range resp.RetryableEventIds {
		if _, ok := sentSet[id]; !ok {
			s.ReleaseBatchInFlight(sentBatch)
			return fmt.Errorf("%w: unexpected retryable event_id %q", ErrInvalidAckResponse, id)
		}
		retryableSet[id] = struct{}{}
	}

	// Reject empty/unexplained responses for non-empty batches so events are never silently lost.
	if len(confirmed) == 0 && len(retryableSet) == 0 {
		s.ReleaseBatchInFlight(sentBatch)
		return fmt.Errorf("%w: empty acknowledgement for batch of %d events", ErrInvalidAckResponse, len(sentBatch))
	}

	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, rec := range sentBatch {
		delete(s.inFlight, rec.EventID)
	}

	for id := range retryableSet {
		att := s.retryAttempts[id] + 1
		if att > 8 {
			att = 8
		}
		s.retryAttempts[id] = att
		delay := time.Duration(200<<(att-1)) * time.Millisecond
		if delay > 10*time.Second {
			delay = 10 * time.Second
		}
		s.retryAfter[id] = now.Add(delay)
	}

	if len(confirmed) == 0 {
		return nil
	}

	kept := make([]EventRecord, 0, len(s.pending))
	ackedCount := int64(0)
	for _, rec := range s.pending {
		if _, remove := confirmed[rec.EventID]; remove {
			ackedCount++
			continue
		}
		kept = append(kept, rec)
	}

	// Persist monotonic sequence checkpoint BEFORE compacting confirmed records away from disk.
	if err := s.persistCheckpointLocked(); err != nil {
		return fmt.Errorf("persist spool checkpoint: %w", err)
	}
	// Compact disk file immediately when empty or small (preserving small-spool error tests),
	// and amortize large-queue rewrites to avoid O(N^2) lock contention under 429 bursts.
	s.uncompactedAckedBytes += ackedCount * 256
	if len(kept) == 0 || len(kept) <= 512 || s.uncompactedAckedBytes >= 4*1024*1024 {
		newBytes, err := s.rewriteSpoolSliceLocked(kept)
		if err != nil {
			return fmt.Errorf("compact usage spool: %w", err)
		}
		s.pendingBytes = newBytes
		s.uncompactedAckedBytes = 0
	} else {
		estRemoved := ackedCount * 256
		if s.pendingBytes > estRemoved {
			s.pendingBytes -= estRemoved
		} else {
			s.pendingBytes = int64(len(kept)) * 256
		}
	}
	s.pending = kept
	s.pendingCount.Store(int64(len(kept)))
	for id := range confirmed {
		delete(s.retryAfter, id)
		delete(s.retryAttempts, id)
	}
	return nil
}

func (s *Spool) PendingCount() int {
	return int(s.pendingCount.Load())
}

func (s *Spool) UtilizationRatio() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maxBytes <= 0 {
		return 0
	}
	return float64(s.pendingBytes) / float64(s.maxBytes)
}

func (s *Spool) DroppedNonCriticalCount() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.droppedNonCrit
}

func (s *Spool) CorruptedLinesRecovered() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.corruptedLinesRecovered
}

func (s *Spool) persistCheckpointLocked() error {
	if s.checkpointPath == "" {
		return nil
	}
	raw, err := json.Marshal(spoolCheckpoint{
		NodeEpoch:    s.nodeEpoch,
		NextSequence: s.nextSeq,
	})
	if err != nil {
		return err
	}
	return writeFileAtomic(s.checkpointPath, raw)
}

func (s *Spool) rewriteSpoolSliceLocked(records []EventRecord) (int64, error) {
	var total int64
	buf := make([]byte, 0, len(records)*256)
	for _, rec := range records {
		raw, err := json.Marshal(rec)
		if err != nil {
			return 0, fmt.Errorf("marshal usage record %s: %w", rec.EventID, err)
		}
		buf = append(buf, raw...)
		buf = append(buf, '\n')
		total += int64(len(raw) + 1)
	}
	if s.filePath == "" {
		return total, nil
	}
	if err := s.closeAppendFileLocked(); err != nil {
		return 0, err
	}
	if err := writeFileAtomic(s.filePath, buf); err != nil {
		_ = s.openAppendFileLocked()
		return 0, err
	}
	if err := s.openAppendFileLocked(); err != nil {
		return 0, err
	}
	s.unsyncedCritical = 0
	s.lastSyncAt = time.Now()
	return total, nil
}

func writeFileAtomic(targetPath string, data []byte) error {
	tmpPath := targetPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, targetPath)
}

// BatchSender sends a batch of usage events to Arbiter.
type BatchSender interface {
	ReportUsageBatch(ctx context.Context, req *sentinelv1.ReportUsageBatchRequest) (*sentinelv1.ReportUsageBatchResponse, error)
}

// Reporter drains the durable spool asynchronously to Arbiter with exponential backoff.
type Reporter struct {
	flushMu       sync.Mutex
	spool         *Spool
	sender        BatchSender
	gatewayID     string
	nodeEpoch     int64
	batchSize     int
	flushInterval time.Duration
	wakeCh        chan struct{}
}

func NewReporter(spool *Spool, sender BatchSender, gatewayID string, nodeEpoch int64, batchSize int, flushInterval time.Duration) *Reporter {
	if batchSize <= 0 {
		batchSize = 100
	}
	if flushInterval <= 0 {
		flushInterval = 500 * time.Millisecond
	}
	return &Reporter{
		spool:         spool,
		sender:        sender,
		gatewayID:     gatewayID,
		nodeEpoch:     nodeEpoch,
		batchSize:     batchSize,
		flushInterval: flushInterval,
		wakeCh:        make(chan struct{}, 1),
	}
}

func (r *Reporter) Record(rec EventRecord) error {
	if err := r.spool.Append(rec); err != nil {
		return err
	}
	if r.spool.PendingCount() >= r.batchSize {
		select {
		case r.wakeCh <- struct{}{}:
		default:
		}
	}
	return nil
}

// Run flushes batches periodically until ctx is cancelled, then performs one final flush attempt.
func (r *Reporter) Run(ctx context.Context) {
	ticker := time.NewTicker(r.flushInterval)
	defer ticker.Stop()
	syncTicker := time.NewTicker(50 * time.Millisecond)
	defer syncTicker.Stop()

	backoff := 200 * time.Millisecond
	for {
		select {
		case <-ctx.Done():
			_ = r.spool.SyncIfDirty(true)
			flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = r.FlushOnce(flushCtx)
			cancel()
			return
		case <-syncTicker.C:
			_ = r.spool.SyncIfDirty(false)
			continue
		case <-r.wakeCh:
		case <-ticker.C:
		}

		if err := r.FlushOnce(ctx); err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > 10*time.Second {
				backoff = 10 * time.Second
			}
		} else {
			backoff = 200 * time.Millisecond
		}
	}
}

// FlushOnce drains buffered batches sequentially with event-ID acknowledgement validation.
func (r *Reporter) FlushOnce(ctx context.Context) error {
	if r.sender == nil {
		return nil
	}
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	_ = r.spool.SyncIfDirty(true)
	for {
		batch := r.spool.AcquireBatch(r.batchSize)
		if len(batch) == 0 {
			return nil
		}
		pbEvents := make([]*sentinelv1.UsageEvent, 0, len(batch))
		for _, ev := range batch {
			pbEvents = append(pbEvents, &sentinelv1.UsageEvent{
				EventId:       ev.EventID,
				GatewayId:     ev.GatewayID,
				NodeEpoch:     ev.NodeEpoch,
				SequenceNo:    ev.SequenceNo,
				TenantId:      ev.TenantID,
				RouteId:       ev.RouteID,
				PolicyId:      ev.PolicyID,
				LeaseId:       ev.LeaseID,
				Cost:          ev.Cost,
				Allowed:       ev.Allowed,
				StatusCode:    ev.StatusCode,
				Critical:      ev.Critical,
				LatencyMicros: ev.LatencyMicros,
				OccurredAt:    timestamppb.New(ev.OccurredAt),
				TraceId:       ev.TraceID,
				RequestId:     ev.RequestID,
			})
		}

		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := r.sender.ReportUsageBatch(callCtx, &sentinelv1.ReportUsageBatchRequest{
			GatewayId: r.gatewayID,
			NodeEpoch: r.nodeEpoch,
			Events:    pbEvents,
		})
		cancel()
		if err != nil {
			r.spool.ReleaseBatchInFlight(batch)
			return err
		}
		if err := r.spool.AcknowledgeEvents(batch, resp); err != nil {
			return err
		}
	}
}
