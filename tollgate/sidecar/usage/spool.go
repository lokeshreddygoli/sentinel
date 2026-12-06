package usage

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	ErrSpoolFull          = errors.New("durable usage spool capacity exceeded")
	ErrSpoolClosed        = errors.New("durable usage spool is closed")
	ErrSpoolUnhealthy     = errors.New("durable usage spool storage is unhealthy")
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

type pendingEntry struct {
	rec      EventRecord
	byteSize int64
}

type commitBatch struct {
	reqs       []pendingEntry
	buf        bytes.Buffer
	totalBytes int64
	syncNeeded bool
	done       chan struct{}
	err        error
}

type spoolFile interface {
	Write(p []byte) (int, error)
	Sync() error
	Truncate(size int64) error
	Stat() (os.FileInfo, error)
	Close() error
}

type ioHooks struct {
	openAppend      func(path string) (spoolFile, error)
	writeFileAtomic func(targetPath string, data []byte) error
}

func defaultIOHooks() ioHooks {
	return ioHooks{
		openAppend: func(path string) (spoolFile, error) {
			return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
		},
		writeFileAtomic: writeFileAtomic,
	}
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

// Spool buffers usage events durably on disk with true durable group commit for critical events,
// bounded capacity, atomic checkpoints, corruption quarantine/recovery, in-flight eviction
// protection, retryable backoff, and event-ID acknowledgements.
//
// Lock ordering invariant: ckptMu -> ioMu -> mu.
type Spool struct {
	ckptMu                  sync.Mutex
	ioMu                    sync.Mutex
	mu                      sync.Mutex
	filePath                string
	file                    spoolFile
	fileSize                int64
	checkpointPath          string
	quarantinePath          string
	maxBytes                int64
	failClosedOnFull        bool
	gatewayID               string
	nodeEpoch               int64
	nextSeq                 int64
	pending                 []pendingEntry
	pendingCount            atomic.Int64
	pendingBytes            int64
	queuedBytes             int64
	inFlight                map[string]bool
	retryAfter              map[string]time.Time
	retryAttempts           map[string]int
	droppedNonCrit          int64
	corruptedLinesRecovered int64
	nonCritPendingBuf       bytes.Buffer
	ioScratch               []byte
	unsyncedNonCritBytes    int64
	uncompactedAckedBytes   int64
	lastSyncAt              time.Time
	activeBatch             *commitBatch
	closed                  bool
	unhealthy               atomic.Bool
	unhealthyErr            error
	seqPrefix               string
	hooks                   ioHooks
}

// NewSpool initializes a crash-safe bounded durable usage spool.
func NewSpool(spoolDir, gatewayID string, nodeEpoch int64, maxBytes int64, failClosedOnFull bool) (*Spool, error) {
	return newSpoolWithHooks(spoolDir, gatewayID, nodeEpoch, maxBytes, failClosedOnFull, defaultIOHooks())
}

func newSpoolWithHooks(spoolDir, gatewayID string, nodeEpoch int64, maxBytes int64, failClosedOnFull bool, hooks ioHooks) (*Spool, error) {
	if maxBytes <= 0 {
		maxBytes = 64 * 1024 * 1024
	}
	if hooks.openAppend == nil || hooks.writeFileAtomic == nil {
		hooks = defaultIOHooks()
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
		hooks:            hooks,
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
	_, statErr := os.Stat(s.filePath)
	created := errors.Is(statErr, os.ErrNotExist)
	f, err := s.hooks.openAppend(s.filePath)
	if err != nil {
		return fmt.Errorf("open spool file: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("stat spool file: %w", err)
	}
	if created {
		if dirErr := syncParentDir(s.filePath); dirErr != nil {
			_ = f.Close()
			return fmt.Errorf("sync spool dir: %w", dirErr)
		}
	}
	s.file = f
	s.fileSize = info.Size()
	return nil
}

func (s *Spool) closeAppendFileLocked() error {
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

// Healthy reports whether the spool's underlying disk storage is healthy and free of
// unrecovered rollback/truncation or handle errors.
func (s *Spool) Healthy() bool {
	return !s.unhealthy.Load()
}

// HealthError returns the error that caused storage to be marked unhealthy, or nil if healthy.
func (s *Spool) HealthError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unhealthyErr
}

func (s *Spool) markUnhealthyLocked(err error) {
	if err == nil {
		err = ErrSpoolUnhealthy
	}
	if s.unhealthyErr == nil {
		s.unhealthyErr = err
	}
	s.unhealthy.Store(true)
}

func (s *Spool) markUnhealthy(err error) {
	s.mu.Lock()
	s.markUnhealthyLocked(err)
	s.mu.Unlock()
}

// SyncIfDirty flushes buffered non-critical writes and synchronizes dirty non-critical data to disk
// periodically or when forced. Critical records are always synchronized via group commit prior to Append returning.
func (s *Spool) SyncIfDirty(force bool) error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()

	s.mu.Lock()
	if s.unhealthy.Load() {
		err := fmt.Errorf("%w: %v", ErrSpoolUnhealthy, s.unhealthyErr)
		s.mu.Unlock()
		return err
	}
	closed := s.closed
	dirty := s.unsyncedNonCritBytes > 0 || s.nonCritPendingBuf.Len() > 0
	lastSync := s.lastSyncAt
	if closed || s.file == nil || !dirty || (!force && time.Since(lastSync) < 50*time.Millisecond) {
		s.mu.Unlock()
		return nil
	}
	var nonCritData []byte
	if n := s.nonCritPendingBuf.Len(); n > 0 {
		if cap(s.ioScratch) < n {
			s.ioScratch = make([]byte, n)
		}
		nonCritData = s.ioScratch[:n]
		copy(nonCritData, s.nonCritPendingBuf.Bytes())
		s.nonCritPendingBuf.Reset()
	}
	s.mu.Unlock()

	if len(nonCritData) > 0 {
		prevSize := s.fileSize
		if err := writeAll(s.file, nonCritData); err != nil {
			baseErr := fmt.Errorf("write non-critical usage spool: %w", err)
			if rbErr := s.rollbackFailedAppendLocked(prevSize); rbErr != nil {
				combErr := fmt.Errorf("%w: rollback truncate failed: %w", baseErr, rbErr)
				s.markUnhealthy(combErr)
				return combErr
			}
			s.mu.Lock()
			if !s.closed {
				s.nonCritPendingBuf.Write(nonCritData)
			}
			s.mu.Unlock()
			return baseErr
		}
		s.fileSize = prevSize + int64(len(nonCritData))
	}

	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("sync usage spool: %w", err)
	}
	s.mu.Lock()
	s.unsyncedNonCritBytes = 0
	s.lastSyncAt = time.Now()
	s.mu.Unlock()
	return nil
}

// Close flushes pending non-critical disk writes, compacts any uncompacted acknowledged records,
// persists the checkpoint, and closes the underlying spool file handle.
func (s *Spool) Close() error {
	s.ckptMu.Lock()
	defer s.ckptMu.Unlock()
	s.ioMu.Lock()
	defer s.ioMu.Unlock()

	s.mu.Lock()
	if s.closed {
		unhealthyErr := s.unhealthyErr
		s.mu.Unlock()
		if unhealthyErr != nil {
			return fmt.Errorf("%w: %v", ErrSpoolUnhealthy, unhealthyErr)
		}
		return nil
	}
	s.closed = true
	if s.activeBatch != nil {
		b := s.activeBatch
		s.activeBatch = nil
		s.queuedBytes -= b.totalBytes
		b.err = ErrSpoolClosed
		close(b.done)
	}
	unhealthy := s.unhealthy.Load()
	unhealthyErr := s.unhealthyErr
	uncompacted := s.uncompactedAckedBytes
	dirtyNonCrit := s.unsyncedNonCritBytes > 0 || s.nonCritPendingBuf.Len() > 0
	var nonCritData []byte
	if !unhealthy && s.nonCritPendingBuf.Len() > 0 {
		nonCritData = make([]byte, s.nonCritPendingBuf.Len())
		copy(nonCritData, s.nonCritPendingBuf.Bytes())
		s.nonCritPendingBuf.Reset()
	}
	kept := make([]pendingEntry, len(s.pending))
	copy(kept, s.pending)
	nextSeq := s.nextSeq
	s.mu.Unlock()

	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if unhealthy {
		recordErr(fmt.Errorf("%w: %v", ErrSpoolUnhealthy, unhealthyErr))
		if err := s.closeAppendFileLocked(); err != nil {
			recordErr(fmt.Errorf("close usage spool: %w", err))
		}
		return firstErr
	}

	if s.file != nil {
		if uncompacted > 0 && s.filePath != "" {
			if err := s.persistCheckpointForSeqLocked(nextSeq); err != nil {
				recordErr(fmt.Errorf("persist spool checkpoint on close: %w", err))
			} else {
				newBytes, err := s.rewriteSpoolSliceLocked(kept)
				if err != nil {
					recordErr(fmt.Errorf("compact usage spool on close: %w", err))
				} else {
					s.mu.Lock()
					s.pendingBytes = newBytes
					s.uncompactedAckedBytes = 0
					s.unsyncedNonCritBytes = 0
					s.nonCritPendingBuf.Reset()
					s.mu.Unlock()
				}
			}
		} else if dirtyNonCrit {
			if len(nonCritData) > 0 {
				prevSize := s.fileSize
				if err := writeAll(s.file, nonCritData); err != nil {
					baseErr := fmt.Errorf("write usage spool on close: %w", err)
					if rbErr := s.rollbackFailedAppendLocked(prevSize); rbErr != nil {
						combErr := fmt.Errorf("%w: rollback truncate failed: %w", baseErr, rbErr)
						s.markUnhealthy(combErr)
						recordErr(combErr)
					} else {
						recordErr(baseErr)
					}
				} else {
					s.fileSize = prevSize + int64(len(nonCritData))
				}
			}
			if firstErr == nil {
				if err := s.file.Sync(); err != nil {
					recordErr(fmt.Errorf("sync usage spool on close: %w", err))
				} else {
					s.mu.Lock()
					s.unsyncedNonCritBytes = 0
					s.lastSyncAt = time.Now()
					s.mu.Unlock()
				}
			}
		}
		if err := s.closeAppendFileLocked(); err != nil {
			recordErr(fmt.Errorf("close usage spool: %w", err))
		}
	}
	return firstErr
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
			if dirErr := syncParentDir(s.filePath); dirErr != nil {
				return fmt.Errorf("sync recovered spool dir: %w", dirErr)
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
		lineLen := int64(len(line) + 1)
		s.pending = append(s.pending, pendingEntry{rec: rec, byteSize: lineLen})
		s.pendingBytes += lineLen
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
		newBytes, err := s.rewriteSpoolSliceLocked(s.pending)
		if err != nil {
			return err
		}
		s.pendingBytes = newBytes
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
	if cErr := qf.Close(); cErr != nil {
		return cErr
	}
	return syncParentDir(s.quarantinePath)
}

func (s *Spool) prepareRecordLocked(rec EventRecord, seq int64) EventRecord {
	rec.GatewayID = s.gatewayID
	rec.NodeEpoch = s.nodeEpoch
	rec.SequenceNo = seq
	if rec.EventID == "" {
		rec.EventID = s.seqPrefix + strconv.FormatInt(seq, 10)
	}
	if rec.OccurredAt.IsZero() {
		rec.OccurredAt = time.Now().UTC()
	}
	return rec
}

// Append assigns a monotonic sequence number and durably persists the record to the spool.
// Critical records are written, flushed, and synchronized to stable storage via group commit
// before Append returns nil; any write, flush, sync, rollback, or capacity failure is propagated.
// Non-critical records (e.g. 429 rejections) are buffered in memory without blocking on disk fsync.
func (s *Spool) Append(rec EventRecord) error {
	var stackBuf [512]byte

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrSpoolClosed
	}
	if s.unhealthy.Load() {
		err := fmt.Errorf("%w: %v", ErrSpoolUnhealthy, s.unhealthyErr)
		s.mu.Unlock()
		return err
	}

	if !rec.Critical && s.maxBytes >= 1024*1024 && s.pendingBytes+s.queuedBytes >= s.maxBytes/4 {
		s.droppedNonCrit++
		s.mu.Unlock()
		return nil
	}

	preview := s.prepareRecordLocked(rec, s.nextSeq)
	lineBytes, serErr := appendEventJSON(stackBuf[:0], &preview)
	if serErr != nil {
		s.mu.Unlock()
		return serErr
	}
	lineLen := int64(len(lineBytes))

	if s.pendingBytes+s.uncompactedAckedBytes+s.queuedBytes+lineLen > s.maxBytes {
		if !rec.Critical {
			s.droppedNonCrit++
			s.mu.Unlock()
			return nil
		}
		if s.filePath == "" {
			if err := s.shedNonCriticalInMemoryLocked(lineLen); err != nil {
				s.mu.Unlock()
				return fmt.Errorf("shed non-critical spool entries: %w", err)
			}
			if s.pendingBytes+s.queuedBytes+lineLen > s.maxBytes {
				if s.failClosedOnFull {
					s.mu.Unlock()
					return ErrSpoolFull
				}
				evicted, evErr := s.evictOldestNonInFlightInMemoryLocked()
				if evErr != nil {
					s.mu.Unlock()
					return fmt.Errorf("evict oldest spool record: %w", evErr)
				}
				if !evicted {
					s.mu.Unlock()
					return ErrSpoolFull
				}
			}
		} else {
			s.mu.Unlock()
			return s.appendSlowWithReclaim(rec)
		}
	}

	s.nextSeq++
	if s.filePath == "" || !preview.Critical {
		s.pending = append(s.pending, pendingEntry{rec: preview, byteSize: lineLen})
		s.pendingBytes += lineLen
		s.pendingCount.Store(int64(len(s.pending)))
		if s.filePath != "" && !preview.Critical {
			s.nonCritPendingBuf.Write(lineBytes)
			s.unsyncedNonCritBytes += lineLen
		}
		s.mu.Unlock()
		return nil
	}

	batch, isLeader := s.enqueueBatchLocked(preview, lineBytes, lineLen)
	s.mu.Unlock()

	if !isLeader {
		<-batch.done
		return batch.err
	}
	return s.flushCommitBatchAsLeader(batch)
}

func (s *Spool) appendSlowWithReclaim(rec EventRecord) error {
	var stackBuf [512]byte

	s.ckptMu.Lock()
	defer s.ckptMu.Unlock()
	s.ioMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.ioMu.Unlock()
		return ErrSpoolClosed
	}
	if s.unhealthy.Load() {
		err := fmt.Errorf("%w: %v", ErrSpoolUnhealthy, s.unhealthyErr)
		s.mu.Unlock()
		s.ioMu.Unlock()
		return err
	}

	if s.uncompactedAckedBytes > 0 {
		kept := make([]pendingEntry, len(s.pending))
		copy(kept, s.pending)
		if err := s.persistCheckpointLocked(); err != nil {
			s.mu.Unlock()
			s.ioMu.Unlock()
			return fmt.Errorf("persist spool checkpoint: %w", err)
		}
		newBytes, err := s.rewriteSpoolSliceLocked(kept)
		if err != nil {
			s.mu.Unlock()
			s.ioMu.Unlock()
			return fmt.Errorf("compact usage spool: %w", err)
		}
		s.pendingBytes = newBytes
		s.uncompactedAckedBytes = 0
		s.unsyncedNonCritBytes = 0
		s.nonCritPendingBuf.Reset()
	}

	preview := s.prepareRecordLocked(rec, s.nextSeq)
	lineBytes, serErr := appendEventJSON(stackBuf[:0], &preview)
	if serErr != nil {
		s.mu.Unlock()
		s.ioMu.Unlock()
		return serErr
	}
	lineLen := int64(len(lineBytes))

	if s.pendingBytes+s.queuedBytes+lineLen > s.maxBytes {
		if err := s.shedNonCriticalWithDiskLocked(lineLen); err != nil {
			s.mu.Unlock()
			s.ioMu.Unlock()
			return fmt.Errorf("shed non-critical spool entries: %w", err)
		}
		if s.pendingBytes+s.queuedBytes+lineLen > s.maxBytes {
			if s.failClosedOnFull {
				s.mu.Unlock()
				s.ioMu.Unlock()
				return ErrSpoolFull
			}
			evicted, evErr := s.evictOldestNonInFlightWithDiskLocked()
			if evErr != nil {
				s.mu.Unlock()
				s.ioMu.Unlock()
				return fmt.Errorf("evict oldest spool record: %w", evErr)
			}
			if !evicted {
				s.mu.Unlock()
				s.ioMu.Unlock()
				return ErrSpoolFull
			}
		}
	}

	s.nextSeq++
	if s.activeBatch != nil {
		batch, _ := s.enqueueBatchLocked(preview, lineBytes, lineLen)
		s.mu.Unlock()
		s.ioMu.Unlock()
		<-batch.done
		return batch.err
	}

	batch := &commitBatch{done: make(chan struct{})}
	batch.reqs = append(batch.reqs, pendingEntry{rec: preview, byteSize: lineLen})
	batch.buf.Write(lineBytes)
	batch.totalBytes = lineLen
	batch.syncNeeded = preview.Critical
	s.queuedBytes += lineLen
	s.mu.Unlock()

	err := s.writeAndSyncBatchLocked(batch)
	s.ioMu.Unlock()
	return err
}

func (s *Spool) enqueueBatchLocked(rec EventRecord, lineBytes []byte, lineLen int64) (*commitBatch, bool) {
	isLeader := false
	batch := s.activeBatch
	if batch == nil {
		batch = &commitBatch{done: make(chan struct{})}
		s.activeBatch = batch
		isLeader = true
	}
	batch.reqs = append(batch.reqs, pendingEntry{rec: rec, byteSize: lineLen})
	batch.buf.Write(lineBytes)
	batch.totalBytes += lineLen
	if rec.Critical {
		batch.syncNeeded = true
	}
	s.queuedBytes += lineLen
	return batch, isLeader
}

func (s *Spool) flushCommitBatchAsLeader(expected *commitBatch) error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()

	s.mu.Lock()
	if s.activeBatch != expected {
		s.mu.Unlock()
		<-expected.done
		return expected.err
	}
	s.activeBatch = nil
	if s.closed {
		s.queuedBytes -= expected.totalBytes
		expected.err = ErrSpoolClosed
		close(expected.done)
		s.mu.Unlock()
		return ErrSpoolClosed
	}
	s.mu.Unlock()

	return s.writeAndSyncBatchLocked(expected)
}

func (s *Spool) writeAndSyncBatchLocked(batch *commitBatch) error {
	s.mu.Lock()
	if s.unhealthy.Load() {
		err := fmt.Errorf("%w: %v", ErrSpoolUnhealthy, s.unhealthyErr)
		s.queuedBytes -= batch.totalBytes
		batch.err = err
		close(batch.done)
		s.mu.Unlock()
		return err
	}
	var nonCritLen int
	if n := s.nonCritPendingBuf.Len(); n > 0 {
		nonCritLen = n
		totalLen := n + batch.buf.Len()
		if cap(s.ioScratch) < totalLen {
			s.ioScratch = make([]byte, totalLen)
		}
		copy(s.ioScratch[:n], s.nonCritPendingBuf.Bytes())
		copy(s.ioScratch[n:totalLen], batch.buf.Bytes())
		s.nonCritPendingBuf.Reset()
	}
	s.mu.Unlock()

	restoreNonCrit := func() {
		if nonCritLen > 0 {
			s.mu.Lock()
			if !s.closed {
				s.nonCritPendingBuf.Write(s.ioScratch[:nonCritLen])
			}
			s.mu.Unlock()
		}
	}

	if s.file == nil {
		if err := s.openAppendFileLocked(); err != nil {
			restoreNonCrit()
			s.finishCommitBatch(batch, err)
			return err
		}
	}

	prevSize := s.fileSize
	data := batch.buf.Bytes()
	if nonCritLen > 0 {
		data = s.ioScratch[:nonCritLen+len(data)]
	}
	if err := writeAll(s.file, data); err != nil {
		baseErr := fmt.Errorf("write usage spool: %w", err)
		if rbErr := s.rollbackFailedAppendLocked(prevSize); rbErr != nil {
			combErr := fmt.Errorf("%w: rollback truncate failed: %w", baseErr, rbErr)
			s.markUnhealthy(combErr)
			s.finishCommitBatch(batch, combErr)
			return combErr
		}
		restoreNonCrit()
		s.finishCommitBatch(batch, baseErr)
		return baseErr
	}

	if batch.syncNeeded {
		if err := s.file.Sync(); err != nil {
			baseErr := fmt.Errorf("sync usage spool: %w", err)
			if rbErr := s.rollbackFailedAppendLocked(prevSize); rbErr != nil {
				combErr := fmt.Errorf("%w: rollback truncate failed: %w", baseErr, rbErr)
				s.markUnhealthy(combErr)
				s.finishCommitBatch(batch, combErr)
				return combErr
			}
			restoreNonCrit()
			s.finishCommitBatch(batch, baseErr)
			return baseErr
		}
	}

	s.fileSize = prevSize + int64(len(data))

	s.mu.Lock()
	s.queuedBytes -= batch.totalBytes
	s.pending = append(s.pending, batch.reqs...)
	s.pendingBytes += batch.totalBytes
	s.pendingCount.Store(int64(len(s.pending)))
	if batch.syncNeeded {
		s.unsyncedNonCritBytes = 0
		s.lastSyncAt = time.Now()
	} else {
		s.unsyncedNonCritBytes += int64(len(data))
	}
	batch.err = nil
	close(batch.done)
	s.mu.Unlock()
	return nil
}

func (s *Spool) rollbackFailedAppendLocked(prevSize int64) error {
	if s.file == nil {
		return nil
	}
	truncErr := s.file.Truncate(prevSize)
	if truncErr == nil {
		s.fileSize = prevSize
	}
	return truncErr
}

func (s *Spool) finishCommitBatch(batch *commitBatch, err error) {
	s.mu.Lock()
	s.queuedBytes -= batch.totalBytes
	batch.err = err
	close(batch.done)
	s.mu.Unlock()
}

func writeAll(f spoolFile, data []byte) error {
	for len(data) > 0 {
		n, err := f.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

const hexDigits = "0123456789abcdef"

func appendJSONString(b []byte, s string) []byte {
	b = append(b, '"')
	start := 0
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			if htmlSafeNoEscape(c) {
				i++
				continue
			}
			if start < i {
				b = append(b, s[start:i]...)
			}
			switch c {
			case '\\', '"':
				b = append(b, '\\', c)
			case '\b':
				b = append(b, `\b`...)
			case '\f':
				b = append(b, `\f`...)
			case '\n':
				b = append(b, `\n`...)
			case '\r':
				b = append(b, `\r`...)
			case '\t':
				b = append(b, `\t`...)
			default:
				// Encode all other control characters (< 0x20) and HTML-sensitive chars (<, >, &)
				// using RFC 8259 \u00XX escapes matching Go's encoding/json.
				b = append(b, `\u00`...)
				b = append(b, hexDigits[c>>4], hexDigits[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			if start < i {
				b = append(b, s[start:i]...)
			}
			b = append(b, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			if start < i {
				b = append(b, s[start:i]...)
			}
			b = append(b, `\u202`...)
			b = append(b, hexDigits[r&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		b = append(b, s[start:]...)
	}
	b = append(b, '"')
	return b
}

func htmlSafeNoEscape(c byte) bool {
	return c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&'
}

func appendEventJSON(b []byte, rec *EventRecord) ([]byte, error) {
	if y := rec.OccurredAt.Year(); y < 0 || y >= 10000 {
		return nil, fmt.Errorf("invalid event occurredAt year %d: outside [0,9999]", y)
	}
	b = append(b, `{"eventId":`...)
	b = appendJSONString(b, rec.EventID)
	b = append(b, `,"gatewayId":`...)
	b = appendJSONString(b, rec.GatewayID)
	b = append(b, `,"nodeEpoch":`...)
	b = strconv.AppendInt(b, rec.NodeEpoch, 10)
	b = append(b, `,"sequenceNo":`...)
	b = strconv.AppendInt(b, rec.SequenceNo, 10)
	b = append(b, `,"tenantId":`...)
	b = appendJSONString(b, rec.TenantID)
	b = append(b, `,"routeId":`...)
	b = appendJSONString(b, rec.RouteID)
	b = append(b, `,"policyId":`...)
	b = appendJSONString(b, rec.PolicyID)
	b = append(b, `,"leaseId":`...)
	b = appendJSONString(b, rec.LeaseID)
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
	b = appendJSONString(b, rec.TraceID)
	b = append(b, `,"requestId":`...)
	b = appendJSONString(b, rec.RequestID)
	b = append(b, "}\n"...)
	return b, nil
}

func (s *Spool) shedNonCriticalInMemoryLocked(needed int64) error {
	kept, newBytes, dropped := s.computeShedSliceLocked(needed)
	if dropped > 0 {
		s.pending = kept
		s.pendingCount.Store(int64(len(kept)))
		s.pendingBytes = newBytes
		s.droppedNonCrit += dropped
	}
	return nil
}

func (s *Spool) shedNonCriticalWithDiskLocked(needed int64) error {
	kept, _, dropped := s.computeShedSliceLocked(needed)
	if dropped == 0 {
		return nil
	}
	newBytes, err := s.rewriteSpoolSliceLocked(kept)
	if err != nil {
		return err
	}
	s.pending = kept
	s.pendingCount.Store(int64(len(kept)))
	s.pendingBytes = newBytes
	s.uncompactedAckedBytes = 0
	s.unsyncedNonCritBytes = 0
	s.nonCritPendingBuf.Reset()
	s.droppedNonCrit += dropped
	return nil
}

func (s *Spool) computeShedSliceLocked(needed int64) ([]pendingEntry, int64, int64) {
	target := needed
	if minBatch := s.maxBytes / 8; minBatch > target {
		target = minBatch
	}
	kept := make([]pendingEntry, 0, len(s.pending))
	freed := int64(0)
	dropped := int64(0)
	keptBytes := int64(0)
	for _, item := range s.pending {
		// Never evict an event currently in flight over gRPC!
		if !item.rec.Critical && !s.inFlight[item.rec.EventID] && freed < target {
			freed += item.byteSize
			dropped++
			continue
		}
		kept = append(kept, item)
		keptBytes += item.byteSize
	}
	return kept, keptBytes, dropped
}

func (s *Spool) evictOldestNonInFlightInMemoryLocked() (bool, error) {
	for idx, item := range s.pending {
		if !s.inFlight[item.rec.EventID] {
			kept := make([]pendingEntry, 0, len(s.pending)-1)
			kept = append(kept, s.pending[:idx]...)
			kept = append(kept, s.pending[idx+1:]...)
			s.pending = kept
			s.pendingCount.Store(int64(len(kept)))
			s.pendingBytes -= item.byteSize
			if s.pendingBytes < 0 {
				s.pendingBytes = 0
			}
			return true, nil
		}
	}
	return false, nil
}

func (s *Spool) evictOldestNonInFlightWithDiskLocked() (bool, error) {
	for idx, item := range s.pending {
		if !s.inFlight[item.rec.EventID] {
			kept := make([]pendingEntry, 0, len(s.pending)-1)
			kept = append(kept, s.pending[:idx]...)
			kept = append(kept, s.pending[idx+1:]...)
			newBytes, err := s.rewriteSpoolSliceLocked(kept)
			if err != nil {
				return false, err
			}
			s.pending = kept
			s.pendingCount.Store(int64(len(kept)))
			s.pendingBytes = newBytes
			s.uncompactedAckedBytes = 0
			s.unsyncedNonCritBytes = 0
			s.nonCritPendingBuf.Reset()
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
	for _, entry := range s.pending {
		if s.inFlight[entry.rec.EventID] {
			continue
		}
		if until, delayed := s.retryAfter[entry.rec.EventID]; delayed && now.Before(until) {
			continue
		}
		s.inFlight[entry.rec.EventID] = true
		out = append(out, entry.rec)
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
		s.mu.Unlock()
		return nil
	}
	nextSeq := s.nextSeq
	s.mu.Unlock()

	// Persist monotonic sequence checkpoint outside ioMu so critical Append fsyncs are never
	// stalled behind checkpoint syncs on a separate file.
	s.ckptMu.Lock()
	if err := s.persistCheckpointForSeqLocked(nextSeq); err != nil {
		s.ckptMu.Unlock()
		return fmt.Errorf("persist spool checkpoint: %w", err)
	}

	compactThreshold := int64(4 * 1024 * 1024)
	if quarter := s.maxBytes / 4; quarter > 0 && quarter < compactThreshold {
		compactThreshold = quarter
	}

	s.mu.Lock()
	kept, ackedBytes, keptBytes := filterConfirmedEntries(s.pending, confirmed)
	needCompact := s.filePath != "" && (s.uncompactedAckedBytes+ackedBytes >= compactThreshold)
	if !needCompact {
		s.uncompactedAckedBytes += ackedBytes
		s.pending = kept
		s.pendingBytes = keptBytes
		s.pendingCount.Store(int64(len(kept)))
		for id := range confirmed {
			delete(s.retryAfter, id)
			delete(s.retryAttempts, id)
		}
		s.mu.Unlock()
		s.ckptMu.Unlock()
		return nil
	}
	s.mu.Unlock()

	// Compaction threshold reached: acquire ioMu -> mu in canonical lock order.
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	defer s.ckptMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.unhealthy.Load() {
		return fmt.Errorf("%w: %v", ErrSpoolUnhealthy, s.unhealthyErr)
	}
	kept, ackedBytes, _ = filterConfirmedEntries(s.pending, confirmed)
	s.uncompactedAckedBytes += ackedBytes
	newBytes, err := s.rewriteSpoolSliceLocked(kept)
	if err != nil {
		return fmt.Errorf("compact usage spool: %w", err)
	}
	s.pendingBytes = newBytes
	s.uncompactedAckedBytes = 0
	s.unsyncedNonCritBytes = 0
	s.nonCritPendingBuf.Reset()
	s.pending = kept
	s.pendingCount.Store(int64(len(kept)))
	for id := range confirmed {
		delete(s.retryAfter, id)
		delete(s.retryAttempts, id)
	}
	return nil
}

func filterConfirmedEntries(entries []pendingEntry, confirmed map[string]struct{}) ([]pendingEntry, int64, int64) {
	kept := make([]pendingEntry, 0, len(entries))
	var ackedBytes, keptBytes int64
	for _, entry := range entries {
		if _, remove := confirmed[entry.rec.EventID]; remove {
			ackedBytes += entry.byteSize
			continue
		}
		kept = append(kept, entry)
		keptBytes += entry.byteSize
	}
	return kept, ackedBytes, keptBytes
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
	return float64(s.pendingBytes+s.queuedBytes) / float64(s.maxBytes)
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
	return s.persistCheckpointForSeqLocked(s.nextSeq)
}

func (s *Spool) persistCheckpointForSeqLocked(nextSeq int64) error {
	if s.checkpointPath == "" {
		return nil
	}
	raw, err := json.Marshal(spoolCheckpoint{
		NodeEpoch:    s.nodeEpoch,
		NextSequence: nextSeq,
	})
	if err != nil {
		return err
	}
	return s.hooks.writeFileAtomic(s.checkpointPath, raw)
}

func (s *Spool) rewriteSpoolSliceLocked(records []pendingEntry) (int64, error) {
	var total int64
	buf := make([]byte, 0, len(records)*256)
	for _, entry := range records {
		before := len(buf)
		var err error
		buf, err = appendEventJSON(buf, &entry.rec)
		if err != nil {
			return 0, err
		}
		total += int64(len(buf) - before)
	}
	if s.filePath == "" {
		return total, nil
	}
	if err := s.closeAppendFileLocked(); err != nil {
		s.markUnhealthy(fmt.Errorf("close spool before compaction: %w", err))
		return 0, err
	}
	if err := s.hooks.writeFileAtomic(s.filePath, buf); err != nil {
		if openErr := s.openAppendFileLocked(); openErr != nil {
			combErr := fmt.Errorf("%w: reopen spool failed: %w", err, openErr)
			s.markUnhealthy(combErr)
			return 0, combErr
		}
		return 0, err
	}
	if err := s.openAppendFileLocked(); err != nil {
		s.markUnhealthy(fmt.Errorf("reopen compacted spool: %w", err))
		return 0, err
	}
	s.fileSize = total
	s.unsyncedNonCritBytes = 0
	s.lastSyncAt = time.Now()
	return total, nil
}

func writeFileAtomic(targetPath string, data []byte) error {
	tmpPath := targetPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	if err := writeAll(f, data); err != nil {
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
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return err
	}
	return syncParentDir(targetPath)
}

func syncParentDir(targetPath string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := os.Open(filepath.Dir(targetPath))
	if err != nil {
		return err
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// BatchSender sends a batch of usage events to Arbiter.
type BatchSender interface {
	ReportUsageBatch(ctx context.Context, req *sentinelv1.ReportUsageBatchRequest) (*sentinelv1.ReportUsageBatchResponse, error)
}

// Reporter drains the durable spool asynchronously to Arbiter with exponential backoff.
// Network batch delivery is strictly decoupled from synchronous disk persistence.
type Reporter struct {
	flushMu       sync.Mutex
	spool         *Spool
	sender        BatchSender
	gatewayID     string
	nodeEpoch     int64
	batchSize     int
	flushInterval time.Duration
	wakeCh        chan struct{}

	stateMu     sync.Mutex
	started     bool
	doneCh      chan struct{}
	lastSyncErr error
	shutdownErr error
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

// Healthy reports whether the underlying usage spool storage is healthy.
func (r *Reporter) Healthy() bool {
	return r.spool == nil || r.spool.Healthy()
}

// LastSyncError returns the most recent background non-critical disk synchronization error, if any.
func (r *Reporter) LastSyncError() error {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	return r.lastSyncErr
}

// Run flushes batches periodically until ctx is cancelled, while an independent goroutine
// periodically syncs dirty non-critical writes without being blocked by network RPCs.
// On cancellation, Run performs a final sync and flush attempt.
func (r *Reporter) Run(ctx context.Context) {
	doneCh := make(chan struct{})
	r.stateMu.Lock()
	r.started = true
	r.doneCh = doneCh
	r.shutdownErr = nil
	r.stateMu.Unlock()
	defer close(doneCh)

	// Separate disk sync goroutine for non-critical writes so blocked/slow network RPCs
	// never stall disk synchronization.
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		syncTicker := time.NewTicker(50 * time.Millisecond)
		defer syncTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				if err := r.spool.SyncIfDirty(true); err != nil {
					r.stateMu.Lock()
					r.lastSyncErr = err
					r.stateMu.Unlock()
				}
				return
			case <-syncTicker.C:
				if err := r.spool.SyncIfDirty(false); err != nil {
					r.stateMu.Lock()
					r.lastSyncErr = err
					r.stateMu.Unlock()
				}
			}
		}
	}()

	ticker := time.NewTicker(r.flushInterval)
	defer ticker.Stop()

	backoff := 200 * time.Millisecond
	for {
		select {
		case <-ctx.Done():
			<-syncDone
			flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			flushErr := r.FlushOnce(flushCtx)
			cancel()
			r.stateMu.Lock()
			if flushErr != nil {
				r.shutdownErr = flushErr
			} else if r.lastSyncErr != nil {
				r.shutdownErr = r.lastSyncErr
			}
			r.stateMu.Unlock()
			return
		case <-r.wakeCh:
		case <-ticker.C:
		}

		if err := r.FlushOnce(ctx); err != nil {
			select {
			case <-ctx.Done():
				<-syncDone
				flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				flushErr := r.FlushOnce(flushCtx)
				cancel()
				r.stateMu.Lock()
				if flushErr != nil {
					r.shutdownErr = flushErr
				} else if r.lastSyncErr != nil {
					r.shutdownErr = r.lastSyncErr
				}
				r.stateMu.Unlock()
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

// WaitFlush waits for a started Run loop to finish its final sync and flush, returning any
// terminal flush or sync error. If Run was never started, it performs a direct flush.
func (r *Reporter) WaitFlush(ctx context.Context) error {
	r.stateMu.Lock()
	started := r.started
	doneCh := r.doneCh
	r.stateMu.Unlock()

	if !started {
		if err := r.spool.SyncIfDirty(true); err != nil {
			return err
		}
		return r.FlushOnce(ctx)
	}

	select {
	case <-doneCh:
		r.stateMu.Lock()
		err := r.shutdownErr
		r.stateMu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// FlushOnce drains buffered batches sequentially with event-ID acknowledgement validation.
func (r *Reporter) FlushOnce(ctx context.Context) error {
	if r.sender == nil {
		return nil
	}
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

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
