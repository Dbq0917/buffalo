package worker

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	queueFileName   = "queue.jsonl"
	lockFileName    = "queue.lock"
	jobLockDirName  = "job-locks"
	corruptFileName = "corrupt.jsonl"
	compactTmpName  = "queue.jsonl.tmp"

	recordKindJob   = "job"
	recordKindBatch = "batch"
)

// Durable job states. Each state change is appended to the queue log so the
// whole line survives a process restart.
const (
	// StatusPending is waiting to be claimed by a worker.
	StatusPending = "pending"
	// StatusRunning has been claimed and its handler is executing.
	StatusRunning = "running"
	// StatusSucceeded finished without an error.
	StatusSucceeded = "succeeded"
	// StatusFailed failed and is scheduled for an automatic retry.
	StatusFailed = "failed"
	// StatusDead exhausted its retry budget and needs an explicit retry.
	StatusDead = "dead"
)

// Sentinel errors returned by the durable worker and store.
var (
	ErrJobNotFound   = errors.New("worker: job not found")
	ErrBatchNotFound = errors.New("worker: batch not found")
	ErrBatchConflict = errors.New("worker: batch id was already used with a different definition")
	ErrWorkerStopped = errors.New("worker: durable worker is stopped")
	ErrNotStarted    = errors.New("worker: durable worker is not started")
)

// JobRecord is the durable state of a single job. The original Job value is
// embedded so handlers keep receiving exactly the Args they were enqueued with.
type JobRecord struct {
	ID          string     `json:"id"`
	BatchID     string     `json:"batch_id,omitempty"`
	Job         Job        `json:"job"`
	Status      string     `json:"status"`
	Attempts    int        `json:"attempts"`
	LastError   string     `json:"last_error,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	RunAt       time.Time  `json:"run_at,omitempty"`
	NextRetryAt *time.Time `json:"next_retry_at,omitempty"`
	Owner       string     `json:"owner,omitempty"`
}

// BatchRecord is the durable anchor for one submitted batch. The batch ID is
// the idempotency key that makes repeated clicks/submissions coalesce.
type BatchRecord struct {
	ID          string    `json:"id"`
	Handler     string    `json:"handler"`
	Total       int       `json:"total"`
	Fingerprint string    `json:"fingerprint"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type queueRecord struct {
	Seq   uint64       `json:"seq"`
	Time  time.Time    `json:"time"`
	Kind  string       `json:"kind"`
	Job   *JobRecord   `json:"job,omitempty"`
	Batch *BatchRecord `json:"batch,omitempty"`
}

type replayState struct {
	jobs     map[string]*JobRecord
	batches  map[string]*BatchRecord
	pending  []*queueRecord
	maxSeq   uint64
	validCnt int
}

func newReplayState() *replayState {
	return &replayState{
		jobs:    map[string]*JobRecord{},
		batches: map[string]*BatchRecord{},
	}
}

// emit records a state change. The record is applied to the in-transaction
// state immediately and queued for append when the transaction commits.
func (st *replayState) emit(rec *queueRecord) {
	st.maxSeq++
	rec.Seq = st.maxSeq
	if rec.Time.IsZero() {
		rec.Time = time.Now()
	}
	switch rec.Kind {
	case recordKindJob:
		st.jobs[rec.Job.ID] = rec.Job
	case recordKindBatch:
		st.batches[rec.Batch.ID] = rec.Batch
	}
	st.validCnt++
	st.pending = append(st.pending, rec)
}

func (st *replayState) emitJob(job *JobRecord) {
	st.emit(&queueRecord{Kind: recordKindJob, Job: job})
}

func (st *replayState) emitBatch(batch *BatchRecord) {
	st.emit(&queueRecord{Kind: recordKindBatch, Batch: batch})
}

// CorruptLine describes one queue line that could not be replayed.
type CorruptLine struct {
	LineNumber int    `json:"line_number"`
	Reason     string `json:"reason"`
	Raw        string `json:"raw,omitempty"`
}

// Stats is the observable progress of the whole queue. "Remaining" is the
// number of jobs that have not succeeded yet and is what an admin page shows
// as "还剩多少".
type Stats struct {
	Total        int `json:"total"`
	Succeeded    int `json:"succeeded"`
	Pending      int `json:"pending"`
	Running      int `json:"running"`
	Retrying     int `json:"retrying"`
	Dead         int `json:"dead"`
	Failed       int `json:"failed"`
	Remaining    int `json:"remaining"`
	Batches      int `json:"batches"`
	CorruptLines int `json:"corrupt_lines"`
}

// BatchProgress is the progress snapshot of one batch.
type BatchProgress struct {
	ID        string    `json:"id"`
	Handler   string    `json:"handler"`
	Total     int       `json:"total"`
	JobCount  int       `json:"job_count"`
	Succeeded int       `json:"succeeded"`
	Pending   int       `json:"pending"`
	Running   int       `json:"running"`
	Retrying  int       `json:"retrying"`
	Dead      int       `json:"dead"`
	Failed    int       `json:"failed"`
	Remaining int       `json:"remaining"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Snapshot is a point-in-time view of the store.
type Snapshot struct {
	Stats   Stats
	Batches []*BatchRecord
	Jobs    []*JobRecord
	Corrupt []CorruptLine
}

// Store is a file-backed queue. All mutations go through transactions that
// hold an advisory flock on queue.lock, so several processes (and several
// worker instances in one process) share one consistent task store.
type Store struct {
	dir         string
	logPath     string
	lockPath    string
	jobLockDir  string
	corruptPath string
	compactTmp  string

	mu       sync.Mutex
	lockFile *os.File

	compactThreshold int
}

// OpenStore opens (and if needed creates) the durable store directory.
func OpenStore(dir string) (*Store, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("worker: durable store directory is required")
	}
	if err := os.MkdirAll(filepath.Join(dir, jobLockDirName), 0o755); err != nil {
		return nil, fmt.Errorf("worker: create store directory: %w", err)
	}
	lockFile, err := os.OpenFile(filepath.Join(dir, lockFileName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("worker: open queue lock: %w", err)
	}
	return &Store{
		dir:         dir,
		logPath:     filepath.Join(dir, queueFileName),
		lockPath:    filepath.Join(dir, lockFileName),
		jobLockDir:  filepath.Join(dir, jobLockDirName),
		corruptPath: filepath.Join(dir, corruptFileName),
		compactTmp:  filepath.Join(dir, compactTmpName),
		lockFile:    lockFile,
	}, nil
}

// Dir returns the store directory.
func (s *Store) Dir() string { return s.dir }

// Close releases the store lock handle.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lockFile != nil {
		err := s.lockFile.Close()
		s.lockFile = nil
		return err
	}
	return nil
}

// loadLocked replays every line of the JSONL log. A line that is torn, not
// valid JSON, or missing required fields is isolated as a corrupt record and
// skipped: one bad record never prevents the rest of the batch from loading.
// The caller must hold s.mu and the queue flock.
func (s *Store) loadLocked() (*replayState, []CorruptLine, error) {
	st := newReplayState()
	corrupt := []CorruptLine{}

	file, err := os.Open(s.logPath)
	if errors.Is(err, os.ErrNotExist) {
		return st, corrupt, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("worker: open queue log: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReaderSize(file, 128*1024)
	lineNumber := 0
	for {
		raw, readErr := reader.ReadBytes('\n')
		if len(raw) > 0 {
			lineNumber++
			line := strings.TrimRight(string(raw), "\r\n")
			if strings.TrimSpace(line) != "" {
				var rec queueRecord
				if jsonErr := json.Unmarshal([]byte(line), &rec); jsonErr != nil {
					corrupt = append(corrupt, CorruptLine{
						LineNumber: lineNumber,
						Reason:     "invalid JSON: " + jsonErr.Error(),
						Raw:        truncateForDiagnostic(line),
					})
					s.quarantineLine(line)
				} else if reason := rec.invalidReason(); reason != "" {
					corrupt = append(corrupt, CorruptLine{
						LineNumber: lineNumber,
						Reason:     reason,
						Raw:        truncateForDiagnostic(line),
					})
					s.quarantineLine(line)
				} else {
					if rec.Seq > st.maxSeq {
						st.maxSeq = rec.Seq
					}
					rec.apply(st)
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return nil, nil, fmt.Errorf("worker: read queue log: %w", readErr)
		}
	}
	return st, corrupt, nil
}

func (r *queueRecord) invalidReason() string {
	switch r.Kind {
	case recordKindJob:
		if r.Job == nil || r.Job.ID == "" {
			return "job record is missing id"
		}
		if r.Job.Job.Handler == "" {
			return "job record is missing handler"
		}
	case recordKindBatch:
		if r.Batch == nil || r.Batch.ID == "" {
			return "batch record is missing id"
		}
	default:
		return fmt.Sprintf("unknown record kind %q", r.Kind)
	}
	return ""
}

func (r *queueRecord) apply(st *replayState) {
	switch r.Kind {
	case recordKindJob:
		st.jobs[r.Job.ID] = r.Job
		st.validCnt++
	case recordKindBatch:
		st.batches[r.Batch.ID] = r.Batch
		st.validCnt++
	}
}

func (s *Store) quarantineLine(line string) {
	file, err := os.OpenFile(s.corruptPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer file.Close()
	_, _ = file.WriteString(line + "\n")
	_ = file.Sync()
}

func truncateForDiagnostic(line string) string {
	const max = 512
	if len(line) <= max {
		return line
	}
	return line[:max] + "...(truncated)"
}

// txn runs fn against a fresh replay of the log while holding the cross-process
// lock. Records emitted by fn are appended and fsynced before txn returns.
func (s *Store) txn(fn func(st *replayState) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lockFile == nil {
		return ErrWorkerStopped
	}
	if err := lockExclusive(s.lockFile.Fd()); err != nil {
		return fmt.Errorf("worker: acquire queue lock: %w", err)
	}
	defer func() { _ = unlockExclusive(s.lockFile.Fd()) }()

	st, _, err := s.loadLocked()
	if err != nil {
		return err
	}
	if err := fn(st); err != nil {
		return err
	}
	if len(st.pending) > 0 {
		if err := s.appendRecordsLocked(st.pending); err != nil {
			return err
		}
		if s.compactThreshold > 0 && st.validCnt >= s.compactThreshold {
			// Compaction is only a space optimization: the records above are
			// already appended and fsynced, so a compaction failure must not
			// fail the transaction. The next transaction retries the rewrite.
			_ = s.compactLocked(st)
		}
	}
	return nil
}

func (s *Store) setCompactThreshold(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.compactThreshold = n
}

func (s *Store) appendRecordsLocked(records []*queueRecord) error {
	file, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("worker: append queue log: %w", err)
	}
	defer file.Close()
	for _, rec := range records {
		data, marshalErr := json.Marshal(rec)
		if marshalErr != nil {
			return fmt.Errorf("worker: encode queue record: %w", marshalErr)
		}
		if _, writeErr := file.Write(append(data, '\n')); writeErr != nil {
			return fmt.Errorf("worker: write queue record: %w", writeErr)
		}
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("worker: fsync queue log: %w", err)
	}
	return nil
}

// compactLocked rewrites the log with the latest state of every job and batch.
// The rewrite goes to a temp file, is fsynced, and atomically renamed over the
// log, so a crash mid-compaction never leaves a half-written queue.
func (s *Store) compactLocked(st *replayState) error {
	records := make([]*queueRecord, 0, len(st.jobs)+len(st.batches))

	batchIDs := make([]string, 0, len(st.batches))
	for id := range st.batches {
		batchIDs = append(batchIDs, id)
	}
	sort.Strings(batchIDs)
	for _, id := range batchIDs {
		records = append(records, &queueRecord{Kind: recordKindBatch, Batch: st.batches[id]})
	}

	jobIDs := make([]string, 0, len(st.jobs))
	for id := range st.jobs {
		jobIDs = append(jobIDs, id)
	}
	sort.Strings(jobIDs)
	for _, id := range jobIDs {
		records = append(records, &queueRecord{Kind: recordKindJob, Job: st.jobs[id]})
	}

	tmp, err := os.OpenFile(s.compactTmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	writeFailed := false
	for _, rec := range records {
		data, marshalErr := json.Marshal(rec)
		if marshalErr != nil {
			_ = tmp.Close()
			return marshalErr
		}
		if _, writeErr := tmp.Write(append(data, '\n')); writeErr != nil {
			writeFailed = true
			break
		}
	}
	if !writeFailed {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if writeFailed {
		_ = os.Remove(s.compactTmp)
		return errors.New("short write while compacting queue log")
	}
	if err := os.Rename(s.compactTmp, s.logPath); err != nil {
		return err
	}
	if dirFile, dirErr := os.Open(s.dir); dirErr == nil {
		_ = dirFile.Sync()
		_ = dirFile.Close()
	}
	return nil
}

// jobLockFileName maps a job id to a stable lock file name. Hashing keeps the
// path safe for arbitrary (including user-provided) batch identifiers.
func jobLockFileName(jobID string) string {
	sum := sha256.Sum256([]byte(jobID))
	return hex.EncodeToString(sum[:]) + ".lock"
}

// jobLease is a held per-job execution lock. The kernel releases the flock if
// the owning process is killed, which is what makes crash recovery possible.
type jobLease struct {
	file *os.File
}

func (l *jobLease) release() {
	if l == nil || l.file == nil {
		return
	}
	_ = unlockExclusive(l.file.Fd())
	_ = l.file.Close()
	l.file = nil
}

func (s *Store) acquireJobLock(jobID string) (*jobLease, bool, error) {
	path := filepath.Join(s.jobLockDir, jobLockFileName(jobID))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, false, fmt.Errorf("worker: open job lock: %w", err)
	}
	locked, err := tryLockExclusive(file.Fd())
	if err != nil {
		_ = file.Close()
		return nil, false, err
	}
	if !locked {
		_ = file.Close()
		return nil, false, nil
	}
	return &jobLease{file: file}, true, nil
}

// Claim is a job claimed for execution together with the lock protecting it.
type Claim struct {
	Job   *JobRecord
	lease *jobLease
}

// Release releases the execution lock after the handler has finished.
func (c *Claim) Release() {
	if c != nil {
		c.lease.release()
	}
}

func cloneJobRecord(job *JobRecord) *JobRecord {
	clone := *job
	if job.Job.Args != nil {
		clone.Job.Args = make(Args, len(job.Job.Args))
		for key, value := range job.Job.Args {
			clone.Job.Args[key] = value
		}
	}
	if job.NextRetryAt != nil {
		t := *job.NextRetryAt
		clone.NextRetryAt = &t
	}
	return &clone
}

// claimableIDs returns candidate job ids in FIFO order (oldest creation first).
func claimableIDs(st *replayState, maxAttempts int, now time.Time) []string {
	ids := make([]string, 0, len(st.jobs))
	for id, job := range st.jobs {
		if job.claimable(maxAttempts, now) {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool {
		a, b := st.jobs[ids[i]], st.jobs[ids[j]]
		if a.CreatedAt.Equal(b.CreatedAt) {
			return a.ID < b.ID
		}
		return a.CreatedAt.Before(b.CreatedAt)
	})
	return ids
}

func (j *JobRecord) claimable(maxAttempts int, now time.Time) bool {
	if !j.RunAt.IsZero() && now.Before(j.RunAt) {
		return false
	}
	switch j.Status {
	case StatusPending:
		return true
	case StatusFailed:
		if j.NextRetryAt == nil || now.Before(*j.NextRetryAt) {
			return false
		}
		return maxAttempts <= 0 || j.Attempts < maxAttempts
	default:
		return false
	}
}

// ClaimNext atomically claims one due job. The claim is persisted (status
// running) and the per-job lock is held until Release, so a crashed executor
// is detected by RecoverInterrupted while a live executor is never touched.
func (s *Store) ClaimNext(owner string, maxAttempts int, now time.Time) (*Claim, error) {
	var claim *Claim
	var leased *jobLease
	err := s.txn(func(st *replayState) error {
		for _, id := range claimableIDs(st, maxAttempts, now) {
			job := st.jobs[id]
			lease, locked, lockErr := s.acquireJobLock(id)
			if lockErr != nil {
				return lockErr
			}
			if !locked {
				// Another live executor holds this job's lock.
				continue
			}
			leased = lease
			job.Status = StatusRunning
			job.Owner = owner
			job.Attempts++
			job.LastError = ""
			job.NextRetryAt = nil
			job.UpdatedAt = now
			st.emitJob(job)
			claim = &Claim{Job: cloneJobRecord(job), lease: lease}
			return nil
		}
		return nil
	})
	if err != nil {
		if leased != nil {
			leased.release()
		}
		return nil, err
	}
	return claim, nil
}

// RecoverInterrupted requeues running jobs whose execution lock is free, which
// means their previous executor process exited (including being killed). Jobs
// still locked by a live process are left alone.
func (s *Store) RecoverInterrupted(owner string) (int, error) {
	recovered := 0
	err := s.txn(func(st *replayState) error {
		ids := make([]string, 0, len(st.jobs))
		for id, job := range st.jobs {
			if job.Status == StatusRunning {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		now := time.Now()
		for _, id := range ids {
			job := st.jobs[id]
			lease, locked, lockErr := s.acquireJobLock(id)
			if lockErr != nil {
				return lockErr
			}
			if !locked {
				continue
			}
			lease.release()
			job.Status = StatusPending
			job.Owner = ""
			job.NextRetryAt = nil
			job.UpdatedAt = now
			st.emitJob(job)
			recovered++
		}
		return nil
	})
	return recovered, err
}

// MarkSucceeded persists a successful job completion.
func (s *Store) MarkSucceeded(jobID string) error {
	return s.txn(func(st *replayState) error {
		job := st.jobs[jobID]
		if job == nil {
			return ErrJobNotFound
		}
		job.Status = StatusSucceeded
		job.Owner = ""
		job.LastError = ""
		job.NextRetryAt = nil
		job.UpdatedAt = time.Now()
		st.emitJob(job)
		return nil
	})
}

// MarkFailed persists a handler error and schedules the next attempt with
// exponential backoff. It returns the resulting status.
func (s *Store) MarkFailed(jobID, message string, maxAttempts int, backoffBase time.Duration, now time.Time) (string, error) {
	resultStatus := StatusFailed
	err := s.txn(func(st *replayState) error {
		job := st.jobs[jobID]
		if job == nil {
			return ErrJobNotFound
		}
		job.LastError = message
		job.Owner = ""
		job.UpdatedAt = now
		if maxAttempts > 0 && job.Attempts >= maxAttempts {
			job.Status = StatusDead
			job.NextRetryAt = nil
			resultStatus = StatusDead
		} else {
			delay := backoffForAttempt(job.Attempts, backoffBase)
			next := now.Add(delay)
			job.Status = StatusFailed
			job.NextRetryAt = &next
			resultStatus = StatusFailed
		}
		st.emitJob(job)
		return nil
	})
	return resultStatus, err
}

func backoffForAttempt(attempt int, base time.Duration) time.Duration {
	if base <= 0 {
		base = 25 * time.Millisecond
	}
	delay := base
	for i := 1; i < attempt; i++ {
		delay *= 2
		if delay >= 2*time.Second {
			return 2 * time.Second
		}
	}
	return delay
}

// RequeueJob resets a failed/dead job so it can be tried again immediately.
func (s *Store) RequeueJob(jobID string) error {
	return s.txn(func(st *replayState) error {
		job := st.jobs[jobID]
		if job == nil {
			return ErrJobNotFound
		}
		if job.Status == StatusRunning {
			return fmt.Errorf("worker: job %s is still running", jobID)
		}
		job.Status = StatusPending
		job.Attempts = 0
		job.LastError = ""
		job.NextRetryAt = nil
		job.Owner = ""
		job.UpdatedAt = time.Now()
		st.emitJob(job)
		return nil
	})
}

// RequeueFailed requeues every failed/dead job and returns how many were reset.
func (s *Store) RequeueFailed() (int, error) {
	requeued := 0
	err := s.txn(func(st *replayState) error {
		ids := make([]string, 0, len(st.jobs))
		for id, job := range st.jobs {
			if job.Status == StatusFailed || job.Status == StatusDead {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		now := time.Now()
		for _, id := range ids {
			job := st.jobs[id]
			job.Status = StatusPending
			job.Attempts = 0
			job.LastError = ""
			job.NextRetryAt = nil
			job.Owner = ""
			job.UpdatedAt = now
			st.emitJob(job)
			requeued++
		}
		return nil
	})
	return requeued, err
}

// RequeueBatch requeues the failed/dead jobs of one batch.
func (s *Store) RequeueBatch(batchID string) (int, error) {
	requeued := 0
	err := s.txn(func(st *replayState) error {
		if st.batches[batchID] == nil {
			return ErrBatchNotFound
		}
		now := time.Now()
		for _, job := range st.jobs {
			if job.BatchID != batchID {
				continue
			}
			if job.Status != StatusFailed && job.Status != StatusDead {
				continue
			}
			job.Status = StatusPending
			job.Attempts = 0
			job.LastError = ""
			job.NextRetryAt = nil
			job.Owner = ""
			job.UpdatedAt = now
			st.emitJob(job)
			requeued++
		}
		if batch := st.batches[batchID]; batch != nil {
			batch.UpdatedAt = now
			st.emitBatch(batch)
		}
		return nil
	})
	return requeued, err
}

// Inspect replays the log and returns a point-in-time snapshot.
func (s *Store) Inspect() (*Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lockFile == nil {
		return nil, ErrWorkerStopped
	}
	if err := lockExclusive(s.lockFile.Fd()); err != nil {
		return nil, fmt.Errorf("worker: acquire queue lock: %w", err)
	}
	defer func() { _ = unlockExclusive(s.lockFile.Fd()) }()

	st, corrupt, err := s.loadLocked()
	if err != nil {
		return nil, err
	}
	snap := &Snapshot{Corrupt: corrupt}
	snap.Stats = computeStats(st, len(corrupt))
	snap.Batches = make([]*BatchRecord, 0, len(st.batches))
	for _, batch := range st.batches {
		snap.Batches = append(snap.Batches, batch)
	}
	sort.Slice(snap.Batches, func(i, j int) bool { return snap.Batches[i].ID < snap.Batches[j].ID })
	snap.Jobs = make([]*JobRecord, 0, len(st.jobs))
	for _, job := range st.jobs {
		snap.Jobs = append(snap.Jobs, job)
	}
	sort.Slice(snap.Jobs, func(i, j int) bool { return snap.Jobs[i].ID < snap.Jobs[j].ID })
	return snap, nil
}

func computeStats(st *replayState, corruptCount int) Stats {
	stats := Stats{Batches: len(st.batches), CorruptLines: corruptCount}
	for _, job := range st.jobs {
		stats.Total++
		switch job.Status {
		case StatusSucceeded:
			stats.Succeeded++
		case StatusPending:
			stats.Pending++
		case StatusRunning:
			stats.Running++
		case StatusFailed:
			stats.Retrying++
			stats.Failed++
		case StatusDead:
			stats.Dead++
			stats.Failed++
		}
	}
	stats.Remaining = stats.Total - stats.Succeeded
	return stats
}

// BatchProgressFrom builds the progress view for a batch from replay state.
func batchProgressFrom(batch *BatchRecord, st *replayState) BatchProgress {
	progress := BatchProgress{
		ID:        batch.ID,
		Handler:   batch.Handler,
		Total:     batch.Total,
		CreatedAt: batch.CreatedAt,
		UpdatedAt: batch.UpdatedAt,
		Status:    StatusPending,
	}
	latestUpdate := batch.UpdatedAt
	for _, job := range st.jobs {
		if job.BatchID != batch.ID {
			continue
		}
		progress.JobCount++
		if job.UpdatedAt.After(latestUpdate) {
			latestUpdate = job.UpdatedAt
		}
		switch job.Status {
		case StatusSucceeded:
			progress.Succeeded++
		case StatusPending:
			progress.Pending++
		case StatusRunning:
			progress.Running++
		case StatusFailed:
			progress.Retrying++
			progress.Failed++
		case StatusDead:
			progress.Dead++
			progress.Failed++
		}
	}
	progress.Remaining = progress.Pending + progress.Running + progress.Retrying + progress.Dead
	progress.UpdatedAt = latestUpdate
	switch {
	case progress.JobCount > 0 && progress.Succeeded == progress.JobCount:
		progress.Status = StatusSucceeded
	case progress.Running > 0:
		progress.Status = StatusRunning
	case progress.Pending > 0:
		progress.Status = StatusPending
	case progress.Retrying > 0:
		progress.Status = StatusFailed
	case progress.Failed > 0:
		progress.Status = StatusDead
	case progress.JobCount == 0:
		progress.Status = StatusPending
	default:
		progress.Status = StatusSucceeded
	}
	return progress
}

// HashFingerprint returns a stable fingerprint of a batch definition so that
// reusing a batch id with different recipients/handler is detected.
func HashFingerprint(handler string, items []Args) string {
	type fingerprintPayload struct {
		Handler string `json:"handler"`
		Items   []Args `json:"items"`
	}
	data, err := json.Marshal(fingerprintPayload{Handler: handler, Items: items})
	if err != nil {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%v", handler, items)))
		return hex.EncodeToString(sum[:])
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func batchJobID(batchID string, index int) string {
	return fmt.Sprintf("%s:item-%06d", batchID, index)
}
