package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/gobuffalo/logger/v2"
)

// Compile-time check that Durable implements the Worker interface.
var _ Worker = (*Durable)(nil)

// FileWorker is an alias for Durable, emphasizing the file-backed shared store.
type FileWorker = Durable

// DurableOption configures a Durable worker.
type DurableOption func(*durableConfig)

type durableConfig struct {
	concurrency      int
	maxAttempts      int
	backoffBase      time.Duration
	pollInterval     time.Duration
	compactThreshold int
	logger           SimpleLogger
}

func defaultDurableConfig() durableConfig {
	return durableConfig{
		concurrency:      1,
		maxAttempts:      5,
		backoffBase:      25 * time.Millisecond,
		pollInterval:     20 * time.Millisecond,
		compactThreshold: 2048,
		logger:           logger.Default(),
	}
}

// WithDurableConcurrency sets the number of jobs executed concurrently by one
// worker process. Defaults to 1.
func WithDurableConcurrency(n int) DurableOption {
	return func(c *durableConfig) {
		if n > 0 {
			c.concurrency = n
		}
	}
}

// WithDurableMaxAttempts sets how many times a job is attempted before it is
// marked dead. A value of 0 means unlimited automatic retries. Defaults to 5.
func WithDurableMaxAttempts(n int) DurableOption {
	return func(c *durableConfig) {
		if n >= 0 {
			c.maxAttempts = n
		}
	}
}

// WithDurableRetryBackoff sets the base exponential-backoff delay between
// retries. Defaults to 25ms (doubling per attempt, capped at 2s).
func WithDurableRetryBackoff(d time.Duration) DurableOption {
	return func(c *durableConfig) {
		if d > 0 {
			c.backoffBase = d
		}
	}
}

// WithDurablePollInterval sets how often idle dispatchers check for due jobs.
// Defaults to 20ms.
func WithDurablePollInterval(d time.Duration) DurableOption {
	return func(c *durableConfig) {
		if d > 0 {
			c.pollInterval = d
		}
	}
}

// WithDurableCompactThreshold sets the number of log records that triggers a
// compaction rewrite. 0 disables compaction. Defaults to 2048.
func WithDurableCompactThreshold(n int) DurableOption {
	return func(c *durableConfig) {
		c.compactThreshold = n
	}
}

// WithDurableLogger overrides the logger used by the durable worker.
func WithDurableLogger(l SimpleLogger) DurableOption {
	return func(c *durableConfig) {
		if l != nil {
			c.logger = l
		}
	}
}

// Durable is a file-backed implementation of the Worker interface.
//
// Every enqueued job and every state transition is appended to a JSONL log in
// Dir and fsynced before the job is executed. A cross-process flock guards
// all transactions, and each executing job holds an additional per-job lock
// that the kernel releases when the process dies. Together these give:
//
//   - restart recovery: interrupted jobs are requeued on the next Start;
//   - shared ownership across processes: two processes on the same directory
//     never claim the same job;
//   - corrupt-record isolation: a bad line is skipped and quarantined;
//   - retry: handler errors are retried with exponential backoff and can be
//     retried manually after exhausting the budget;
//   - progress: Stats and BatchProgress expose remaining work.
//
// Use SubmitBatch for the idempotent batch-email line (same batch ID coalesces
// duplicate clicks). Durable can be passed to buffalo.Options{Worker: ...}.
type Durable struct {
	cfg        durableConfig
	store      *Store
	logger     SimpleLogger
	instanceID string

	handlerMu sync.RWMutex
	handlers  map[string]Handler

	lifeMu  sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	started bool

	wg     sync.WaitGroup
	notify chan struct{}
}

// NewDurable opens (or creates) a durable worker rooted at dir, replays the
// queue, isolates corrupt lines, and requeues jobs interrupted by a dead
// previous executor. Processing starts only after Start is called.
func NewDurable(dir string, opts ...DurableOption) (*Durable, error) {
	cfg := defaultDurableConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	store, err := OpenStore(dir)
	if err != nil {
		return nil, err
	}
	store.setCompactThreshold(cfg.compactThreshold)

	w := &Durable{
		cfg:        cfg,
		store:      store,
		logger:     cfg.logger,
		instanceID: newInstanceID(),
		handlers:   map[string]Handler{},
		notify:     make(chan struct{}, 1),
	}

	snapshot, inspectErr := store.Inspect()
	if inspectErr != nil {
		_ = store.Close()
		return nil, inspectErr
	}
	if len(snapshot.Corrupt) > 0 {
		w.logger.Errorf("durable worker found %d unreadable queue line(s); they were skipped and quarantined", len(snapshot.Corrupt))
	}
	recovered, recoverErr := store.RecoverInterrupted(w.instanceID)
	if recoverErr != nil {
		w.logger.Errorf("durable worker recovery failed: %v", recoverErr)
	} else if recovered > 0 {
		w.logger.Infof("durable worker requeued %d job(s) interrupted by a previous process", recovered)
	}
	w.logger.Infof("durable worker opened store %s (jobs=%d, recovered=%d, corrupt_lines=%d)",
		dir, snapshot.Stats.Total, recovered, snapshot.Stats.CorruptLines)
	return w, nil
}

// NewFileWorker is an alias constructor for NewDurable.
func NewFileWorker(dir string, opts ...DurableOption) (*Durable, error) {
	return NewDurable(dir, opts...)
}

func newInstanceID() string {
	host, _ := os.Hostname()
	random := make([]byte, 4)
	_, _ = rand.Read(random)
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(random))
}

func newJobID() string {
	random := make([]byte, 8)
	_, _ = rand.Read(random)
	return "job-" + time.Now().UTC().Format("20060102T150405.000000000") + "-" + hex.EncodeToString(random)
}

// Register maps a handler name to its function, mirroring Simple.Register.
func (w *Durable) Register(name string, h Handler) error {
	if name == "" || h == nil {
		return fmt.Errorf("name or handler cannot be empty/nil")
	}
	w.handlerMu.Lock()
	defer w.handlerMu.Unlock()
	if _, ok := w.handlers[name]; ok {
		return fmt.Errorf("handler already mapped for name %s", name)
	}
	w.handlers[name] = h
	return nil
}

func (w *Durable) handlerFor(name string) (Handler, bool) {
	w.handlerMu.RLock()
	defer w.handlerMu.RUnlock()
	h, ok := w.handlers[name]
	return h, ok
}

// Start launches the dispatcher pool. It is safe to call once; repeated calls
// return nil. The passed context cancels dispatch when the app shuts down.
func (w *Durable) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	w.ctx, w.cancel = context.WithCancel(ctx)
	w.started = true
	w.logger.Info("starting durable background worker")
	for i := 0; i < w.cfg.concurrency; i++ {
		w.wg.Add(1)
		go w.dispatchLoop(w.ctx)
	}
	return nil
}

// Stop cancels dispatch and waits for in-flight handlers to finish. Persisted
// jobs remain on disk and are resumed by a later worker.
func (w *Durable) Stop() error {
	w.lifeMu.Lock()
	if !w.started {
		w.lifeMu.Unlock()
		return nil
	}
	cancel := w.cancel
	w.lifeMu.Unlock()

	w.logger.Info("stopping durable background worker")
	if cancel != nil {
		cancel()
	}
	w.wg.Wait()
	w.logger.Info("durable background worker stopped; queue state remains persisted")
	return nil
}

// Close stops the worker and releases the store file handle.
func (w *Durable) Close() error {
	if err := w.Stop(); err != nil {
		return err
	}
	return w.store.Close()
}

func (w *Durable) runningContext() (context.Context, error) {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if !w.started || w.ctx == nil {
		return nil, ErrNotStarted
	}
	if err := w.ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrWorkerStopped, err)
	}
	return w.ctx, nil
}

func (w *Durable) signal() {
	select {
	case w.notify <- struct{}{}:
	default:
	}
}

// Perform durably enqueues a job and lets the dispatcher run it as soon as
// possible. The worker must have been Started and the handler registered.
func (w *Durable) Perform(job Job) error {
	return w.performAt(job, time.Time{})
}

// PerformAt enqueues a job to run at (or after) t. The schedule is persisted.
func (w *Durable) PerformAt(job Job, t time.Time) error {
	return w.performAt(job, t)
}

// PerformIn enqueues a job to run after d. The schedule is persisted.
func (w *Durable) PerformIn(job Job, d time.Duration) error {
	return w.performAt(job, time.Now().Add(d))
}

func (w *Durable) performAt(job Job, runAt time.Time) error {
	if _, err := w.runningContext(); err != nil {
		return err
	}
	if job.Handler == "" {
		err := fmt.Errorf("no handler name given: %s", job)
		w.logger.Error(err)
		return err
	}
	if _, ok := w.handlerFor(job.Handler); !ok {
		err := fmt.Errorf("no handler mapped for name %s", job.Handler)
		w.logger.Error(err)
		return err
	}
	now := time.Now()
	record := &JobRecord{
		ID:        newJobID(),
		Job:       job,
		Status:    StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
		RunAt:     runAt,
	}
	if err := w.store.txn(func(st *replayState) error {
		st.emitJob(record)
		return nil
	}); err != nil {
		w.logger.Error(err)
		return err
	}
	w.logger.Debugf("durably enqueued job %s handler=%s", record.ID, job.Handler)
	w.signal()
	return nil
}

func (w *Durable) dispatchLoop(ctx context.Context) {
	defer w.wg.Done()
	ticker := time.NewTicker(w.cfg.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.notify:
		case <-ticker.C:
		}

		for {
			if ctx.Err() != nil {
				return
			}
			claim, err := w.store.ClaimNext(w.instanceID, w.cfg.maxAttempts, time.Now())
			if err != nil {
				w.logger.Errorf("claim durable job: %v", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(w.cfg.pollInterval * 4):
				}
				break
			}
			if claim == nil {
				break
			}
			w.runClaim(claim)
		}
	}
}

func (w *Durable) runClaim(claim *Claim) {
	defer claim.Release()
	jobRecord := claim.Job
	handler, ok := w.handlerFor(jobRecord.Job.Handler)
	if !ok {
		err := fmt.Errorf("no handler mapped for name %s", jobRecord.Job.Handler)
		w.finishFailure(claim, err)
		return
	}
	w.logger.Debugf("durable worker executing job %s (attempt %d)", jobRecord.ID, jobRecord.Attempts)

	runErr := safeRun(func() error {
		return handler(jobRecord.Job.Args)
	})
	if runErr != nil {
		w.logger.Errorf("job %s handler %s failed on attempt %d: %v",
			jobRecord.ID, jobRecord.Job.Handler, jobRecord.Attempts, runErr)
		w.finishFailure(claim, runErr)
		return
	}
	if err := w.store.MarkSucceeded(jobRecord.ID); err != nil {
		w.logger.Errorf("mark job %s succeeded: %v", jobRecord.ID, err)
		return
	}
	w.logger.Debugf("completed durable job %s", jobRecord.ID)
	w.signal()
}

func (w *Durable) finishFailure(claim *Claim, runErr error) {
	status, err := w.store.MarkFailed(claim.Job.ID, runErr.Error(),
		w.cfg.maxAttempts, w.cfg.backoffBase, time.Now())
	if err != nil {
		w.logger.Errorf("record failure for job %s: %v", claim.Job.ID, err)
		return
	}
	if status == StatusDead {
		w.logger.Errorf("job %s exhausted %d attempts and is dead; use RetryJob/RetryBatch to try again",
			claim.Job.ID, w.cfg.maxAttempts)
	} else {
		w.logger.Infof("job %s failed and will be retried with backoff", claim.Job.ID)
	}
	w.signal()
}

// Stats returns the current queue progress, replaying the shared log so the
// counts reflect work done by other processes as well.
func (w *Durable) Stats() Stats {
	snapshot, err := w.store.Inspect()
	if err != nil {
		w.logger.Errorf("read queue stats: %v", err)
		return Stats{}
	}
	return snapshot.Stats
}

// Remaining returns the number of jobs that have not succeeded.
func (w *Durable) Remaining() int {
	return w.Stats().Remaining
}

// Snapshot returns the full store snapshot (jobs, batches, corrupt lines).
func (w *Durable) Snapshot() (*Snapshot, error) {
	return w.store.Inspect()
}

// RetryJob immediately requeues a failed/dead job.
func (w *Durable) RetryJob(jobID string) error {
	if _, err := w.runningContext(); err != nil {
		return err
	}
	if err := w.store.RequeueJob(jobID); err != nil {
		return err
	}
	w.signal()
	return nil
}

// RetryFailed requeues every failed/dead job and returns the count.
func (w *Durable) RetryFailed() (int, error) {
	if _, err := w.runningContext(); err != nil {
		return 0, err
	}
	count, err := w.store.RequeueFailed()
	if err != nil {
		return 0, err
	}
	w.signal()
	return count, nil
}

// RetryBatch requeues the failed/dead jobs of a batch and returns the count.
func (w *Durable) RetryBatch(batchID string) (int, error) {
	if _, err := w.runningContext(); err != nil {
		return 0, err
	}
	count, err := w.store.RequeueBatch(batchID)
	if err != nil {
		return 0, err
	}
	w.signal()
	return count, nil
}
