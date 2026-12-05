# Durable worker

`worker.Simple` is an in-memory goroutine pool: jobs vanish on restart, two
processes have no shared view, and a handler error is only logged. The
`Durable` worker (in `durable.go`, `store.go`, `batch.go`, `http.go`) is a
file-backed implementation of the same `Worker` interface that closes the
receive → execute → progress line for batch jobs such as an operations
admin's batch email campaign.

## What it guarantees

- **Restart resumes work.** Every job and every state transition is appended
  to `queue.jsonl` and fsynced before the handler runs. On construction the
  log is replayed and jobs left `running` by a dead process are requeued.
- **Two processes share one task store.** All mutations take an advisory
  flock on `queue.lock`; each executing job additionally holds a lock in
  `job-locks/` that the kernel releases when its process is killed. Claims
  are atomic, so the same job is never executed by two processes.
- **One batch is done once.** `SubmitBatch` takes a caller-supplied batch ID
  as an idempotency key. Duplicate clicks / concurrent submissions from two
  processes coalesce into one batch and one deterministic set of item jobs;
  the second submission returns `Created: false`.
- **A bad record only loses itself.** `queue.jsonl` is line-oriented JSON. A
  torn half-line, non-JSON line, or record missing required fields is counted
  in `Stats.CorruptLines`, copied to `corrupt.jsonl`, and skipped; all valid
  records before and after it still load.
- **Failures are retried.** A handler error (including a panic, via
  `safeRun`) marks the job `failed` and schedules exponential-backoff retries
  up to `WithDurableMaxAttempts` (default 5). Exhausted jobs become `dead` and
  can be retried immediately with `RetryJob`, `RetryBatch`, or `RetryFailed`
  (also exposed as HTTP routes).
- **Remaining work is visible.** `Stats` / `BatchProgress` report
  `total`, `succeeded`, `pending`, `running`, `retrying`, `dead`, `failed`,
  and `remaining` (`total - succeeded`). `Durable.Handler()` serves a
  Chinese operations dashboard at `/worker/` that polls every two seconds and
  JSON APIs under `/worker/stats`, `/worker/batches`, and
  `/worker/batches/{id}`.

## Quick start

```go
package main

import (
	"context"
	"net/http"

	"github.com/gobuffalo/buffalo/worker"
)

func main() {
	w, err := worker.NewDurable("./data/mail-queue",
		worker.WithDurableConcurrency(4),
		worker.WithDurableMaxAttempts(5),
	)
	if err != nil {
		panic(err)
	}
	defer w.Close()

	if err := w.Register("send-email", func(args worker.Args) error {
		to, _ := args["to"].(string)
		return sendEmail(to) // your SMTP/API call; return an error to trigger retry
	}); err != nil {
		panic(err)
	}
	if err := w.Start(context.Background()); err != nil {
		panic(err)
	}

	// The admin "submit batch" action. Repeated calls with the same ID
	// (double click, retry, second process) run the batch only once.
	items := []worker.Args{
		{"to": "a@example.com"},
		{"to": "b@example.com"},
	}
	result, err := w.SubmitBatch(worker.Batch{
		ID:      "campaign-2026-12-06",
		Handler: "send-email",
		Items:   items,
	})
	if err != nil {
		panic(err)
	}
	_ = result // result.Progress.Remaining is the count shown on the page

	// Progress API + dashboard: mount the handler in your Buffalo app, e.g.
	// app.GET("/admin/worker", w.Handler())
	http.ListenAndServe(":8080", w.Handler())

	// On shutdown: w.Stop() waits for in-flight handlers; pending jobs stay
	// persisted and are resumed by the next process start.
}
```

Drop it into Buffalo through options as well:

```go
app := buffalo.New(buffalo.Options{
	Worker: durableWorker, // must implement worker.Worker
})
```

## HTTP API

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/worker/` | Auto-refreshing Chinese dashboard with remaining count and retry buttons |
| `GET` | `/worker/stats` | Whole-queue `Stats` JSON |
| `GET` | `/worker/batches` | All batches with `BatchProgress` |
| `POST` | `/worker/batches` | Submit a batch: `{"id":"...","handler":"send-email","items":[{"to":"..."}]}` |
| `GET` | `/worker/batches/{id}` | One batch progress |
| `POST` | `/worker/batches/{id}/retry` | Requeue failed/dead jobs of the batch |
| `POST` | `/worker/jobs/{id}/retry` | Requeue one failed/dead job |

## On-disk layout

```
<dir>/
  queue.jsonl      # append-only JSONL state log (one self-contained record per line)
  queue.lock       # cross-process advisory lock for transactions
  corrupt.jsonl    # raw lines that failed replay (isolated diagnostics)
  queue.jsonl.tmp  # temporary file during atomic compaction
  job-locks/       # one flock file per job id, held while its handler runs
```

The log is compacted atomically (temp file + fsync + rename) once it crosses
`WithDurableCompactThreshold` records (default 2048; `0` disables it).

## Semantics notes

- The queue provides at-least-once execution of each job: a process killed
  mid-handler causes that job to be retried after restart. Handlers for
  side effects such as sending mail should be idempotent (for example keyed
  by the deterministic job id `<batch-id>:item-000000`).
- Batch IDs are the idempotency boundary. Reusing a batch ID with a different
  handler/items definition returns `ErrBatchConflict` instead of silently
  mixing two campaigns.
- `Perform` / `PerformAt` / `PerformIn` still implement the `Worker`
  interface for ad-hoc jobs; those get generated unique job IDs and are
  tracked by `Stats` and `RetryFailed`.

## Tests

```sh
go test -count=1 ./worker/
go test -race -count=1 ./worker/
```

`durable_test.go` covers persistence/reopen, restart resume, corrupt-line
isolation, transient retry, dead-letter manual retry, cross-instance batch
coalescing, live progress and the HTTP API, scheduled jobs, and compaction.
`durable_crash_test.go` re-executes the test binary as real OS processes to
prove SIGKILL recovery and two-process shared-batch execution.
