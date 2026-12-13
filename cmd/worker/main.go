// Worker: take jobs from RabbitMQ, check the URL, record the result, alert.
//
// Usage: worker
//
// Run as many as you like. Each process checks up to WORKERS URLs at once.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/ADJet1437/paligo-uptime/internal/alert"
	"github.com/ADJet1437/paligo-uptime/internal/uptime"
)

// Record a result and update the counter atomically, at most once per slot.
// `last_due < $3` rejects a duplicate job for a slot already recorded, and a stale
// result from an older slot that arrives after a newer one.
const recordSQL = `
UPDATE targets
SET failures = CASE WHEN $2 THEN 0 ELSE failures + 1 END,
    last_due = $3
WHERE url = $1 AND (last_due IS NULL OR last_due < $3)
RETURNING failures`

var workers = uptime.EnvInt("WORKERS", 1000) // concurrent checks in this process

type stats struct {
	checks, alerts, duplicates, busy atomic.Int64
}

type worker struct {
	pool     *pgxpool.Pool
	client   *http.Client
	slots    chan struct{} // one token per running check
	stopping atomic.Bool
	stats    stats
}

func main() {
	if err := uptime.Validate(); err != nil {
		uptime.Log("worker", "%v", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := uptime.ConnectDB(ctx, 20)
	if err != nil {
		uptime.Log("worker", "database: %v", err)
		os.Exit(1)
	}
	defer pool.Close()
	// prefetch = workers: RabbitMQ never hands this process more unacked jobs than it can run.
	conn, ch, err := uptime.ConnectQueue(workers)
	if err != nil {
		uptime.Log("worker", "queue: %v", err)
		os.Exit(1)
	}
	tag := "worker-" + uptime.Name
	deliveries, err := ch.Consume(uptime.QueueName, tag, false, false, false, false, nil)
	if err != nil {
		uptime.Log("worker", "consume: %v", err)
		os.Exit(1)
	}
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))

	w := &worker{
		pool:  pool,
		slots: make(chan struct{}, workers),
		client: &http.Client{
			Timeout: uptime.Timeout, // the whole request: connect, send, headers and body
			// 3xx counts as up: report the redirect instead of following it.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			// Go keeps only 2 idle connections per host by default; with many URLs on
			// one host that would mean a new TCP connection for almost every check.
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				MaxIdleConns:        workers,
				MaxIdleConnsPerHost: workers,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
	go w.heartbeat(ctx)
	uptime.Log("worker", "started, %d concurrent checks, timeout %s", workers, uptime.Timeout)

	var running sync.WaitGroup
	exitCode := 0
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case err := <-closed:
			uptime.Log("worker", "ERROR lost RabbitMQ connection: %v", err) // let the orchestrator restart us
			exitCode = 1
			break loop
		case d, ok := <-deliveries:
			if !ok {
				break loop
			}
			running.Add(1)
			go func() {
				defer running.Done()
				w.handle(d)
			}()
		}
	}

	// Stop receiving. Jobs delivered but not started are handed back to RabbitMQ
	// for another worker (see handle); running checks are allowed to finish.
	w.stopping.Store(true)
	ch.Cancel(tag, false)
	go func() {
		for d := range deliveries { // anything still in flight from the broker
			d.Nack(false, true)
		}
	}()
	uptime.Log("worker", "stopping: finishing %d running checks", w.stats.busy.Load())
	done := make(chan struct{})
	go func() { running.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(uptime.Timeout + 5*time.Second):
		uptime.Log("worker", "WARNING gave up waiting for some checks")
	}
	conn.Close()
	pool.Close() // os.Exit skips deferred calls
	uptime.Log("worker", "stopped cleanly, checks=%d", w.stats.checks.Load())
	os.Exit(exitCode)
}

func (w *worker) handle(d amqp.Delivery) {
	w.slots <- struct{}{} // wait for a free check slot in this process
	defer func() { <-w.slots }()
	if w.stopping.Load() { // shutting down: give the job back unstarted
		d.Nack(false, true)
		return
	}
	// Ack when the check starts. Crash before this: RabbitMQ redelivers the job.
	// Crash after: the job is lost once. Either way the target is never hit twice.
	if err := d.Ack(false); err != nil {
		return // connection gone; RabbitMQ will redeliver it
	}
	w.stats.busy.Add(1)
	defer w.stats.busy.Add(-1)

	var job uptime.Job
	if err := json.Unmarshal(d.Body, &job); err != nil {
		uptime.Log("worker", "ERROR bad job %q: %v", d.Body, err)
		return
	}
	ok, reason := w.check(job.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var failures int
	err := w.pool.QueryRow(ctx, recordSQL, job.URL, ok, job.Due).Scan(&failures)
	switch {
	case errors.Is(err, pgx.ErrNoRows): // this slot was already recorded
		w.stats.duplicates.Add(1)
		return
	case err != nil:
		uptime.Log("worker", "ERROR %v", err) // result not written: this check is lost
		return
	}
	w.stats.checks.Add(1)
	if failures == uptime.Threshold { // == not >=: fire once per run of failures
		w.stats.alerts.Add(1)
		alert.Send(job.URL, failures, reason)
	}
}

// check makes one request. 2xx/3xx is up; 4xx/5xx, connection errors and anything
// over Timeout are down. No retries: a retry is another request, and the target
// sees it as another check.
func (w *worker) check(url string) (bool, string) {
	resp, err := w.client.Get(url)
	if err != nil {
		return false, describe(err)
	}
	defer resp.Body.Close()
	// Read a little of the body so the connection can be reused; never the whole page.
	if _, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)); err != nil {
		return false, describe(err)
	}
	return resp.StatusCode < 400, fmt.Sprintf("HTTP %d", resp.StatusCode)
}

func describe(err error) string {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	return "connection error"
}

func (w *worker) heartbeat(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		uptime.Log("worker", "HEARTBEAT checks=%d alerts=%d duplicates=%d busy=%d",
			w.stats.checks.Load(), w.stats.alerts.Load(), w.stats.duplicates.Load(), w.stats.busy.Load())
	}
}
