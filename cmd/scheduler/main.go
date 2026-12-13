// Scheduler: every second, publish a job to RabbitMQ for every URL that is due.
//
// Usage: scheduler targets.txt
//
// It never makes an HTTP request, so slow websites cannot delay it. More than one
// copy can run safely: SKIP LOCKED means two schedulers never take the same row.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/ADJet1437/paligo-uptime/internal/uptime"
)

// Pick due URLs and push their next_due forward one slot. Returns each URL's slot,
// and whether that slot is already older than Stale (after a pause or an outage).
// next_due moves from the slot, not from now(), so lateness never adds up to drift.
const claimSQL = `
WITH due AS (
    SELECT url FROM targets
    WHERE next_due <= now()
    ORDER BY next_due
    LIMIT 5000
    FOR UPDATE SKIP LOCKED
)
UPDATE targets t
SET next_due = t.next_due + make_interval(secs => $1)
FROM due
WHERE t.url = due.url
RETURNING t.url,
          t.next_due - make_interval(secs => $1) AS due,
          t.next_due - make_interval(secs => $1) < now() - make_interval(secs => $2) AS late`

// Add URLs that are not in the table yet, each at its fixed offset in the interval.
const loadSQL = `
INSERT INTO targets (url, next_due)
SELECT u, now() + make_interval(secs => o)
FROM unnest($1::text[], $2::float8[]) AS x(u, o)
ON CONFLICT (url) DO NOTHING`

const overdueSQL = `SELECT greatest(0, extract(epoch FROM now() - min(next_due)))::float8 FROM targets`

func main() {
	if len(os.Args) < 2 {
		uptime.Log("scheduler", "usage: scheduler targets.txt")
		os.Exit(2)
	}
	if err := uptime.Validate(); err != nil {
		uptime.Log("scheduler", "%v", err)
		os.Exit(2)
	}
	urls, err := readURLs(os.Args[1])
	if err != nil {
		uptime.Log("scheduler", "reading targets: %v", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := uptime.ConnectDB(ctx, 10)
	if err != nil {
		uptime.Log("scheduler", "database: %v", err)
		os.Exit(1)
	}
	defer pool.Close()
	conn, ch, err := uptime.ConnectQueue(0)
	if err != nil {
		uptime.Log("scheduler", "queue: %v", err)
		os.Exit(1)
	}
	if err = load(ctx, pool, urls); err != nil {
		uptime.Log("scheduler", "loading targets: %v", err)
		os.Exit(1)
	}
	uptime.Log("scheduler", "scheduling %d urls every %s", len(urls), uptime.Interval)

	var current atomic.Pointer[amqp.Connection]
	current.Store(conn)
	var scheduled, skipped atomic.Int64
	go heartbeat(ctx, pool, &current, &scheduled, &skipped)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			uptime.Log("scheduler", "stopped")
			return
		case <-ticker.C:
		}
		published, late, err := scheduleOnce(ctx, pool, ch)
		if err != nil {
			uptime.Log("scheduler", "ERROR %v", err) // DB or broker blip: try again next second
			if ch.IsClosed() {
				conn.Close()
				if conn, ch, err = uptime.ConnectQueue(0); err != nil {
					uptime.Log("scheduler", "queue: %v", err)
					os.Exit(1)
				}
				current.Store(conn)
			}
			continue
		}
		scheduled.Add(int64(published))
		skipped.Add(int64(late))
	}
}

// claimed is one row returned by claimSQL.
type claimed struct {
	URL  string
	Due  time.Time
	Late bool
}

// scheduleOnce claims due slots and publishes them, then commits. It returns how
// many it published and how many it skipped.
//
// A slot already older than Stale is skipped, not published: the queue's TTL
// counts from publish time, so after a pause (we saw a laptop sleep for five
// minutes) old slots would otherwise all be checked late, a burst of catch-up
// checks just before each URL's next on-time check.
//
// Publishing happens inside the transaction and waits for RabbitMQ's confirms.
// If publishing fails, the transaction rolls back and the slots are retried next
// second: nothing is lost. If we crash after publishing but before committing,
// the slots are published again; the worker records each slot only once.
func scheduleOnce(ctx context.Context, pool *pgxpool.Pool, ch *amqp.Channel) (published, skipped int, err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback(ctx) // no-op after Commit

	rows, err := tx.Query(ctx, claimSQL, uptime.Interval.Seconds(), uptime.Stale.Seconds())
	if err != nil {
		return 0, 0, err
	}
	slots, err := pgx.CollectRows(rows, pgx.RowToStructByPos[claimed])
	if err != nil {
		return 0, 0, err
	}

	confirms := make([]*amqp.DeferredConfirmation, 0, len(slots))
	for _, slot := range slots {
		if slot.Late {
			skipped++
			continue
		}
		body, _ := json.Marshal(uptime.Job{URL: slot.URL, Due: slot.Due})
		confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", uptime.QueueName, false, false,
			amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: body})
		if err != nil {
			return 0, 0, err
		}
		confirms = append(confirms, confirm)
	}
	for _, confirm := range confirms {
		acked, err := confirm.WaitContext(ctx)
		if err != nil {
			return 0, 0, err
		}
		if !acked {
			return 0, 0, errors.New("RabbitMQ rejected a publish")
		}
	}
	return len(confirms), skipped, tx.Commit(ctx)
}

// load adds URLs that are not in the table yet. Each gets a fixed offset within
// the interval, so 50,000 checks spread out (~167/s) instead of firing in the
// same second. crc32 keeps the offset the same across restarts and processes.
func load(ctx context.Context, pool *pgxpool.Pool, urls []string) error {
	millis := uint32(uptime.Interval.Milliseconds())
	offsets := make([]float64, len(urls))
	for i, u := range urls {
		offsets[i] = float64(crc32.ChecksumIEEE([]byte(u))%millis) / 1000
	}
	_, err := pool.Exec(ctx, loadSQL, urls, offsets)
	return err
}

// heartbeat logs system-wide health every 10 s. If these lines stop, nothing is
// being scheduled. `queued` growing means the workers cannot keep up; `skipped`
// and `expired` growing mean checks are being dropped for lateness; `overdue`
// growing means the scheduler cannot keep up.
func heartbeat(ctx context.Context, pool *pgxpool.Pool, conn *atomic.Pointer[amqp.Connection], scheduled, skipped *atomic.Int64) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		queued, expired, err := queueDepths(conn.Load())
		var overdue float64
		if err == nil {
			err = pool.QueryRow(ctx, overdueSQL).Scan(&overdue)
		}
		if err != nil {
			uptime.Log("scheduler", "HEARTBEAT unavailable: %v", err)
			continue
		}
		uptime.Log("scheduler", "HEARTBEAT scheduled=%d skipped=%d queued=%d expired=%d overdue=%.1fs",
			scheduled.Load(), skipped.Load(), queued, expired, overdue)
	}
}

// queueDepths uses its own short-lived channel, so it never touches the one
// the scheduling loop publishes on.
func queueDepths(conn *amqp.Connection) (queued, expired int, err error) {
	ch, err := conn.Channel()
	if err != nil {
		return 0, 0, err
	}
	defer ch.Close()
	q, err := ch.QueueDeclarePassive(uptime.QueueName, true, false, false, false, nil)
	if err != nil {
		return 0, 0, err
	}
	e, err := ch.QueueDeclarePassive(uptime.ExpiredName, true, false, false, false, nil)
	if err != nil {
		return 0, 0, err
	}
	return q.Messages, e.Messages, nil
}

// readURLs reads one URL per line, skipping blanks and duplicates.
func readURLs(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	seen := map[string]bool{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		if u := strings.TrimSpace(scanner.Text()); u != "" {
			seen[u] = true
		}
	}
	urls := make([]string, 0, len(seen))
	for u := range seen {
		urls = append(urls, u)
	}
	sort.Strings(urls)
	return urls, scanner.Err()
}
