# Uptime Monitoring Service

Checks 50,000 URLs every five minutes, treats a response slower than ten seconds
as a failure, and prints an alert on the third consecutive failure of a URL.
A **scheduler** publishes due checks to **RabbitMQ** and any number of **workers**
carry them out. Postgres holds the schedule and the failure counts.

![Architecture](docs/architecture.png)

```sh
mkdir -p targets && seq -f 'http://mock:8080/target/%05g' 0 49999 > targets/targets.txt
docker compose up --build        # db + mock server + scheduler + 3 workers
curl localhost:18080/_stats      # what the targets saw
```

Contents: [Quick start](#quick-start) · [Why the old system broke](#why-the-old-system-broke) ·
[Requirements as I read them](#requirements-as-i-read-them) · [Architecture](#architecture) ·
[Decisions and trade-offs](#decisions-and-trade-offs) · [Failure modes](#failure-modes) ·
[Results](#results) · [AWS deployment](#aws-deployment) ·
[Deliberately not built](#deliberately-not-built) · [What I would do next](#what-i-would-do-next)

---

## Quick start

```sh
mkdir -p targets && seq -f 'http://mock:8080/target/%05g' 0 49999 > targets/targets.txt
docker compose up --build -d                  # db, mock, scheduler, worker x3
docker compose logs -f scheduler worker       # heartbeats and ALERT lines
curl -s localhost:18080/_stats

# exercise failure handling
docker stop paligo-uptime-worker-1            # graceful: finishes running checks
docker kill paligo-uptime-worker-2            # crash
docker compose up -d --scale worker=3 --no-recreate   # replacements join, no rebalancing
docker compose down
```

Clean slate: `docker compose down` (the database and queues are not kept).
RabbitMQ's management UI is at http://localhost:15672 (guest / guest).
Requires only Docker; the Go code is compiled inside the image.
`INTERVAL=15 docker compose up` shortens the interval, e.g. to watch `/flap` alert, recover and alert again.

### How the scheduler works

Every URL has a fixed slot in the 5-minute cycle.
The slot comes from a hash of the URL.
So 50,000 checks spread evenly, about 167 per second.
Each URL's next slot is stored in Postgres as `next_due`.

Every second, the scheduler:

1. Finds URLs whose `next_due` has passed.
2. Moves `next_due` forward by exactly 300 s from the old slot.
3. Publishes a job to RabbitMQ.

The old system scheduled passes over the list.
This one schedules each URL.

### How the worker works

RabbitMQ pushes jobs to the workers.
Each worker runs up to 1,000 checks at once.
Run as many workers as you like.

For each job, the worker:

1. Waits for a free slot.
2. Acks the job, so RabbitMQ will not hand it out again.
3. Sends one GET to the URL, with a 10 s limit. No retries.
4. Writes the result to Postgres and gets the new failure count back.
5. Alerts if the count is exactly 3.

A 2xx or 3xx response is up.
A 4xx or 5xx, a timeout or a connection error is down.
A success resets the count to 0.

If a worker crashes before step 2, RabbitMQ gives the job to another worker.
If it crashes after, that one check is lost.
A website is never checked twice for the same slot.

On shutdown, a worker finishes its running checks.
Jobs it has not started go back to RabbitMQ.

### Data model

**Postgres: `targets`**, one row per URL.

| Column | Type | Meaning |
|---|---|---|
| `url` | `text`, primary key | The URL to check |
| `next_due` | `timestamptz`, indexed | The next slot not yet scheduled. The scheduler moves it forward 300 s each time. |
| `last_due` | `timestamptz` | The slot of the last recorded result. A result for this slot or an older one is ignored. |
| `failures` | `int` | Consecutive failures. Reset to 0 on success. Alert when it reaches 3. |

**RabbitMQ: queue `checks`**, one message per scheduled check.

```json
{"url": "http://mock:8080/target/00001", "due": "2026-12-13T15:05:07.214+00:00"}
```

| Property | Value | Why |
|---|---|---|
| Durable queue, persistent messages | yes | Queued checks survive a broker restart |
| `x-message-ttl` | 60 s | A job that waits in the queue too long is skipped, not run late |
| Dead-letter queue | `checks.expired` | Expired checks stay visible (capped at 100,000) |
| Consumer `prefetch` | 1000 per worker | A worker never holds more jobs than it can run at once |

### Repository

| Path | What |
|---|---|
| `cmd/scheduler/` | Publishes due URLs to RabbitMQ every second; reports system health |
| `cmd/worker/` | Consumes jobs from RabbitMQ, checks URLs, records results, hands alerts to `internal/alert` |
| `internal/alert/` | Sends an alert to every channel; only the console channel is built |
| `internal/uptime/` | Configuration, schema, queue declaration, logging shared by both |
| `Dockerfile` | Builds both binaries; two small images: `--target scheduler` and `--target worker` |
| `docker-compose.yml` | Postgres, RabbitMQ, the mock server, one scheduler, three workers |
| `mock/server.py` | The provided test server (Python), unchanged |

Configuration is by environment variable: `DATABASE_URL`, `RABBITMQ_URL`, `INTERVAL` (300), `TIMEOUT` (10),
`WORKERS` (1000 concurrent checks per worker process).

---

## Why the old system broke

The old design, reconstructed from the brief: cron starts a script every five
minutes, and the script walks the whole URL list **serially**.

- **It cannot finish.** A serial pass costs `URLs × mean check time`. With the mock
  server's mix (mean ≈ 2 s, since slow responses take 5–9 s and hangs cost the full
  10 s) that is 50,000 × 2 s ≈ 28 hours, against a 5-minute budget.
- **Checks drift.** A URL's check time is "when this pass started + the time spent on
  every URL before it", so it moves whenever anything earlier is slow.
- **Some URLs are checked twice, some skipped for an hour.** cron starts a new pass
  whether or not the previous one has finished, so passes overlap. Passes do not run
  at the same speed (a run of hanging URLs slows one down, and they all compete for
  one machine), so a later pass catches up with an earlier one, like buses bunching:
  the stretch of the list they cover together is checked twice within seconds, and the
  stretch behind them is not checked until the next pass arrives. Passes that crash or
  get OOM-killed never reach the tail of the list.
- **Nobody noticed it was down for two days**, because silence was the healthy output.

The root cause is that the unit of scheduling was a *pass*, not a *URL*, and that
deciding *when* to check was tangled up with *doing* the check. The design below
gives every URL its own fixed timetable and separates the two.

---

## Requirements as I read them

The brief is short on purpose. These are the gaps I filled, and the choice for each:

| Question | Decision |
|---|---|
| What is a failure? | HTTP status ≥ 400, any connection error, or no complete response within 10 s. 3xx counts as up (redirects are not followed). |
| What does the 10 s cover? | The whole request: DNS, connect, send, response and body. |
| Retries? | None. A retry is another request; the target sees it as another check, which breaks "once every five minutes". |
| Alert once or repeatedly? | Once, at the moment the count reaches exactly 3. A success resets the count, so the next three failures fire a *new* alert. |
| "Once every five minutes" when we fall behind? | Skip the late check rather than catch up. Two checks of the same URL seconds apart tell us nothing new. |
| Many instances: who checks what? | Any worker can check any URL; each job is handed to exactly one worker by a row lock. |
| A worker dies? | The others carry on with no rebalancing. Jobs it had taken but not finished are lost once (see trade-offs). |
| The monitor itself is down? | Every process prints a heartbeat every 10 s; the scheduler's includes skipped slots, queue depth, expired jobs and overdue slots. In AWS these become metrics with "missing data = alarm". |

---

## Architecture

The diagram is at the [top](#uptime-monitoring-service). How its boxes map to code:

| Box | Code | Runs as |
|---|---|---|
| Scheduler | `cmd/scheduler` | one process (two for availability; safe, see below) |
| Queue | RabbitMQ queue `checks` | a RabbitMQ broker; expired jobs go to `checks.expired` |
| Worker 1, 2, … | `cmd/worker` | any number of processes, ≤ 1000 concurrent checks each |
| Database | `targets` table | Postgres |
| Alert | `internal/alert` | a function the worker calls; fans out to channels |

**The Queue is RabbitMQ.** It pushes jobs to workers (no polling), bounds each
worker's backlog with `prefetch`, and drops jobs that wait too long with a message
TTL. Moving the schedule (Postgres) and publishing the job (RabbitMQ) touch two
systems, so the order matters; see [One URL's life](#one-urls-life).

**Alert** has one channel, the console line the brief asks for. Slack, email or a
status website would each be one more function in `alert.CHANNELS`.

**Where state lives.** The schedule and failure counts in Postgres; jobs waiting
to run in RabbitMQ (at most about a minute's worth, because of the TTL). The
scheduler holds nothing. A worker holds the checks it is running and its heartbeat
counters. Any process can be added, stopped or killed at any time.

**Why two roles.** The scheduler never makes an HTTP request, so no slow website can
delay it: deciding *when* is independent of *doing*, which is exactly what the old
system lacked. Workers scale with load; the scheduler does not need to.

### One URL's life

```
next_due = start + crc32(url) mod 300 s        fixed offset, spreads 50k checks evenly (~167/s)

  15:00:07   15:05:07   15:10:07   15:15:07   ...
     ●──────────●──────────●──────────○
   checked    checked    scheduled    ▲ next_due
                         (job.due)
```

1. **Schedule** (scheduler, every second). In one Postgres transaction:

   ```sql
   WITH due AS (SELECT url FROM targets WHERE next_due <= now()
                ORDER BY next_due LIMIT 5000 FOR UPDATE SKIP LOCKED)
   UPDATE targets t SET next_due = t.next_due + interval '300 s'
   FROM due WHERE t.url = due.url
   RETURNING t.url, t.next_due - interval '300 s' AS due;
   ```

   then publish one persistent message `{url, due}` per row to RabbitMQ, wait for the
   publisher confirms, and only then commit. `next_due` advances from the **slot**,
   not from `now()`, so lateness never accumulates into drift. A slot that is already
   more than 60 s late (after a pause or an outage) is skipped and counted as
   `skipped`, not published. `SKIP LOCKED` lets two
   schedulers run without a leader.

   | Crash or failure | Result |
   |---|---|
   | Publishing fails (broker down) | Transaction rolls back; slots retried next second. Nothing lost. |
   | Crash after confirms, before commit | Slots are published again on restart. The duplicate job's result is rejected by step 4. |

2. **Deliver**: RabbitMQ pushes jobs to workers, at most `prefetch` = 1000 unacked
   per worker. A job still queued 60 s after it was published expires into
   `checks.expired` instead of being checked late.

3. **Check**: the worker waits for a free slot, **acks the message as the check
   starts**, then sends one GET with a 10 s total deadline and no retries. Crash
   before the ack: RabbitMQ redelivers. Crash after: the check is lost once. The
   target is never hit twice for one slot.

4. **Record**, at most once per slot:

   ```sql
   UPDATE targets SET failures = CASE WHEN $ok THEN 0 ELSE failures + 1 END,
                      last_due = $due
   WHERE url = $url AND (last_due IS NULL OR last_due < $due)
   RETURNING failures;
   ```

   The update is atomic, so exactly one check moves a URL from 2 to 3 failures and
   exactly one worker prints the alert. `last_due < $due` rejects a duplicate job for
   a slot already recorded, and a stale result arriving after a newer one.

5. **Alert** if the returned count is exactly 3.

---

## Decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| **Separate scheduler and workers** | The scheduler is never slowed by websites; workers scale independently; each role is a few dozen lines. | A check starts up to ~1 s after its slot (the scheduler's tick). The interval is unaffected because every check is late by the same small amount. |
| **The queue is RabbitMQ** | Pushes jobs to workers instead of polling; `prefetch` bounds each worker's backlog; a message TTL with a dead-letter queue drops late jobs visibly. Takes ~334 queue writes a second off Postgres. | One more stateful system to run. Moving the schedule and publishing the job touch two systems (a dual write), handled by publish-then-commit plus an idempotent result write. |
| **Publish, wait for confirms, then commit** | A broker outage rolls the transaction back, so slots are retried, never lost. | A crash between confirm and commit republishes those slots. The worker's `last_due < $due` check records each slot once. |
| **Ack when the check starts**, not on delivery or completion | Ack on delivery would let the broker flood a busy worker; ack on completion would redeliver a half-done check after a crash and hit the target twice. Acking at the start keeps the backlog bounded and never double-checks. | A crash mid-check loses that check once. |
| Considered: a Postgres `jobs` table as the queue | Scheduling and enqueueing in one transaction, no dual write, no extra infrastructure. | Workers poll; the DB carries the queue traffic too. A good choice at this size; RabbitMQ was preferred for push delivery, backpressure and TTL. |
| **The scheduler needs no leader** | It claims rows with `SKIP LOCKED` too, so two schedulers split the due rows between them instead of both scheduling them. Run two for availability. | — |
| Considered: SQS instead of RabbitMQ | Fully managed, no broker to run. | No push delivery, max 15-minute delay, standard queues deliver at least once. RabbitMQ's ack and TTL control fit the at-most-once-per-slot goal better. |
| Rejected: static sharding (`crc32(url) % N == i`) | Needs no infrastructure at all. | A dead instance's shard goes unchecked until it returns; N is fixed. |
| **At most once on a worker crash** | Jobs not yet started are redelivered; running checks are lost once; the next slot is scheduled as normal. No leases, renewals or reclaim logic. | A crash costs ≤ one check for the URLs that worker was checking (a few hundred), visible as one ~600 s interval. Alerting is delayed by at most one interval for those URLs. |
| **Skip, don't catch up** (60 s) | The scheduler skips slots already more than 60 s late, and RabbitMQ expires jobs that wait more than 60 s. Catching up would check the same URL twice in quick succession. Found the hard way: the laptop slept for five minutes mid-run, and because the queue's TTL counts from *publish* time, ~42,000 stale slots published on wake were all checked late, each just before that URL's next on-time check. | A check up to 60 s late still runs, so after a hiccup one interval can be as short as 240 s. A long pause shows up as `skipped` rather than as a burst. |
| **Fixed per-URL offset** from `crc32(url)` | Smooth ~167 checks/s instead of 50,000 at second 0; stable across restarts and processes. | — |
| **`INTERVAL > TIMEOUT + 1 s` enforced at start-up** | A check must finish before its URL's next slot starts, so two checks of one URL never overlap. Found by running with a 10 s interval, where `/timeout` checks overlapped their own next slot. | — |
| **Go, one goroutine per check, ≤ 1000 per worker** | Little's law: 167/s × 2 s mean ≈ 340 in flight, 1,700 if everything hung. Goroutines make that cheap; one worker carries the whole load, more are for availability. A buffered channel caps concurrency; `net/http` with a raised idle-connection limit (Go keeps only 2 per host by default) reuses connections. | — |
| **No task framework** | Celery & co. default to retries, at-least-once and catch-up: the opposite of what this needs. | — |

---

## Failure modes

| Event | What happens | Verified |
|---|---|---|
| Worker stopped (deploy, scale-in, SIGTERM) | Stops consuming, hands unstarted jobs back to RabbitMQ, finishes running checks (≤ timeout + 5 s), exits. No check is lost. | Yes: finished 120 running checks in 10 s |
| Worker crashes (SIGKILL, OOM, host loss) | RabbitMQ redelivers its unstarted jobs to other workers; its running checks are lost once. | Yes: `interval_s.max` = 600 s, exactly one missed slot |
| Worker added | RabbitMQ starts delivering to it immediately. No rebalancing. | Yes: ~400 checks in its first 10 s, an even share within a minute |
| Worker stalls for minutes, then resumes | Results older than one already recorded are rejected (`last_due`); unstarted jobs stay unacked and are redelivered if the connection drops. | No |
| Scheduler crashes | Workers drain the jobs already queued, then go idle. `overdue` grows and the scheduler's heartbeat stops: both are alarms. On restart, slots more than 60 s late are skipped (`skipped`), and the timetable continues where it was (it does not shift). Running two schedulers removes the gap. | No |
| Postgres unavailable | The scheduler stops publishing; workers check what is queued but cannot record results. Everything retries every second. Consistency over availability: no process acts on a schedule it cannot see. Heartbeats show it. | No |
| RabbitMQ unavailable | Publishing fails, so the scheduler's transactions roll back and slots stay due; the scheduler reconnects by itself. Workers exit and are restarted by the orchestrator (ECS, or Compose's restart policy). When the broker returns, slots more than 60 s late are skipped and the schedule resumes on time. | Yes: connections lost during an 80 s freeze; workers restarted within 1 s |
| Everything paused (host sleep, VM freeze) | On resume, slots more than 60 s late are skipped and counted; the rest run on time. No burst of late checks. | Yes: an accidental 5-minute laptop sleep (before the fix) and an 80 s `docker compose pause` (after it) |
| All targets fail at once (our own network) | Every URL alerts at its third failure: an alert storm. Not handled, see next steps. | No |

---

## Results

One run of the full stack in Docker Compose: 50,000 URLs, the mock server's random
mix (25% failures), the default 300 s interval, one scheduler and three workers. It ran
for 23 minutes (about 4.6 cycles). Part-way through, one worker was stopped gracefully,
another was killed, and both were then started again:

| Time (UTC) | Event |
|---|---|
| 17:42:50 | Scheduler and 3 workers start |
| 17:53:29 | `docker stop worker-1`: finishes its 120 running checks, exits at 17:53:39 |
| 17:55:39 | `docker kill worker-2`: crash, no shutdown |
| 17:56:39 | Both workers started again; each takes ~400 checks in its first 10 s |
| 18:05:40 | `/_stats` collected |

`/_stats` at the end:

```json
{
    "uptime_s": 1381.0,
    "requests": 228058,
    "distinct_targets": 50000,
    "targets_checked_once_only": 0,
    "outcomes": {
        "slow_200": 34451,
        "fast_200": 136355,
        "error_500": 34288,
        "hang": 22964
    },
    "interval_s": {
        "min": 244.347,
        "max": 599.985,
        "mean": 299.961,
        "targets_measured": 50000
    }
}
```

What the numbers say:

- **Nothing skipped.** All 50,000 URLs were checked, every one more than once.
- **No drift.** The mean interval is 299.96 s over 228,058 checks.
- **The crash cost one check, as designed.** `max` = 599.985 s is exactly two intervals:
  the URLs the killed worker was checking missed one slot, then carried on. The
  graceful stop cost nothing.
- **The system never fell behind.** Across all scheduler and worker heartbeats:
  `skipped` 0, `queued` 0, `expired` 0, `duplicates` 0, `overdue` at most 1.1 s,
  at most 189 checks running per worker (of 1,000).
- **Alerts fire at the expected rate.** 1,775 alerts. With 25% random failures,
  three in a row happens with probability 1/64, which predicts about 1,700 for this
  many checks.

**Not yet explained: `min` = 244 s.** It was already 246 s ten minutes in, before
any worker was stopped or killed. Our side cannot have caused it: the scheduler only
publishes a slot once it is due, the heartbeats show nothing queued and nothing more
than 1.1 s late, and no slot was recorded twice. So for some URL the mock recorded the
*earlier* of two requests about 55 s late. The same ~55 s shortfall appeared with a
completely different client (an earlier Python version of this service) whenever the
mock ran inside Docker, and never when it ran directly on the host (`min` ≈ 298–299 s
there). My guess is the mock's small listen backlog under Docker networking delaying
a connection, but I have not confirmed it. Next step: log every arrival per URL in a
copy of the mock to find which requests and when.

**An unplanned test.** An earlier run was interrupted when the laptop went to sleep
for five minutes. Everything froze; on wake, `overdue` showed 242 s, and the stale
slots were all checked late in a burst, giving intervals as short as 6 s. That is
how the "skip slots more than 60 s late" rule came about.

**A deliberate freeze, after the fix.** `docker compose pause` for 80 s, longer than
the 60 s limit. On resume the scheduler skipped 3,434 slots that were more than 60 s
late and was back to `overdue` = 1.0 s within one heartbeat; no burst of late checks.
The freeze also broke every worker's RabbitMQ connection (its heartbeat timed out), so
all three exited with an error, as designed, and Compose's `restart: on-failure`
brought them back within a second. The first time I ran this the containers predated
that restart policy: the workers stayed down and the queue grew to 15,000 jobs
before I noticed, which is exactly what the `queued` alarm is for.

---

## AWS deployment

```
                       ┌────────────────────────── Region ───────────────────────────┐
                       │ VPC (public subnets, no inbound rules)                      │
                       │  ┌───────── AZ a ─────────┐     ┌───────── AZ b ─────────┐   │
                       │  │ ECS service: scheduler │     │ ECS service: scheduler │   │
                       │  │ ECS service: worker    │     │ ECS service: worker    │   │
 customer sites ◀──────┼──┤   (autoscaled)         │     │   (autoscaled)         ├───┼──▶ customer sites
 (outbound HTTP only)  │  └───────────┬────────────┘     └───────────┬────────────┘   │
                       │              │ publish / consume            │                │
                       │  ┌───────────▼──────────────────────────────▼────────────┐   │
                       │  │ Amazon MQ for RabbitMQ (cluster across AZs)          │   │
                       │  └──────────────────────────────────────────────────────┘   │
                       │              │ schedule / record result     │                │
                       │  ┌───────────▼──────────────────────────────▼────────────┐   │
                       │  │ RDS Postgres, Multi-AZ (primary a, standby b)        │   │
                       │  │   targets                                            │   │
                       │  └──────────────────────────────────────────────────────┘   │
                       │  CloudWatch Logs ── EMF / metric filters ──▶ metrics        │
                       │    scheduled/min, checks/min, skipped, queued, expired    │
                       │  CloudWatch alarms (missing data = breaching) ──▶ SNS ──────┼──▶ on-call
                       └──────────────────────────────────────────────────────────────┘
        external heartbeat check (another region or a third-party dead man's switch)
```

| Service | Why this one |
|---|---|
| **ECS on Fargate**: a `scheduler` service (2 tiny tasks) and a `worker` service (≥ 2 tasks), both spread over 2 AZs | Long-running, stateless processes. No hosts to patch; rolling deploys send SIGTERM and wait `stopTimeout` (set ≥ 20 s), which the worker handles. Two schedulers are safe without a leader. Workers autoscale on queue depth. Lambda fits poorly: the work is continuous, and 1,000 concurrent sockets is cheap in one container and expensive as invocations. |
| **Amazon MQ for RabbitMQ**, cluster deployment | The job queue, managed: patching, a three-node cluster across AZs, and the RabbitMQ management UI. Use quorum queues so a node loss does not lose queued jobs. |
| **RDS for PostgreSQL, Multi-AZ** | The single source of truth for the schedule and failure counts; `SKIP LOCKED` lets schedulers share the work. Multi-AZ gives a synchronous standby and automatic failover. Aurora would also work and fails over faster; plain RDS is cheaper at this size. |
| **CloudWatch Logs + metrics + alarms, SNS** | Alerts are log lines today, so they land in Logs for free. Heartbeat fields become metrics (embedded metric format). Alarms watch the watcher: *scheduled/min* and *checks/min* below ~80% of expected with **missing data treated as breaching** (processes dead), *queued* growing or *expired* increasing (workers behind), *skipped* increasing (checks being dropped), *overdue* above 30 s (scheduler behind or down). |
| **External dead man's switch** | A CloudWatch alarm in the same region cannot report the region being down. A tiny check from outside (another region, or a third-party heartbeat service) closes that loop. |
| **Public subnets, no NAT gateway** | Tasks only make outbound requests. With a public IP and a security group that allows no inbound traffic, we avoid the NAT gateway's hourly and per-GB charges, which would otherwise be the largest variable cost. |

### Failure characteristics

- **Worker task dies**: ECS replaces it in about a minute; the other workers keep
  every URL on schedule meanwhile. Its unstarted jobs are redelivered; its running
  checks are lost once.
- **Scheduler task dies**: the second scheduler carries on alone; nothing is lost.
- **AZ fails**: tasks in the other AZ continue; if the RDS primary was in that AZ,
  failover takes roughly one to two minutes. During failover no checks run; slots
  more than 60 s late are skipped, then the schedule resumes on time (it does
  not shift). The overdue alarm fires.
- **Broker node fails**: quorum queues keep the jobs; clients reconnect to another node.
- **Deploy**: rolling, with graceful drain. No lost checks (verified locally).
- **Region fails**: everything stops, and only the external heartbeat notices.
  Multi-region monitoring is a next step, and doubles as protection against our own
  network being the problem.

### Cost (rough, us-east-1 on-demand list prices; check before relying on them)

| Item | Sizing | ≈ per month |
|---|---|---|
| Fargate workers | 2 tasks × 0.5 vCPU / 1 GB | $36 |
| Fargate schedulers | 2 tasks × 0.25 vCPU / 0.5 GB | $18 |
| RDS Postgres Multi-AZ | db.t4g.small + 20 GB gp3 | $50–55 |
| Amazon MQ for RabbitMQ | cluster of 3 small brokers (a single broker is far cheaper but not HA) | the largest item; price it before committing |
| Public IPv4 | 4 addresses | $15 |
| CloudWatch | a few GB of logs, ~6 custom metrics, a few alarms | $5–10 |
| **Total** | | **≈ $130 plus Amazon MQ** |

The cost to watch is **bytes downloaded**, not compute: 50,000 URLs every 5 minutes
is 14.4 M requests a day. Reading 50 KB bodies would be ~21 TB a month, which costs
nothing as inbound data on a public IP but about $970 a month through a NAT gateway
($0.045/GB). Hence public subnets, and in production stop reading after the headers
or a few KB.

Neither store is a bottleneck at this size: Postgres sees ~167 single-row result
updates a second plus one batched claim per scheduler per second; RabbitMQ sees
~167 small messages a second.

---

## Deliberately not built

- **Managing URLs at runtime.** The scheduler loads URLs from a file at start-up,
  idempotently. No API to add, remove or change them; removing a URL from the file
  does not remove it from the table.
- **Customers and multi-tenancy.** No owner per URL, no per-customer limits.
- **Alert delivery.** A line on stdout, as the brief allows. No channels, no
  acknowledgements, no recovery notification (a one-line change: count returning to 0
  from ≥ 3).
- **Result history.** Only the current consecutive-failure count is stored, so there
  is no uptime percentage or latency graph.
- **Per-URL configuration** of interval, timeout, method or expected status.
- **Politeness per host.** 5,000 URLs on one customer domain means ~17 requests a
  second to that host.
- **Header-only checks.** The checker reads at most 64 KB of each body, which keeps
  connections reusable but still downloads that much (see cost).
- **Tests.** The behaviour is verified by running against the mock server (below),
  not by a test suite.

## What I would do next

In order:

1. **Alert outbox.** The alert is printed after the counter is committed; a crash in
   between loses that alert. Write the alert into an `alerts` table in the same
   transaction as the counter update and deliver it from there, at least once, with
   a dedupe key of `(url, due)`.
2. **Alert-storm protection.** If more than a few percent of all URLs fail in the same
   minute, the problem is probably us. Hold customer alerts and page ourselves; better,
   confirm failures from a second region before alerting.
3. **Metrics, not log lines.** Emit the heartbeat fields as metrics; add a canary URL
   that always fails, and alarm if *its* alert does not arrive.
4. **Time to detect.** Three failures at five-minute intervals means an outage is
   reported 10–15 minutes after it starts. Re-checking a failing URL sooner would cut
   that, but changes "once every five minutes". That is a product decision, and I
   would ask before building it.
5. **Tests**: unit tests for the counter and the once-per-slot rule; an integration test that
   runs a scheduler and two workers against the mock with a short interval and
   asserts on `/_stats`.
6. **Beyond ~10× the load**: partition `targets` by hash with one scheduler lease per
   partition, batch result writes, and give alerts their own RabbitMQ exchange so
   each channel (Slack, email, website) gets its own queue.
