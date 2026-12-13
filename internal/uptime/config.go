// Package uptime holds what the scheduler and the worker share: configuration,
// logging, the database schema and the queue.
package uptime

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

var (
	DatabaseURL = env("DATABASE_URL", "postgres://uptime:uptime@127.0.0.1:15432/uptime")
	RabbitMQURL = env("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5673/")
	Interval    = envSeconds("INTERVAL", 300) // between checks of the same URL
	Timeout     = envSeconds("TIMEOUT", 10)   // a check slower than this is a failure
	Threshold   = 3                           // alert after this many consecutive failures

	// A job still queued Stale after it was published expires (moves to
	// checks.expired) instead of being checked late. A check starts at most Stale
	// late and lasts at most Timeout, so it always ends before the URL's next slot.
	Stale = min(60*time.Second, Interval-Timeout-time.Second)

	Name = fmt.Sprintf("%s:%d", hostname(), os.Getpid())
)

// Validate rejects settings under which two checks of one URL could overlap.
func Validate() error {
	if Stale <= 0 {
		return fmt.Errorf("INTERVAL must be longer than TIMEOUT + 1s (%s)", Timeout+time.Second)
	}
	return nil
}

// Log prints one line: time, role and process, message.
func Log(role, format string, args ...any) {
	fmt.Printf("%s [%s %s] %s\n", time.Now().Format("15:04:05"), role, Name, fmt.Sprintf(format, args...))
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envSeconds(key string, fallback float64) time.Duration {
	seconds, err := strconv.ParseFloat(env(key, ""), 64)
	if err != nil {
		seconds = fallback
	}
	return time.Duration(seconds * float64(time.Second))
}

// EnvInt reads an integer setting, falling back when it is unset or invalid.
func EnvInt(key string, fallback int) int {
	n, err := strconv.Atoi(env(key, ""))
	if err != nil {
		return fallback
	}
	return n
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}
