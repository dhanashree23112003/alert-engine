package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	_ "modernc.org/sqlite" // to hold the write lock
)

// engine is the process under test.
type engine struct {
	binary, dir, url string
	env              []string
	log              *os.File
	client           *http.Client

	mu  sync.Mutex
	cmd *exec.Cmd
}

func startEngine(ctx context.Context, o options, feed *fakeFeed) (*engine, error) {
	dir, err := os.MkdirTemp("", "loadgen-")
	if err != nil {
		return nil, fmt.Errorf("create a folder: %w", err)
	}
	logs, err := os.Create(filepath.Join(dir, "engine.log"))
	if err != nil {
		return nil, fmt.Errorf("create the log: %w", err)
	}
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	e := &engine{
		binary: o.engine, dir: dir, log: logs, url: "http://127.0.0.1:" + port,
		client: &http.Client{Timeout: time.Minute, Transport: &http.Transport{MaxIdleConnsPerHost: 64}},
	}
	// The real key never reaches this engine.
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "TWELVEDATA_") {
			e.env = append(e.env, v)
		}
	}
	e.env = append(e.env, "PORT="+port, "DATABASE_PATH="+filepath.Join(dir, "engine.db"))
	if feed != nil {
		e.env = append(e.env, "TWELVEDATA_API_KEY=made-up",
			"TWELVEDATA_REST_URL="+feed.server.URL, "TWELVEDATA_STREAM_URL="+strings.Replace(feed.server.URL, "http", "ws", 1))
	}
	return e, e.start(ctx)
}

func freePort() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("find a port: %w", err)
	}
	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		return "", fmt.Errorf("find a port: %w", err)
	}
	return port, l.Close()
}

// start runs the engine and waits until it answers.
func (e *engine) start(ctx context.Context) error {
	cmd := exec.Command(e.binary, "serve")
	cmd.Env, cmd.Stdout, cmd.Stderr = e.env, e.log, e.log
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start the engine: %w", err)
	}
	e.mu.Lock()
	e.cmd = cmd
	e.mu.Unlock()
	for range 1000 {
		if status, _, err := e.call(ctx, http.MethodGet, "/health", nil); err == nil && status == http.StatusOK {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("the engine does not answer, see %s", e.log.Name())
}

// kill is kill -9.
func (e *engine) kill() {
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.cmd.Process.Kill()
	_ = e.cmd.Wait()
}

func (e *engine) stop(keep bool) {
	e.kill()
	_ = e.log.Close()
	if keep {
		fmt.Println("kept", e.dir)
		return
	}
	_ = os.RemoveAll(e.dir)
}

func (e *engine) call(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, e.url+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := e.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	return res.StatusCode, data, err
}

func (e *engine) createRules(ctx context.Context, rules []watch) error {
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(16)
	for i := range rules {
		group.Go(func() error {
			r := &rules[i]
			body := fmt.Appendf(nil, `{"symbols": [%q], "condition": {"left": {"price": {}}, "op": %q, "right": {"value": %v}}}`,
				r.symbol, r.op, r.value)
			status, data, err := e.call(ctx, http.MethodPost, "/users/"+r.user+"/rules", body)
			if err != nil {
				return err
			}
			var out struct {
				RuleID string `json:"rule_id"`
			}
			if err := json.Unmarshal(data, &out); err != nil || status != http.StatusCreated {
				return fmt.Errorf("create a rule: %d %s", status, data)
			}
			r.id = out.RuleID
			return nil
		})
	}
	return group.Wait()
}

type firedAlert struct {
	RuleID      string    `json:"rule_id"`
	TriggeredAt time.Time `json:"triggered_at"`
	DetectedAt  time.Time `json:"detected_at"`
	Values      struct {
		Price float64 `json:"price"`
	} `json:"values"`
}

// settledAlerts reads all alerts. It waits while more keep coming, and a moment longer to catch any extra ones.
func (e *engine) settledAlerts(ctx context.Context, rules []watch, want int) ([]firedAlert, error) {
	quiet, last := time.Now(), -1
	for {
		found, err := e.alerts(ctx, rules)
		if err != nil {
			return nil, err
		}
		if len(found) != last {
			quiet, last = time.Now(), len(found)
		}
		if patience := time.Since(quiet); patience > 10*time.Second || (len(found) >= want && patience > time.Second) {
			return found, nil
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func (e *engine) alerts(ctx context.Context, rules []watch) ([]firedAlert, error) {
	users := map[string]bool{}
	for _, r := range rules {
		users[r.user] = true
	}
	var mu sync.Mutex
	var all []firedAlert
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	for user := range users {
		group.Go(func() error {
			status, data, err := e.call(ctx, http.MethodGet, "/users/"+user+"/alerts", nil)
			if err != nil {
				return err
			}
			var out struct {
				Alerts []firedAlert `json:"alerts"`
			}
			if err := json.Unmarshal(data, &out); err != nil || status != http.StatusOK {
				return fmt.Errorf("read alerts: %d %.200s", status, data)
			}
			mu.Lock()
			defer mu.Unlock()
			all = append(all, out.Alerts...)
			return nil
		})
	}
	return all, group.Wait()
}

// stall holds the database's write lock, so no save of the engine can finish.
func (e *engine) stall(ctx context.Context, d time.Duration) error {
	db, err := sql.Open("sqlite", "file:"+filepath.Join(e.dir, "engine.db")+"?_txlock=immediate&_pragma=busy_timeout(60000)")
	if err != nil {
		return fmt.Errorf("stall the database: %w", err)
	}
	defer func() { _ = db.Close() }()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("stall the database: %w", err)
	}
	time.Sleep(d)
	fmt.Printf("the database took no writes for %v\n", d)
	return tx.Rollback()
}
