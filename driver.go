package pipesqlite

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"reflect"
	"unicode/utf8"
)

// Pools for stage 4 performance: avoid json.Number allocation per cell and reuse buffers.
var (
	jsonBufferPool  = sync.Pool{New: func() any { return new(bytes.Buffer) }}
	quoteBufferPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}
)

// Driver names: pipe-sqlite primary, sqlite3 alias for drop-in.
func init() {
	sql.Register("pipe-sqlite", &pipeDriver{})
	sql.Register("sqlite3", &pipeDriver{})
}

type pipeDriver struct{}

func (d *pipeDriver) Open(name string) (driver.Conn, error) {
	return d.OpenConnector(name).Connect(context.Background())
}

func (d *pipeDriver) OpenConnector(name string) driver.Connector {
	cfg, err := parseDSN(name)
	if err != nil {
		return &errConnector{err: err}
	}
	return &dsnConnector{cfg: cfg, dsn: name}
}

type errConnector struct{ err error }

func (e *errConnector) Connect(_ context.Context) (driver.Conn, error) { return nil, e.err }
func (e *errConnector) Driver() driver.Driver                          { return &pipeDriver{} }

type dsnConnector struct {
	cfg  *dsnConfig
	dsn  string
}

func (c *dsnConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return newPipeConn(ctx, c.cfg)
}

func (c *dsnConnector) Driver() driver.Driver { return &pipeDriver{} }

// dsnConfig holds parsed DSN.
type dsnConfig struct {
	filename string
	sqlite3  string
	pragmas  []string
	uri      string // full filename as passed to sqlite3 (with query params sans driver keys)
	mode     string // "json" (default) or "quote" for blob-safe transport
}

func parseDSN(name string) (*dsnConfig, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		name = ":memory:"
	}
	// Bare paths like /tmp/app.db or :memory: without file: prefix.
	// Also handle file: URIs.
	cfg := &dsnConfig{}
	raw := name
	// Extract query string if any.
	qIdx := strings.Index(raw, "?")
	var queryPart string
	var filePart string
	if qIdx >= 0 {
		filePart = raw[:qIdx]
		queryPart = raw[qIdx+1:]
	} else {
		filePart = raw
	}
	// Parse query params.
	vals, err := url.ParseQuery(queryPart)
	if err != nil {
		return nil, fmt.Errorf("pipe-sqlite: bad DSN query: %w", err)
	}
	// Driver-specific keys.
	if v := vals.Get("_sqlite3"); v != "" {
		cfg.sqlite3 = v
		vals.Del("_sqlite3")
	}
	if v := vals.Get("_mode"); v != "" {
		if v != "json" && v != "quote" {
			return nil, fmt.Errorf("pipe-sqlite: _mode must be json or quote, got %q", v)
		}
		cfg.mode = v
		vals.Del("_mode")
	}
	if cfg.mode == "" {
		cfg.mode = "json"
	}
	if v := vals.Get("_pragma"); v != "" {
		// url.ParseQuery keeps only last for Get; need all.
		// Re-parse manually for repeatable keys.
		for _, kv := range strings.Split(queryPart, "&") {
			if strings.HasPrefix(kv, "_pragma=") {
				enc := strings.TrimPrefix(kv, "_pragma=")
				dec, _ := url.QueryUnescape(enc)
				if dec != "" {
					cfg.pragmas = append(cfg.pragmas, dec)
				}
			}
		}
		vals.Del("_pragma")
	}
	// Remaining vals are SQLite URI params; reconstruct URI.
	remainingQuery := vals.Encode()
	if filePart == "" {
		filePart = ":memory:"
	}
	// Normalize file: handling per sqlite3 docs.
	// If filePart is :memory: keep as is. Otherwise ensure file URI is passed correctly.
	if filePart == ":memory:" || filePart == "file::memory:" || strings.HasPrefix(filePart, "file::memory:") {
		cfg.filename = filePart
		cfg.uri = filePart
		if remainingQuery != "" {
			if strings.Contains(cfg.uri, "?") {
				cfg.uri += "&" + remainingQuery
			} else {
				cfg.uri += "?" + remainingQuery
			}
		}
		return cfg, nil
	}
	cfg.filename = filePart
	// Build uri as filePart + remaining query.
	if remainingQuery != "" {
		if strings.Contains(filePart, "?") {
			cfg.uri = filePart + "&" + remainingQuery
		} else {
			cfg.uri = filePart + "?" + remainingQuery
		}
	} else {
		cfg.uri = filePart
	}
	return cfg, nil
}

func modeFlag(cfg *dsnConfig) string {
	if cfg.mode == "quote" {
		return "--quote"
	}
	return "--json"
}

func sqlite3Path(cfg *dsnConfig) (string, error) {
	if cfg.sqlite3 != "" {
		return cfg.sqlite3, nil
	}
	if v := os.Getenv("SQLITE3"); v != "" {
		return v, nil
	}
	p, err := exec.LookPath("sqlite3")
	if err != nil {
		return "", fmt.Errorf("pipe-sqlite: sqlite3 not on PATH and no _sqlite3/SQLITE3 set: %w", err)
	}
	return p, nil
}

// pipeConn is one database/sql connection, owning one sqlite3 process.
type pipeConn struct {
	mu        sync.Mutex
	cfg       *dsnConfig
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	stdout    *bufio.Reader
	decoder   *json.Decoder
	stderrMu  sync.Mutex
	stderrBuf []string
	closed    bool
	stmtCache map[string]*pipeStmt
	stmtMu    sync.Mutex
}

func newPipeConn(ctx context.Context, cfg *dsnConfig) (*pipeConn, error) {
	bin, err := sqlite3Path(cfg)
	if err != nil {
		return nil, err
	}
	args := []string{modeFlag(cfg), cfg.uri}
	cmd := exec.CommandContext(ctx, bin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("pipe-sqlite: stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("pipe-sqlite: stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("pipe-sqlite: stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("pipe-sqlite: start %s: %w", bin, err)
	}
	br := bufio.NewReader(stdout)
	dec := json.NewDecoder(br)
	dec.UseNumber()
	c := &pipeConn{
		cfg:       cfg,
		cmd:       cmd,
		stdin:     stdin,
		stdout:    br,
		decoder:   dec,
		stmtCache: make(map[string]*pipeStmt),
	}
	// Stderr reader goroutine.
	go func() {
		sc := bufio.NewScanner(stderr)
		// Increase buffer for long error messages.
		sc.Buffer(make([]byte, 4096), 1<<20)
		for sc.Scan() {
			line := sc.Text()
			c.stderrMu.Lock()
			c.stderrBuf = append(c.stderrBuf, line)
			c.stderrMu.Unlock()
		}
	}()
	// Run pragmas if any.
	for _, p := range cfg.pragmas {
		if err := c.execNoResult(ctx, "PRAGMA "+p); err != nil {
			_ = c.Close()
			return nil, fmt.Errorf("pipe-sqlite: pragma %q: %w", p, err)
		}
	}
	return c, nil
}

func (c *pipeConn) clearStderr() {
	c.stderrMu.Lock()
	c.stderrBuf = c.stderrBuf[:0]
	c.stderrMu.Unlock()
}

func (c *pipeConn) drainStderr() string {
	c.stderrMu.Lock()
	lines := append([]string(nil), c.stderrBuf...)
	c.stderrBuf = c.stderrBuf[:0]
	c.stderrMu.Unlock()
	if len(lines) == 0 {
		return ""
	}
	return strings.Join(lines, "\n")
}

// execNoResult sends sql and consumes its sentinel exec response.
func (c *pipeConn) execNoResult(ctx context.Context, sql string) error {
	_, _, err := c.execAndCapture(ctx, sql, true)
	return err
}

// execAndCapture sends sql plus a sentinel and returns (rowsAffected, lastInsertId, error).
// isExec true uses exec sentinel, false uses query sentinel (but this helper is for exec-like).
func (c *pipeConn) execAndCapture(ctx context.Context, userSQL string, isExec bool) (int64, int64, error) {
	if c.cfg.mode == "quote" {
		return c.execAndCaptureQuote(ctx, userSQL, isExec)
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, 0, driver.ErrBadConn
	}
	if c.cmd.ProcessState != nil {
		return 0, 0, driver.ErrBadConn
	}
	c.clearStderr()
	sentinel := "SELECT '__pipe_exec__' AS _m, changes() AS _c, last_insert_rowid() AS _r"
	if !isExec {
		sentinel = "SELECT '__pipe_query__' AS _m"
	}
	userSQL = strings.TrimSpace(userSQL)
	// Send user SQL and sentinel as two separate lines. One line per
	// statement is required: sqlite3 treats a semicolon batch on one
	// line as atomic, so an error in the first statement suppresses the
	// second. Two lines are independent and the sentinel always runs.
	if userSQL != "" {
		if !strings.HasSuffix(userSQL, ";") {
			userSQL += ";"
		}
		if _, err := io.WriteString(c.stdin, userSQL+"\n"); err != nil {
			return 0, 0, driver.ErrBadConn
		}
	}
	if _, err := io.WriteString(c.stdin, sentinel+";\n"); err != nil {
		return 0, 0, driver.ErrBadConn
	}
	// Now read JSON arrays until sentinel seen.
	var execRows []map[string]any
	var dataRows []map[string]any
	sawExecSentinel := false
	// For exec, we expect exactly 1 array (sentinel). For query-like but called via execAndCapture,
	// we expect 1 or 2 depending on whether user SQL was a SELECT that produced rows.
	// We handle both: sentinel is identified by _m.
	for {
		// Use decoder with timeout via goroutine for context.
		type decodeRes struct {
			arr []map[string]any
			err error
		}
		ch := make(chan decodeRes, 1)
		go func() {
			var arr []map[string]any
			// Each SELECT's output is a JSON array. Empty SELECT prints nothing,
			// so decoder will block until sentinel. We decode one value.
			// If the stream has whitespace only, decoder waits.
			// To distinguish "no array" (empty SELECT with no rows) from error,
			// we rely on sentinel always producing an array.
			err := c.decoder.Decode(&arr)
			ch <- decodeRes{arr: arr, err: err}
		}()
		select {
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		case res := <-ch:
			if res.err != nil {
				if errors.Is(res.err, io.EOF) {
					// Process died? Check stderr for cause, then mark bad conn.
					errText := c.drainStderr()
					if errText != "" {
						return 0, 0, newSQLError(errText)
					}
					return 0, 0, driver.ErrBadConn
				}
				// Decoder error likely means non-JSON (should not happen).
				errText := c.drainStderr()
				if errText != "" {
					return 0, 0, newSQLError(errText)
				}
				return 0, 0, fmt.Errorf("pipe-sqlite: decode: %w", res.err)
			}
			if len(res.arr) == 0 {
				// Empty array (should not happen for sentinel, but treat as data empty).
				continue
			}
			// Check if sentinel.
			if isSentinel(res.arr, "__pipe_exec__") || isSentinel(res.arr, "__pipe_query__") {
				execRows = res.arr
				sawExecSentinel = true
				// Check stderr for errors that occurred before sentinel.
				// Give a brief moment for stderr goroutine to have read.
				time.Sleep(5 * time.Millisecond)
				if errText := c.drainStderr(); errText != "" {
					return 0, 0, newSQLError(errText)
				}
				break
			}
			// Data rows.
			dataRows = res.arr
		}
		if sawExecSentinel {
			break
		}
	}
	_ = dataRows // for exec path, dataRows is ignored (exec shouldn't return rows)
	if !sawExecSentinel {
		return 0, 0, fmt.Errorf("pipe-sqlite: missing sentinel")
	}
	// Extract _c and _r from sentinel if isExec.
	if isExec {
		if len(execRows) == 0 {
			return 0, 0, nil
		}
		m := execRows[0]
		cVal := toInt64(m["_c"])
		rVal := toInt64(m["_r"])
		return cVal, rVal, nil
	}
	return 0, 0, nil
}

func isSentinel(arr []map[string]any, marker string) bool {
	if len(arr) == 0 {
		return false
	}
	for _, row := range arr {
		if v, ok := row["_m"]; ok {
			if s, ok := v.(string); ok && s == marker {
				return true
			}
		}
	}
	return false
}

func orderedKeysFromJSON(raw json.RawMessage) []string {
	var keys []string
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return nil
	}
	for dec.More() {
		k, err := dec.Token()
		if err != nil {
			break
		}
		if ks, ok := k.(string); ok {
			keys = append(keys, ks)
		}
		var skip json.RawMessage
		_ = dec.Decode(&skip)
	}
	return keys
}

func orderedKeysFromMap(m map[string]any) []string {
	// Best-effort: encode to JSON and extract keys in order.
	// This preserves sqlite --json key order (select-list order).
	b, err := json.Marshal(m)
	if err != nil || len(b) == 0 {
		return nil
	}
	// Scan keys from JSON object: "key":
	var keys []string
	dec := json.NewDecoder(bytes.NewReader(b))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return nil
	}
	for dec.More() {
		k, err := dec.Token()
		if err != nil {
			break
		}
		if ks, ok := k.(string); ok {
			keys = append(keys, ks)
		}
		// Skip value.
		var raw json.RawMessage
		_ = dec.Decode(&raw)
	}
	return keys
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case json.Number:
		n, _ := x.Int64()
		return n
	case int64:
		return x
	case float64:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}

// queryAndCapture sends userSQL plus query sentinel and returns data rows.
func (c *pipeConn) queryAndCapture(ctx context.Context, userSQL string) ([]map[string]any, []string, error) {
	if c.cfg.mode == "quote" {
		return c.queryAndCaptureQuote(ctx, userSQL)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, nil, driver.ErrBadConn
	}
	if c.cmd.ProcessState != nil {
		return nil, nil, driver.ErrBadConn
	}
	c.clearStderr()
	sentinel := "SELECT '__pipe_query__' AS _m"
	userSQL = strings.TrimSpace(userSQL)
	if userSQL == "" {
		return nil, nil, errors.New("pipe-sqlite: empty query")
	}
	if !strings.HasSuffix(userSQL, ";") {
		userSQL += ";"
	}
	if _, err := io.WriteString(c.stdin, userSQL+"\n"); err != nil {
		return nil, nil, driver.ErrBadConn
	}
	if _, err := io.WriteString(c.stdin, sentinel+";\n"); err != nil {
		return nil, nil, driver.ErrBadConn
	}
	var dataRows []map[string]any
	var columns []string
	sawSentinel := false
	for {
		type decodeRes struct {
			arr []map[string]any
			err error
		}
		ch := make(chan decodeRes, 1)
		go func() {
			// Decode as raw to preserve column order from sqlite --json.
			var rawArr []json.RawMessage
			err := c.decoder.Decode(&rawArr)
			if err != nil {
				ch <- decodeRes{err: err}
				return
			}
			if len(rawArr) == 0 {
				ch <- decodeRes{arr: nil, err: nil}
				return
			}
			// Extract ordered columns from first raw object if this looks like data (not sentinel).
			// We still need to decode maps for dataRows.
			var arr []map[string]any
			for _, raw := range rawArr {
				var m map[string]any
				// Use UseNumber via a decoder on raw to keep numbers as json.Number.
				dec2 := json.NewDecoder(bytes.NewReader(raw))
				dec2.UseNumber()
				if err := dec2.Decode(&m); err != nil {
					ch <- decodeRes{err: err}
					return
				}
				arr = append(arr, m)
			}
			// If this is data (no _m marker), capture column order from first raw object.
			if len(arr) > 0 && len(columns) == 0 {
				if _, hasM := arr[0]["_m"]; !hasM {
					columns = orderedKeysFromJSON(rawArr[0])
				}
			}
			ch <- decodeRes{arr: arr, err: nil}
		}()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case res := <-ch:
			if res.err != nil {
				if errors.Is(res.err, io.EOF) {
					errText := c.drainStderr()
					if errText != "" {
						return nil, nil, errors.New(errText)
					}
					return nil, nil, driver.ErrBadConn
				}
				errText := c.drainStderr()
				if errText != "" {
					return nil, nil, errors.New(errText)
				}
				return nil, nil, fmt.Errorf("pipe-sqlite: decode: %w", res.err)
			}
			if isSentinel(res.arr, "__pipe_query__") {
				sawSentinel = true
				time.Sleep(5 * time.Millisecond)
				if errText := c.drainStderr(); errText != "" {
					return nil, nil, newSQLError(errText)
				}
				break
			}
			// Data.
	
			dataRows = res.arr
			if len(dataRows) > 0 && len(columns) == 0 {
				// Preserve column order from JSON object key order (select-list order).
				// Decode raw to extract keys in order via orderedKeys helper.
				// We re-encode the first row and scan keys, or use a small ordered decoder.
				// For now, decode with a helper that preserves order.
				columns = orderedKeysFromMap(dataRows[0])
				// Fallback if helper failed: use map keys.
				if len(columns) == 0 {
					for k := range dataRows[0] {
						columns = append(columns, k)
					}
				}
			}
		}
		if sawSentinel {
			break
		}
	}
	if !sawSentinel {
		return nil, nil, fmt.Errorf("pipe-sqlite: missing sentinel")
	}
	if dataRows == nil {
		dataRows = []map[string]any{}
	}
	if len(columns) == 0 && len(dataRows) > 0 {
		columns = orderedKeysFromMap(dataRows[0])
		if len(columns) == 0 {
			for k := range dataRows[0] {
				columns = append(columns, k)
			}
		}
	}
	return dataRows, columns, nil
}

func (c *pipeConn) queryAndCaptureMulti(ctx context.Context, userSQL string) (*pipeRows, error) {
	if c.cfg.mode == "quote" {
		return c.queryAndCaptureQuoteMulti(ctx, userSQL)
	}
	// JSON multi: collect each SELECT's JSON array as separate result set until sentinel
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, driver.ErrBadConn
	}
	if c.cmd.ProcessState != nil {
		return nil, driver.ErrBadConn
	}
	c.clearStderr()
	sentinel := "SELECT '__pipe_query__' AS _m"
	userSQL = trimSpaceAndSemi(userSQL)
	if userSQL == "" {
		return nil, errEmptyQuery
	}
	if _, err := io.WriteString(c.stdin, userSQL+";\n"); err != nil {
		return nil, driver.ErrBadConn
	}
	if _, err := io.WriteString(c.stdin, sentinel+";\n"); err != nil {
		return nil, driver.ErrBadConn
	}

	var resultRows []map[string]any
	var columns []string
	sawSentinel := false
	// Temp collectors for multi
	var allSets [][]map[string]any
	var allCols [][]string
	for {
		type decodeRes struct { arr []map[string]any; raw []json.RawMessage; err error }
		ch := make(chan decodeRes, 1)
		go func() {
			var rawArr []json.RawMessage
			err := c.decoder.Decode(&rawArr)
			if err != nil {
				ch <- decodeRes{err: err}
				return
			}
			if len(rawArr) == 0 {
				ch <- decodeRes{arr: nil}
				return
			}
			var arr []map[string]any
			for _, raw := range rawArr {
				var m map[string]any
				dec2 := json.NewDecoder(bytes.NewReader(raw))
				dec2.UseNumber()
				if err := dec2.Decode(&m); err != nil {
					ch <- decodeRes{err: err}
					return
				}
				arr = append(arr, m)
			}
			ch <- decodeRes{arr: arr, raw: rawArr}
		}()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case res := <-ch:
			if res.err != nil {
				if res.err == io.EOF {
					if errText := c.drainStderr(); errText != "" {
						return nil, newSQLError(errText)
					}
					return nil, driver.ErrBadConn
				}
				if errText := c.drainStderr(); errText != "" {
					return nil, newSQLError(errText)
				}
				return nil, fmt.Errorf("pipe-sqlite: decode: %w", res.err)
			}
			if isSentinel(res.arr, "__pipe_query__") {
				sawSentinel = true
				time.Sleep(5 * time.Millisecond)
				if errText := c.drainStderr(); errText != "" {
					return nil, newSQLError(errText)
				}
				break
			}
			// Data set
			cols := []string{}
			if len(res.raw) > 0 {
				cols = orderedKeysFromJSON(res.raw[0])
			}
			if len(cols) == 0 && len(res.arr) > 0 {
				cols = orderedKeysFromMap(res.arr[0])
			}
				allSets = append(allSets, res.arr)
			allCols = append(allCols, cols)
			// Keep last for backward compat single-result paths
			resultRows = res.arr
			columns = cols
		}
		if sawSentinel {
			break
		}
	}
	if !sawSentinel {
		return nil, errMissingSentinel
	}
	if len(allSets) == 0 {
		return &pipeRows{columns: columns, data: resultRows, pos: -1}, nil
	}
	pr := &pipeRows{columns: allCols[0], data: allSets[0], pos: -1, resultSets: allSets, colSets: allCols}

	return pr, nil
}

// driver.Conn interface.
func (c *pipeConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *pipeConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	c.stmtMu.Lock()
	defer c.stmtMu.Unlock()
	if s, ok := c.stmtCache[query]; ok {
		return s, nil
	}
	s := &pipeStmt{conn: c, query: query}
	c.stmtCache[query] = s
	return s, nil
}

func (c *pipeConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	_, _ = io.WriteString(c.stdin, ".quit\n")
	_ = c.stdin.Close()
	done := make(chan error, 1)
	go func() { done <- c.cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		_ = c.cmd.Process.Kill()
		<-done
	}
	return nil
}

func (c *pipeConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *pipeConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if err := c.execNoResult(ctx, "BEGIN"); err != nil {
		return nil, err
	}
	return &pipeTx{conn: c}, nil
}

func (c *pipeConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	sqlStr, err := substitute(query, args)
	if err != nil {
		return nil, err
	}
	ra, lid, err := c.execAndCapture(ctx, sqlStr, true)
	if err != nil {
		return nil, err
	}
	return &pipeResult{rowsAffected: ra, lastInsertId: lid}, nil
}

func (c *pipeConn) Exec(query string, args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return c.ExecContext(context.Background(), query, named)
}

func (c *pipeConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	sqlStr, err := substitute(query, args)
	if err != nil {
		return nil, err
	}
	return c.queryAndCaptureMulti(ctx, sqlStr)
}

func (c *pipeConn) Query(query string, args []driver.Value) (driver.Rows, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return c.QueryContext(context.Background(), query, named)
}

func (c *pipeConn) Ping(ctx context.Context) error {
	return c.execNoResult(ctx, "SELECT 1")
}

func (c *pipeConn) CheckNamedValue(nv *driver.NamedValue) error {
	// Allow all; NamedValueChecker is not needed as we interpolate.
	return nil
}

// pipeStmt is a prepared statement (client-side ? substitution).
type pipeStmt struct {
	conn  *pipeConn
	query string
}

func (s *pipeStmt) Close() error { return nil }
func (s *pipeStmt) NumInput() int { return countPlaceholders(s.query) }

func (s *pipeStmt) Exec(args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.ExecContext(context.Background(), named)
}

func (s *pipeStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	sqlStr, err := substitute(s.query, args)
	if err != nil {
		return nil, err
	}
	ra, lid, err := s.conn.execAndCapture(ctx, sqlStr, true)
	if err != nil {
		return nil, err
	}
	return &pipeResult{rowsAffected: ra, lastInsertId: lid}, nil
}

func (s *pipeStmt) Query(args []driver.Value) (driver.Rows, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.QueryContext(context.Background(), named)
}

func (s *pipeStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	sqlStr, err := substitute(s.query, args)
	if err != nil {
		return nil, err
	}
	return s.conn.queryAndCaptureMulti(ctx, sqlStr)
}

// pipeRows implements driver.Rows. Stage 4: supports multiple result sets via NextResultSet.
type pipeRows struct {
	columns    []string
	data       []map[string]any
	pos        int
	resultSets [][]map[string]any
	colSets    [][]string
	resultIdx  int
}

func (r *pipeRows) Columns() []string { return r.columns }
func (r *pipeRows) Close() error      { return nil }

func (r *pipeRows) HasNextResultSet() bool {
	return r.resultIdx+1 < len(r.resultSets)
}

func (r *pipeRows) NextResultSet() error {
	if !r.HasNextResultSet() {
		return io.EOF
	}
	r.resultIdx++
	r.data = r.resultSets[r.resultIdx]
	r.columns = r.colSets[r.resultIdx]
	r.pos = -1
	return nil
}

func (r *pipeRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= len(r.columns) {
		return ""
	}
	// Stage 2: infer from first row value when available
	if len(r.data) > 0 {
		switch r.data[0][r.columns[index]].(type) {
		case int64:
			return "INTEGER"
		case float64:
			return "REAL"
		case string:
			return "TEXT"
		case []byte:
			return "BLOB"
		case nil:
			return "NULL"
		}
	}
	return ""
}
func (r *pipeRows) ColumnTypeNullable(index int) (nullable, ok bool) { return true, true }
func (r *pipeRows) ColumnTypeLength(index int) (length int64, ok bool) { return 0, false }
func (r *pipeRows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) { return 0, 0, false }
func (r *pipeRows) ColumnTypeScanType(index int) reflect.Type { return reflect.TypeOf((*interface{})(nil)).Elem() }
func (r *pipeRows) Next(dest []driver.Value) error {
	r.pos++
	if r.pos >= len(r.data) {
		return io.EOF
	}
	row := r.data[r.pos]
	for i, col := range r.columns {
		if i >= len(dest) {
			break
		}
		v := row[col]
		// Normalize json.Number to int64/float64.
		switch x := v.(type) {
		case json.Number:
			if n, err := x.Int64(); err == nil {
				v = n
			} else if f, err := x.Float64(); err == nil {
				v = f
			} else {
				v = string(x)
			}
		}
		dest[i] = v
	}
	return nil
}

// pipeResult implements driver.Result.
type pipeResult struct {
	rowsAffected int64
	lastInsertId int64
}

func (r *pipeResult) LastInsertId() (int64, error) { return r.lastInsertId, nil }
func (r *pipeResult) RowsAffected() (int64, error)  { return r.rowsAffected, nil }

// pipeTx implements driver.Tx.
type pipeTx struct{ conn *pipeConn }

func (tx *pipeTx) Commit() error   { return tx.conn.execNoResult(context.Background(), "COMMIT") }
func (tx *pipeTx) Rollback() error { return tx.conn.execNoResult(context.Background(), "ROLLBACK") }

// countPlaceholders counts ?, :name, @name, $name outside single-quoted literals.
func countPlaceholders(query string) int {
	n := 0
	inSingle := false
	for i := 0; i < len(query); i++ {
		c := query[i]
		if c == '\'' {
			if inSingle && i+1 < len(query) && query[i+1] == '\'' {
				i++
				continue
			}
			inSingle = !inSingle
			continue
		}
		if inSingle {
			continue
		}
		if c == '?' {
			n++
			continue
		}
		if c == ':' || c == '@' || c == '$' {
			if i+1 < len(query) && isIdentStart(query[i+1]) {
				j := i + 1
				for j < len(query) && isIdentChar(query[j]) {
					j++
				}
				n++
				i = j - 1
			}
		}
	}
	return n
}

func isIdentStart(c byte) bool { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' }
func isIdentChar(c byte) bool { return isIdentStart(c) || (c >= '0' && c <= '9') }

// substitute replaces ?, :name, @name, $name with SQLite literals, skipping literals.
func substitute(query string, args []driver.NamedValue) (string, error) {
	// Build named map and ordinal list.
	named := make(map[string]driver.NamedValue)
	var ordinals []driver.NamedValue
	for _, a := range args {
		if a.Name != "" {
			named[a.Name] = a
			// Also allow lookup with prefix stripped (driver may pass "name" for ":name")
			named[":"+a.Name] = a
			named["@"+a.Name] = a
			named["$"+a.Name] = a
		} else {
			ordinals = append(ordinals, a)
		}
	}
	// If driver used NamedValue with Name for ? positions (some callers), treat as ordinal in order.
	// Count expected to validate.
	expected := countPlaceholders(query)
	if expected != len(args) {
		// Allow mixture: if args contains named, count separately, but require total match.
		// For now enforce total.
		return "", fmt.Errorf("pipe-sqlite: argument count mismatch: query has %d placeholders, got %d args", expected, len(args))
	}
	var buf bytes.Buffer
	ordIdx := 0
	inSingle := false
	for i := 0; i < len(query); i++ {
		c := query[i]
		if c == '\'' {
			buf.WriteByte(c)
			if inSingle && i+1 < len(query) && query[i+1] == '\'' {
				buf.WriteByte(query[i+1])
				i++
				continue
			}
			inSingle = !inSingle
			continue
		}
		if inSingle {
			buf.WriteByte(c)
			continue
		}
		if c == '?' {
			if ordIdx >= len(ordinals) {
				return "", fmt.Errorf("pipe-sqlite: missing ordinal arg %d", ordIdx+1)
			}
			lit, err := toLiteral(ordinals[ordIdx].Value)
			if err != nil {
				return "", err
			}
			buf.WriteString(lit)
			ordIdx++
			continue
		}
		if c == ':' || c == '@' || c == '$' {
			if i+1 < len(query) && isIdentStart(query[i+1]) {
				j := i + 1
				for j < len(query) && isIdentChar(query[j]) {
					j++
				}
				key := query[i:j]
				name := key[1:]
				var nv driver.NamedValue
				var ok bool
				if nv, ok = named[key]; !ok {
					if nv, ok = named[name]; !ok {
						return "", fmt.Errorf("pipe-sqlite: missing named arg %q", key)
					}
				}
				lit, err := toLiteral(nv.Value)
				if err != nil {
					return "", err
				}
				buf.WriteString(lit)
				i = j - 1
				continue
			}
		}
		buf.WriteByte(c)
	}
	return buf.String(), nil
}

func toLiteral(v any) (string, error) {
	if v == nil {
		return "NULL", nil
	}
	switch x := v.(type) {
	case int:
		return strconv.FormatInt(int64(x), 10), nil
	case int8:
		return strconv.FormatInt(int64(x), 10), nil
	case int16:
		return strconv.FormatInt(int64(x), 10), nil
	case int32:
		return strconv.FormatInt(int64(x), 10), nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case uint:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint64:
		return strconv.FormatUint(x, 10), nil
	case float32:
		return formatFloat(float64(x)), nil
	case float64:
		return formatFloat(x), nil
	case bool:
		if x {
			return "1", nil
		}
		return "0", nil
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'", nil
	case []byte:
		if x == nil {
			return "NULL", nil
		}
		return "X'" + hex.EncodeToString(x) + "'", nil
	case time.Time:
		return "'" + x.UTC().Format(time.RFC3339Nano) + "'", nil
	default:
		// Check for driver.Valuer.
		if valuer, ok := v.(driver.Valuer); ok {
			val, err := valuer.Value()
			if err != nil {
				return "", err
			}
			return toLiteral(val)
		}
		// Handle utf8 string via fmt.
		// For unknown types, try stringer then fallback.
		s := fmt.Sprintf("%v", v)
		if utf8.ValidString(s) {
			return "'" + strings.ReplaceAll(s, "'", "''") + "'", nil
		}
		return "", fmt.Errorf("pipe-sqlite: unsupported arg type %T", v)
	}
}

func formatFloat(f float64) string {
	s := strconv.FormatFloat(f, 'g', -1, 64)
	// Ensure SQLite sees it as real, not integer, when integral.
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
}

// Ensure interfaces.
// SQLError is returned when sqlite3 writes to stderr. It preserves the
// raw text (e.g. "Parse error near line 1: no such table: foo") and
// exposes a parsed form. Use errors.As to inspect.
//
// The child's stderr is not JSON by default — sqlite3 prints plain text
// regardless of --json. SQLError can be marshaled to JSON via MarshalJSON
// so callers that want JSON can do json.Marshal(err).
type SQLError struct {
	Raw     string // full stderr line(s)
	Kind    string // "Parse", "Runtime", or ""
	Message string // without the "Parse error near line N:" prefix
}

func (e *SQLError) Error() string { return e.Raw }

func (e *SQLError) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{
		"error":   e.Raw,
		"kind":    e.Kind,
		"message": e.Message,
	})
}

var errLineRe = regexp.MustCompile(`^(Parse|Runtime) error near line \d+: (.*)`)

func newSQLError(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New(raw)
	}
	m := errLineRe.FindStringSubmatch(raw)
	if m != nil {
		return &SQLError{Raw: raw, Kind: m[1], Message: m[2]}
	}
	return &SQLError{Raw: raw}
}

// StderrJSON returns a JSON encoding of all buffered stderr lines for the
// current connection. It is safe to call from tests or from a wrapped
// driver error. For the common case, just inspect the returned error:
//
//	_, err := db.Exec("SELECT * FROM missing")
//	var qe *pipesqlite.SQLError
//	if errors.As(err, &qe) {
//	      j, _ := json.Marshal(qe)
//	      log.Println(string(j))
//	}
func StderrJSON(err error) string {
	if err == nil {
		return "null"
	}
	var qe *SQLError
	if errors.As(err, &qe) {
		b, _ := qe.MarshalJSON()
		return string(b)
	}
	b, _ := json.Marshal(map[string]string{"error": err.Error()})
	return string(b)
}


// --- quote mode transport (blob-safe) ---

func (c *pipeConn) execAndCaptureQuote(ctx context.Context, userSQL string, isExec bool) (int64, int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, 0, driver.ErrBadConn
	}
	if c.cmd.ProcessState != nil {
		return 0, 0, driver.ErrBadConn
	}
	c.clearStderr()
	sentinel := "SELECT '__pipe_exec__' AS _m, changes() AS _c, last_insert_rowid() AS _r"
	if !isExec {
		sentinel = "SELECT '__pipe_query__' AS _m"
	}
	userSQL = trimSpaceAndSemi(userSQL)
	if userSQL != "" {
		if _, err := io.WriteString(c.stdin, userSQL+";\n"); err != nil {
			return 0, 0, driver.ErrBadConn
		}
	}
	if _, err := io.WriteString(c.stdin, sentinel+";\n"); err != nil {
		return 0, 0, driver.ErrBadConn
	}
	// Quote mode: each SELECT prints rows as one logical line (may span physical lines for embedded newlines).
	// We read logical rows via readQuoteRow until sentinel.
	var rows [][]string // raw quote tokens per row
	sawSentinel := false
	var execRow []string
	for {
		ch := make(chan struct {
			line string
			err  error
		}, 1)
		go func() {
			line, err := readQuoteRow(c.stdout)
			ch <- struct {
				line string
				err  error
			}{line, err}
		}()
		select {
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		case res := <-ch:
			if res.err != nil {
				if res.err == io.EOF {
					if errText := c.drainStderr(); errText != "" {
						return 0, 0, newSQLError(errText)
					}
					return 0, 0, driver.ErrBadConn
				}
				if errText := c.drainStderr(); errText != "" {
					return 0, 0, newSQLError(errText)
				}
				return 0, 0, fmt.Errorf("pipe-sqlite quote read: %w", res.err)
			}
			toks := parseQuoteRow(res.line)
			// Detect sentinel: first token is quoted '__pipe_exec__' or '__pipe_query__'
			if len(toks) > 0 && (toks[0] == "'__pipe_exec__'" || toks[0] == "'__pipe_query__'") {
				sawSentinel = true
				execRow = toks
				// Check stderr after sentinel
				// small delay for stderr goroutine
				// use time.Sleep like json path
				time.Sleep(5 * time.Millisecond)
				if errText := c.drainStderr(); errText != "" {
					return 0, 0, newSQLError(errText)
				}
				break
			}
			rows = append(rows, toks)
		}
		if sawSentinel {
			break
		}
	}
	if !sawSentinel {
		return 0, 0, fmt.Errorf("pipe-sqlite: missing sentinel (quote)")
	}
	if isExec {
		// exec sentinel: '__pipe_exec__', changes, rowid
		if len(execRow) < 3 {
			return 0, 0, nil
		}
		cVal := quoteTokenToInt64(execRow[1])
		rVal := quoteTokenToInt64(execRow[2])
		return cVal, rVal, nil
	}
	return 0, 0, nil
}

func (c *pipeConn) queryAndCaptureQuote(ctx context.Context, userSQL string) ([]map[string]any, []string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, nil, driver.ErrBadConn
	}
	if c.cmd.ProcessState != nil {
		return nil, nil, driver.ErrBadConn
	}
	c.clearStderr()
	sentinel := "SELECT '__pipe_query__' AS _m"
	userSQL = trimSpaceAndSemi(userSQL)
	if userSQL == "" {
		return nil, nil, errEmptyQuery
	}
	// Use headers on to get column names for non-empty results.
	if _, err := io.WriteString(c.stdin, ".headers on\n"); err != nil {
		return nil, nil, driver.ErrBadConn
	}
	if _, err := io.WriteString(c.stdin, userSQL+";\n"); err != nil {
		return nil, nil, driver.ErrBadConn
	}
	if _, err := io.WriteString(c.stdin, ".headers off\n"); err != nil {
		return nil, nil, driver.ErrBadConn
	}
	if _, err := io.WriteString(c.stdin, sentinel+";\n"); err != nil {
		return nil, nil, driver.ErrBadConn
	}
	var dataRows []map[string]any
	var columns []string
	sawSentinel := false
	headerSeen := false
	for {
		ch := make(chan struct {
			line string
			err  error
		}, 1)
		go func() {
			line, err := readQuoteRow(c.stdout)
			ch <- struct {
				line string
				err  error
			}{line, err}
		}()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case res := <-ch:
			if res.err != nil {
				if res.err == io.EOF {
					if errText := c.drainStderr(); errText != "" {
						return nil, nil, newSQLError(errText)
					}
					return nil, nil, driver.ErrBadConn
				}
				if errText := c.drainStderr(); errText != "" {
					return nil, nil, newSQLError(errText)
				}
				return nil, nil, fmt.Errorf("pipe-sqlite quote read: %w", res.err)
			}
			toks := parseQuoteRow(res.line)
			// Sentinel header is '_m' alone.
			if len(toks) == 1 && toks[0] == "'_m'" {
				// Sentinel header from .headers on mode (unlikely because we turned off before sentinel)
				continue
			}
			if len(toks) > 0 && toks[0] == "'__pipe_query__'" {
				sawSentinel = true
				time.Sleep(5 * time.Millisecond)
				if errText := c.drainStderr(); errText != "" {
					return nil, nil, newSQLError(errText)
				}
				break
			}
			// First non-sentinel line after user SQL is header when headers on and data exists.
			if !headerSeen {
				headerSeen = true
				// This is header row like 'a','b','c' -> extract names without quotes.
				for _, tok := range toks {
					// Header tokens are quoted identifiers: 'a' -> a
					if len(tok) >= 2 && tok[0] == '\'' && tok[len(tok)-1] == '\'' {
						inner := tok[1 : len(tok)-1]
						inner = strings.ReplaceAll(inner, "''", "'")
						columns = append(columns, inner)
					} else {
						columns = append(columns, tok)
					}
				}
				continue
			}
			// Data row.
			if len(columns) == 0 {
				for i := range toks {
					columns = append(columns, "c"+strconv.Itoa(i))
				}
			}
			m := make(map[string]any, len(toks))
			for i, tok := range toks {
				if i < len(columns) {
					m[columns[i]] = tokenToValue(tok)
				}
			}
			dataRows = append(dataRows, m)
		}
		if sawSentinel {
			break
		}
	}
	if !sawSentinel {
		return nil, nil, errMissingSentinel
	}
	if dataRows == nil {
		dataRows = []map[string]any{}
	}
	return dataRows, columns, nil
}

func (c *pipeConn) queryAndCaptureQuoteMulti(ctx context.Context, userSQL string) (*pipeRows, error) {
	rows, cols, err := c.queryAndCaptureQuote(ctx, userSQL)
	if err != nil {
		return nil, err
	}
	pr := &pipeRows{columns: cols, data: rows, pos: -1}
	if rows != nil {
		pr.resultSets = [][]map[string]any{rows}
		pr.colSets = [][]string{cols}
	}
	return pr, nil
}

var errEmptyQuery = errStr("pipe-sqlite: empty query")
var errMissingSentinel = errStr("pipe-sqlite: missing sentinel")

type errStr string

func (e errStr) Error() string { return string(e) }

func trimSpaceAndSemi(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(s, ";")
	return strings.TrimSpace(s)
}

func quoteTokenToInt64(tok string) int64 {
	tok = strings.TrimSpace(tok)
	if tok == "NULL" {
		return 0
	}
	if i, err := strconv.ParseInt(tok, 10, 64); err == nil {
		return i
	}
	if f, err := strconv.ParseFloat(tok, 64); err == nil {
		return int64(f)
	}
	return 0
}

var (
	_ driver.Driver        = (*pipeDriver)(nil)
	_ driver.Connector     = (*dsnConnector)(nil)
	_ driver.Conn          = (*pipeConn)(nil)
	_ driver.Stmt          = (*pipeStmt)(nil)
	_ driver.Tx            = (*pipeTx)(nil)
	_ driver.Rows          = (*pipeRows)(nil)
	_ driver.Result        = (*pipeResult)(nil)
	_ driver.Pinger        = (*pipeConn)(nil)
	_ driver.ConnBeginTx   = (*pipeConn)(nil)
	_ driver.StmtExecContext  = (*pipeStmt)(nil)
	_ driver.StmtQueryContext = (*pipeStmt)(nil)
	_ driver.ExecerContext    = (*pipeConn)(nil)
	_ driver.QueryerContext   = (*pipeConn)(nil)
)

// Additional driver-level Exec/Query with NamedValue already on pipeConn above.
var _ driver.ExecerContext = (*pipeConn)(nil)
var _ driver.QueryerContext = (*pipeConn)(nil)

// Backup performs a hot backup via VACUUM INTO. Dest is a filesystem path
// that sqlite will write as a new database file. It is the pipe equivalent
// of the C backup API and of the sqlite3 .backup dot command.
func Backup(db *sql.DB, dest string) error {
	esc := strings.ReplaceAll(dest, "'", "''")
	_, err := db.Exec("VACUUM INTO '" + esc + "'")
	return err
}

// Pragma sets a pragma for this database. It is a thin wrapper over
// PRAGMA <name> = <value> and is provided for interactive use.
func Pragma(db *sql.DB, name, value string) error {
	_, err := db.Exec("PRAGMA " + name + " = " + value)
	return err
}
