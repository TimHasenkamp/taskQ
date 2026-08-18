// Package dashboard serves the TaskQ web UI: server-rendered pages
// (html/template) that work without JavaScript, progressively enhanced with
// live updates over Server-Sent Events. All assets are embedded — no Node,
// no npm, no build step.
//
// The dashboard is unauthenticated by design (a development/operations
// tool). Bind it to localhost or put it behind a reverse proxy with auth.
package dashboard

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"time"
	"unicode/utf8"

	taskq "github.com/taskq-go/taskq"
)

//go:embed templates static
var content embed.FS

// Config tunes the dashboard.
type Config struct {
	// RefreshInterval is the SSE push cadence (default 2s).
	RefreshInterval time.Duration
	// Logger receives structured logs (default slog.Default()).
	Logger *slog.Logger
}

type server struct {
	insp    *taskq.Inspector
	log     *slog.Logger
	refresh time.Duration
	tmpl    map[string]*template.Template
}

// New returns an http.Handler serving the dashboard backed by insp.
func New(insp *taskq.Inspector, cfg Config) (http.Handler, error) {
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = 2 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &server{
		insp:    insp,
		log:     cfg.Logger.With("component", "taskq-dashboard"),
		refresh: cfg.RefreshInterval,
		tmpl:    make(map[string]*template.Template),
	}

	funcs := template.FuncMap{
		"short":   shortID,
		"clock":   clock,
		"dur":     humanDur,
		"payload": payloadPreview,
	}
	for _, page := range []string{"index", "jobs", "dead"} {
		t, err := template.New("layout.html").Funcs(funcs).
			ParseFS(content, "templates/layout.html", "templates/"+page+".html")
		if err != nil {
			return nil, fmt.Errorf("dashboard: parse templates: %w", err)
		}
		s.tmpl[page] = t
	}

	static, err := fs.Sub(content, "static")
	if err != nil {
		return nil, fmt.Errorf("dashboard: embed: %w", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /jobs", s.handleJobs)
	mux.HandleFunc("GET /dead", s.handleDead)
	mux.HandleFunc("POST /dead/retry", s.handleDeadRetry)
	mux.HandleFunc("POST /dead/delete", s.handleDeadDelete)
	mux.HandleFunc("GET /events", s.handleEvents)
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServerFS(static)))
	return mux, nil
}

// --- pages ---

type pageData struct {
	Page    string
	Now     time.Time
	Queues  []*taskq.QueueStats
	Workers []*taskq.WorkerInfo
	Totals  totals
	Active  []*taskq.TaskInfo
	Recent  []*taskq.TaskInfo
	Dead    []*taskq.TaskInfo
	Error   string
}

type totals struct {
	Pending, Scheduled, Retry, Active, Dead int64
	Processed, Failed                       int64
	AvgDuration                             time.Duration
}

func sum(queues []*taskq.QueueStats) totals {
	var t totals
	var durWeighted int64
	for _, q := range queues {
		t.Pending += q.Pending
		t.Scheduled += q.Scheduled
		t.Retry += q.Retry
		t.Active += q.Active
		t.Dead += q.Dead
		t.Processed += q.Processed
		t.Failed += q.Failed
		durWeighted += int64(q.AvgDuration) * q.Processed
	}
	if t.Processed > 0 {
		t.AvgDuration = time.Duration(durWeighted / t.Processed)
	}
	return t
}

func (s *server) render(w http.ResponseWriter, page string, data *pageData) {
	data.Page = page
	data.Now = time.Now()
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.tmpl[page].ExecuteTemplate(w, "layout.html", data); err != nil {
		s.log.Error("template execution failed", "page", page, "error", err)
	}
}

func (s *server) handleIndex(w http.ResponseWriter, r *http.Request) {
	data := &pageData{}
	queues, err := s.insp.Queues(r.Context())
	if err == nil {
		data.Queues = queues
		data.Totals = sum(queues)
		data.Workers, err = s.insp.Workers(r.Context())
	}
	if err != nil {
		data.Error = err.Error()
	}
	s.render(w, "index", data)
}

func (s *server) handleJobs(w http.ResponseWriter, r *http.Request) {
	data := &pageData{}
	active, err := s.insp.ActiveTasks(r.Context())
	if err == nil {
		data.Active = active
		data.Recent, err = s.insp.RecentTasks(r.Context(), 50)
	}
	if err != nil {
		data.Error = err.Error()
	}
	s.render(w, "jobs", data)
}

func (s *server) handleDead(w http.ResponseWriter, r *http.Request) {
	data := &pageData{}
	dead, err := s.insp.AllDeadTasks(r.Context(), 200)
	if err != nil {
		data.Error = err.Error()
	}
	data.Dead = dead
	s.render(w, "dead", data)
}

func (s *server) deadAction(w http.ResponseWriter, r *http.Request, verb string,
	action func(ctx context.Context, queue, id string) error) {
	queue, id := r.FormValue("queue"), r.FormValue("id")
	if queue == "" || id == "" {
		http.Error(w, "queue and id are required", http.StatusBadRequest)
		return
	}
	if err := action(r.Context(), queue, id); err != nil {
		s.log.Error("dead-letter action failed", "action", verb, "task_id", id, "error", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.log.Info("dead-letter action", "action", verb, "task_id", id, "queue", queue)
	http.Redirect(w, r, "/dead", http.StatusSeeOther)
}

func (s *server) handleDeadRetry(w http.ResponseWriter, r *http.Request) {
	s.deadAction(w, r, "retry", s.insp.RetryDead)
}

func (s *server) handleDeadDelete(w http.ResponseWriter, r *http.Request) {
	s.deadAction(w, r, "delete", s.insp.DeleteDead)
}

// --- SSE ---

type snapshot struct {
	At      int64        `json:"at"` // unix ms
	Queues  []queueJSON  `json:"queues"`
	Workers []workerJSON `json:"workers"`
	Totals  totalsJSON   `json:"totals"`
	Active  []taskJSON   `json:"active"`
	Recent  []taskJSON   `json:"recent"`
}

type queueJSON struct {
	Queue     string `json:"queue"`
	Pending   int64  `json:"pending"`
	Scheduled int64  `json:"scheduled"`
	Retry     int64  `json:"retry"`
	Active    int64  `json:"active"`
	Dead      int64  `json:"dead"`
	Processed int64  `json:"processed"`
	Failed    int64  `json:"failed"`
	AvgMs     int64  `json:"avg_ms"`
}

type workerJSON struct {
	ID     string `json:"id"`
	Host   string `json:"host"`
	Queues string `json:"queues"`
	Conc   int    `json:"concurrency"`
	Active int    `json:"active"`
}

type totalsJSON struct {
	Pending   int64 `json:"pending"`
	Scheduled int64 `json:"scheduled"`
	Retry     int64 `json:"retry"`
	Active    int64 `json:"active"`
	Dead      int64 `json:"dead"`
	Processed int64 `json:"processed"`
	Failed    int64 `json:"failed"`
	AvgMs     int64 `json:"avg_ms"`
}

type taskJSON struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Queue   string `json:"queue"`
	State   string `json:"state"`
	Retried int    `json:"retried"`
	Max     int    `json:"max_retry"`
	DurMs   int64  `json:"dur_ms"`
	Err     string `json:"err"`
}

func toTaskJSON(ts []*taskq.TaskInfo) []taskJSON {
	out := make([]taskJSON, 0, len(ts))
	for _, t := range ts {
		out = append(out, taskJSON{
			ID: t.ID, Type: t.Type, Queue: t.Queue, State: t.State,
			Retried: t.Retried, Max: t.MaxRetry,
			DurMs: t.Duration().Milliseconds(), Err: t.LastError,
		})
	}
	return out
}

func (s *server) buildSnapshot(ctx context.Context) (*snapshot, error) {
	queues, err := s.insp.Queues(ctx)
	if err != nil {
		return nil, err
	}
	workers, err := s.insp.Workers(ctx)
	if err != nil {
		return nil, err
	}
	active, err := s.insp.ActiveTasks(ctx)
	if err != nil {
		return nil, err
	}
	recent, err := s.insp.RecentTasks(ctx, 30)
	if err != nil {
		return nil, err
	}
	t := sum(queues)
	snap := &snapshot{
		At: time.Now().UnixMilli(),
		Totals: totalsJSON{
			Pending: t.Pending, Scheduled: t.Scheduled, Retry: t.Retry,
			Active: t.Active, Dead: t.Dead, Processed: t.Processed,
			Failed: t.Failed, AvgMs: t.AvgDuration.Milliseconds(),
		},
		Active: toTaskJSON(active),
		Recent: toTaskJSON(recent),
	}
	for _, q := range queues {
		snap.Queues = append(snap.Queues, queueJSON{
			Queue: q.Queue, Pending: q.Pending, Scheduled: q.Scheduled,
			Retry: q.Retry, Active: q.Active, Dead: q.Dead,
			Processed: q.Processed, Failed: q.Failed,
			AvgMs: q.AvgDuration.Milliseconds(),
		})
	}
	for _, w := range workers {
		snap.Workers = append(snap.Workers, workerJSON{
			ID: w.ID, Host: w.Host, Queues: w.Queues,
			Conc: w.Concurrency, Active: w.Active,
		})
	}
	return snap, nil
}

func (s *server) handleEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ticker := time.NewTicker(s.refresh)
	defer ticker.Stop()
	for {
		snap, err := s.buildSnapshot(r.Context())
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			s.log.Warn("snapshot failed", "error", err)
			fmt.Fprintf(w, "event: err\ndata: %q\n\n", err.Error())
		} else {
			buf, err := json.Marshal(snap)
			if err != nil {
				s.log.Error("snapshot marshal failed", "error", err)
				return
			}
			fmt.Fprintf(w, "data: %s\n\n", buf)
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
		}
	}
}

// --- template helpers ---

func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func clock(t time.Time) string {
	if t.IsZero() {
		return "–"
	}
	return t.Local().Format("15:04:05")
}

func humanDur(d time.Duration) string {
	switch {
	case d <= 0:
		return "–"
	case d < time.Second:
		return fmt.Sprintf("%dms", d.Milliseconds())
	case d < time.Minute:
		return fmt.Sprintf("%.1fs", d.Seconds())
	default:
		return d.Round(time.Second).String()
	}
}

// payloadPreview renders a payload for inspection: as text if it is valid
// UTF-8, hex-ish otherwise.
func payloadPreview(p []byte) string {
	if len(p) == 0 {
		return "(empty)"
	}
	if utf8.Valid(p) {
		return string(p)
	}
	return fmt.Sprintf("(%d bytes binary) % x", len(p), truncate(p, 256))
}

func truncate(p []byte, n int) []byte {
	if len(p) > n {
		return p[:n]
	}
	return p
}
