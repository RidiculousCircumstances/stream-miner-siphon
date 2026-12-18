package observation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/durablefs"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
)

const limit = 96

type Delivery struct {
	Installation string    `json:"installation,omitempty"`
	ID           int       `json:"delivery_id"`
	Dataset      string    `json:"dataset,omitempty"`
	Size         int64     `json:"size,omitempty"`
	Path         string    `json:"path,omitempty"`
	State        string    `json:"state"`
	Reason       string    `json:"reason,omitempty"`
	Time         time.Time `json:"time"`
}

type Snapshot struct {
	Journal       *pendingack.Diagnostics `json:"journal,omitempty"`
	UpdatedAt     time.Time               `json:"updated_at"`
	Applied       config.LocalPaths       `json:"applied"`
	Sink          string                  `json:"sink"`
	ConfigVersion int                     `json:"config_version"`
	Connection    string                  `json:"connection"`
	PID           int                     `json:"pid"`
	LastAccepted  time.Time               `json:"last_accepted"`
	Deliveries    []Delivery              `json:"deliveries"`
}

type Observer struct {
	mu    sync.Mutex
	state Snapshot
	path  string
}

func New(c config.Config) *Observer {
	previous, _ := Load(c.StatePath)
	previous.Applied = c.LocalPaths()
	previous.Applied.ControlPlaneURL = ""
	previous.PID, previous.Connection = os.Getpid(), "connecting"
	for i, delivery := range previous.Deliveries {
		if delivery.State == "downloading" {
			previous.Deliveries[i].State = "interrupted"
		}
	}
	return &Observer{path: StatusPath(c.StatePath), state: previous}
}

func StatusPath(state string) string {
	return state + ".status.json"
}

func Load(state string) (Snapshot, error) {
	path := StatusPath(state)
	var snapshot Snapshot
	info, err := os.Stat(path)
	if err != nil {
		return snapshot, err
	}
	if info.Size() > 512*1024 {
		return snapshot, fmt.Errorf("runtime status exceeds its size limit")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return snapshot, err
	}
	err = json.Unmarshal(data, &snapshot)
	return snapshot, err
}

func (o *Observer) Applied(c config.Config, version int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.state.Applied = c.LocalPaths()
	o.state.Applied.ControlPlaneURL = ""
	o.state.Sink, o.state.ConfigVersion = c.Sink, version
	o.state.Connection = "connected"
}

func (o *Observer) Offline() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.state.Connection = "unavailable"
}

func (o *Observer) Flush() {
	o.mu.Lock()
	value := o.state
	value.Deliveries = slices.Clone(o.state.Deliveries)
	value.UpdatedAt = time.Now()
	o.mu.Unlock()
	if raw, err := json.Marshal(value); err == nil {
		_ = durablefs.Write(o.path, raw, 0o600)
	}
}

func (o *Observer) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.Flush()
		}
	}
}

type Handler struct {
	slog.Handler
	Observer *Observer
}

func (h Handler) Handle(ctx context.Context, rec slog.Record) error {
	if rec.Message == "siphon_journal" {
		rec.Attrs(func(a slog.Attr) bool {
			if d, ok := a.Value.Any().(pendingack.Diagnostics); ok {
				h.Observer.mu.Lock()
				h.Observer.state.Journal = &d
				h.Observer.mu.Unlock()
			}
			return true
		})
	}

	if rec.Message == "siphon_event" || rec.Message == "siphon_delivery" {
		h.Observer.record(rec)
	}
	if h.Handler == nil {
		return errors.New("missing log handler")
	}
	return h.Handler.Handle(ctx, rec)
}

func (o *Observer) record(rec slog.Record) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var observed Delivery
	var operation, outcome string
	rec.Attrs(func(attr slog.Attr) bool {
		switch attr.Key {
		case "delivery_id":
			observed.ID = int(attr.Value.Int64())
		case "installation":
			observed.Installation = attr.Value.String()
		case "dataset":
			observed.Dataset = boundedText(attr.Value.String())
		case "size_bytes":
			observed.Size = attr.Value.Int64()
		case "path":
			observed.Path = boundedText(attr.Value.String())
		case "operation":
			operation = attr.Value.String()
		case "outcome":
			outcome = attr.Value.String()
		case "reason":
			observed.Reason = boundedText(attr.Value.String())
		}
		return true
	})
	if observed.ID <= 0 {
		return
	}
	observed.Time = rec.Time
	found := slices.IndexFunc(o.state.Deliveries, func(d Delivery) bool {
		return d.ID == observed.ID && (observed.Installation == "" || d.Installation == "" || d.Installation == observed.Installation)
	})
	if found >= 0 {
		prev := o.state.Deliveries[found]
		if observed.Installation == "" {
			observed.Installation = prev.Installation
		}
		if observed.Dataset == "" {
			observed.Dataset = prev.Dataset
		}
		if observed.Size == 0 {
			observed.Size = prev.Size
		}
		if observed.Path == "" {
			observed.Path = prev.Path
		}
		observed.State = prev.State
		o.state.Deliveries = slices.Delete(o.state.Deliveries, found, found+1)
	}
	switch {
	case operation == "ack" && outcome == "success":
		observed.State = "accepted"
	case operation == "ack" && outcome == "error":
		observed.State = "awaiting_ack"
	case operation == "reject" && outcome == "success":
		observed.State = "rejected"
	case operation == "sink_write" && outcome == "success" || operation == "persisted":
		observed.State = "awaiting_ack"
		o.state.LastAccepted = rec.Time
	case operation == "sink_write" && outcome == "error":
		observed.State = "save_error"
	case outcome == "error":
		observed.State = "error"
	case operation == "transfer":
		observed.State = "downloading"
	}
	o.state.Deliveries = append([]Delivery{observed}, o.state.Deliveries...)
	if len(o.state.Deliveries) > limit {
		for i := len(o.state.Deliveries) - 1; i >= 0; i-- {
			if o.state.Deliveries[i].State != "downloading" || i == 0 {
				o.state.Deliveries = slices.Delete(o.state.Deliveries, i, i+1)
				break
			}
		}
	}
}

func boundedText(s string) string {
	runes := []rune(s)
	return strings.Map(func(r rune) rune {
		if r < 32 || r == 127 {
			return -1
		}
		return r
	}, string(runes[:min(len(runes), 512)]))
}
