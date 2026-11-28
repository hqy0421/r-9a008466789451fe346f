package pool

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/sanjeepan23/pgmux/internal/config"
	"github.com/sanjeepan23/pgmux/internal/metrics"
)

// backend is the adopted configuration: the generation the pools serve.
type backend struct {
	gen    uint64
	cfg    *config.Config
	dialer *Dialer
	since  time.Time
}

// stagedBackend is a prepared backend configuration that failed validation and was
// never adopted. The admin API shows it so that operators can tell a prepared
// config apart from the one that is actually in effect.
type stagedBackend struct {
	addr    string
	sslMode string
	err     string
	when    time.Time
}

// BackendInfo describes the adopted backend generation.
type BackendInfo struct {
	Generation uint64    `json:"generation"`
	Addr       string    `json:"addr"`
	SSLMode    string    `json:"sslmode"`
	Since      time.Time `json:"since"`
}

// StagedInfo describes a prepared backend config that was not adopted.
type StagedInfo struct {
	Addr    string    `json:"addr"`
	SSLMode string    `json:"sslmode"`
	State   string    `json:"state"` // "failed": validation did not pass
	Error   string    `json:"error"`
	Since   time.Time `json:"since"`
}

// BackendStatus reports the adopted backend and, if any, the last staged one.
type BackendStatus struct {
	Active BackendInfo `json:"active"`
	Staged *StagedInfo `json:"staged,omitempty"`
}

// Manager owns all pools and the backend generation they serve.
type Manager struct {
	mu     sync.Mutex
	pools  map[Key]*Pool
	cur    backend
	staged *stagedBackend
}

// NewManager returns a Manager that dials servers with d.
func NewManager(cfg *config.Config, d *Dialer) *Manager {
	m := &Manager{pools: map[Key]*Pool{}}
	m.cur = backend{gen: 1, cfg: cfg, dialer: d, since: time.Now()}
	return m
}

// Dialer returns the dialer of the adopted generation.
func (m *Manager) Dialer() *Dialer {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cur.dialer
}

// BackendChanged reports if d points at a different backend than the adopted one.
// The backend identity is the address and the SSL mode; dialer-only changes such
// as connect_timeout do not start a new generation.
func (m *Manager) BackendChanged(d *Dialer) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return d.Addr != m.cur.dialer.Addr || d.SSLMode != m.cur.dialer.SSLMode
}

// NoteStaged records that a prepared backend config failed validation, so the
// admin API can show it next to the generation that is actually in effect.
func (m *Manager) NoteStaged(d *Dialer, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.staged = &stagedBackend{addr: d.Addr, sslMode: d.SSLMode, err: err.Error(), when: time.Now()}
}

// BackendStatus returns the adopted backend and the last staged one, if any.
func (m *Manager) BackendStatus() BackendStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := BackendStatus{Active: BackendInfo{
		Generation: m.cur.gen,
		Addr:       m.cur.dialer.Addr,
		SSLMode:    m.cur.dialer.SSLMode,
		Since:      m.cur.since,
	}}
	if m.staged != nil {
		s.Staged = &StagedInfo{
			Addr:    m.staged.addr,
			SSLMode: m.staged.sslMode,
			State:   "failed",
			Error:   m.staged.err,
			Since:   m.staged.when,
		}
	}
	return s
}

// Get returns the pool for key and creates it if needed. The login is used only when the pool is new.
func (m *Manager) Get(key Key, login Login) *Pool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.pools[key]; ok {
		return p
	}
	p := newPool(key, m.cur.cfg.PoolFor(key.Database), login, m.cur.dialer, m.cur.gen)
	m.pools[key] = p
	return p
}

// Pools returns all pools sorted by user and database.
func (m *Manager) Pools() []*Pool {
	m.mu.Lock()
	out := make([]*Pool, 0, len(m.pools))
	for _, p := range m.pools {
		out = append(out, p)
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key.User != out[j].Key.User {
			return out[i].Key.User < out[j].Key.User
		}
		return out[i].Key.Database < out[j].Key.Database
	})
	return out
}

// Reload applies a new config and dialer to all pools. When the dialer points at a
// different backend, the generation advances: pools rotate to the new backend, so
// new transactions dial the new address while old-generation connections finish
// their transactions and close. The caller must validate a new backend first;
// Reload adopts whatever it gets and clears the staged record.
func (m *Manager) Reload(cfg *config.Config, d *Dialer) {
	m.mu.Lock()
	if d == nil {
		d = m.cur.dialer
	}
	rotate := d.Addr != m.cur.dialer.Addr || d.SSLMode != m.cur.dialer.SSLMode
	if rotate {
		m.cur = backend{gen: m.cur.gen + 1, cfg: cfg, dialer: d, since: time.Now()}
	} else {
		m.cur.cfg = cfg
		m.cur.dialer = d
	}
	m.staged = nil
	gen, dialer := m.cur.gen, m.cur.dialer
	pools := make([]*Pool, 0, len(m.pools))
	for _, p := range m.pools {
		pools = append(pools, p)
	}
	m.mu.Unlock()

	for _, p := range pools {
		if rotate {
			p.Rotate(gen, dialer)
		} else {
			p.SetDialer(dialer)
		}
		p.Resize(cfg.PoolFor(p.Key.Database))
	}
}

// Run does pool maintenance once a second until ctx ends.
func (m *Manager) Run(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for _, p := range m.Pools() {
				p.maintain(ctx)
			}
		}
	}
}

// Close closes idle connections and stops all pools from handing out connections.
func (m *Manager) Close() {
	for _, p := range m.Pools() {
		p.close()
	}
}

// MetricStats returns pool snapshots for the Prometheus gauges.
func (m *Manager) MetricStats() []metrics.PoolStat {
	pools := m.Pools()
	out := make([]metrics.PoolStat, 0, len(pools))
	for _, p := range pools {
		s := p.Stats()
		out = append(out, metrics.PoolStat{
			User: s.User, Database: s.Database, Mode: s.Mode,
			ClientsActive: s.Clients, ClientsWaiting: s.ClientsWaiting,
			ServersActive: s.ServersActive, ServersIdle: s.ServersIdle, MaxSize: s.MaxSize,
		})
	}
	return out
}
