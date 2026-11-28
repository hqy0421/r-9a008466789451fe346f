package pool

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/sanjeepan23/pgmux/internal/config"
)

func newTestManager(t *testing.T, srv *fakeServer) *Manager {
	t.Helper()
	cfg := config.Default()
	cfg.PoolMode = config.ModeTransaction
	m := NewManager(cfg, srv.dialer(t))
	t.Cleanup(m.Close)
	return m
}

func TestManagerReloadAdvancesGenerationOnBackendChange(t *testing.T) {
	srvA := newFakeServer(t)
	srvB := newFakeServer(t)
	m := newTestManager(t, srvA)

	p := m.Get(Key{User: "u", Database: "db"}, Login{User: "u"})
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p.Release(c)

	// A reload with the same backend keeps the generation and the idle connection.
	m.Reload(config.Default(), srvA.dialer(t))
	if got := m.BackendStatus().Active.Generation; got != 1 {
		t.Fatalf("generation = %d, want 1 after a same-backend reload", got)
	}
	if s := p.Stats(); s.Generation != 1 || s.ServersIdle != 1 {
		t.Fatalf("same-backend reload disturbed the pool: %+v", s)
	}

	// A reload with a new backend advances the generation and rotates the pool.
	m.Reload(config.Default(), srvB.dialer(t))
	st := m.BackendStatus()
	if st.Active.Generation != 2 || st.Active.Addr != srvB.ln.Addr().String() {
		t.Fatalf("active backend = %+v, want generation 2 at %s", st.Active, srvB.ln.Addr())
	}
	if s := p.Stats(); s.Generation != 2 || s.ServersIdle != 0 {
		t.Fatalf("pool did not rotate: %+v", s)
	}
	c2, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p.Release(c2)
	if srvB.dials.Load() != 1 {
		t.Fatalf("pool did not dial the new backend: dials = %d", srvB.dials.Load())
	}
}

func TestManagerStagedBackendVisibleUntilAdopted(t *testing.T) {
	srvA := newFakeServer(t)
	srvB := newFakeServer(t)
	m := newTestManager(t, srvA)
	m.Get(Key{User: "u", Database: "db"}, Login{User: "u"})

	// A prepared config that fails validation is recorded but not adopted.
	dead := newFakeServer(t)
	d := dead.dialer(t)
	dead.close()
	m.NoteStaged(d, errors.New("dial tcp: connection refused"))

	st := m.BackendStatus()
	if st.Active.Generation != 1 || st.Active.Addr != srvA.ln.Addr().String() {
		t.Fatalf("active backend moved after a failed validation: %+v", st.Active)
	}
	if st.Staged == nil || st.Staged.State != "failed" || st.Staged.Addr != d.Addr {
		t.Fatalf("staged backend not visible: %+v", st.Staged)
	}

	// A successful reload adopts the new backend and clears the staged record.
	m.Reload(config.Default(), srvB.dialer(t))
	st = m.BackendStatus()
	if st.Active.Generation != 2 || st.Active.Addr != srvB.ln.Addr().String() {
		t.Fatalf("active backend = %+v, want generation 2 at %s", st.Active, srvB.ln.Addr())
	}
	if st.Staged != nil {
		t.Fatalf("staged record not cleared after adoption: %+v", st.Staged)
	}
}

func TestManagerBackendChanged(t *testing.T) {
	srv := newFakeServer(t)
	m := newTestManager(t, srv)

	same, err := NewDialer("127.0.0.1", mustPort(t, srv), "disable", "", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if m.BackendChanged(same) {
		t.Fatal("same address with a different connect_timeout counts as a backend change")
	}
	other, err := NewDialer("127.0.0.1", mustPort(t, srv)+1, "disable", "", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !m.BackendChanged(other) {
		t.Fatal("a different port was not seen as a backend change")
	}
}

func mustPort(t *testing.T, srv *fakeServer) int {
	t.Helper()
	_, port, _ := net.SplitHostPort(srv.ln.Addr().String())
	var p int
	for _, ch := range port {
		p = p*10 + int(ch-'0')
	}
	return p
}
