package app

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/sanjeepan23/pgmux/internal/protocol"
)

// probeServer answers Postgres startup messages, which is all a backend probe needs.
type probeServer struct {
	ln net.Listener
}

func newProbeServer(t *testing.T) *probeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &probeServer{ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				rd := protocol.NewReader(c, 0)
				wr := protocol.NewWriter(c)
				if _, err := rd.ReadStartup(); err != nil {
					return
				}
				_ = wr.Write(&pgproto3.AuthenticationOk{})
				_ = wr.WriteRaw(protocol.ReadyForQuery('I'))
				_ = wr.Flush()
			}()
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return s
}

func (s *probeServer) port() int {
	return s.ln.Addr().(*net.TCPAddr).Port
}

// deadPort returns a port that nothing listens on.
func deadPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	return port
}

func writeConfig(t *testing.T, path string, port int) {
	t.Helper()
	cfg := fmt.Sprintf(`listen: 127.0.0.1:0
admin_listen: ""
auth:
  method: trust
server:
  host: 127.0.0.1
  port: %d
  sslmode: disable
  connect_timeout: 1s
`, port)
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReloadValidatesBackendBeforeAdopting(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pgmux.yaml")
	oldBackend := newProbeServer(t)
	writeConfig(t, path, oldBackend.port())

	a, err := Start(path, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(2 * time.Second)

	st := a.Manager.BackendStatus()
	if st.Active.Generation != 1 || st.Staged != nil {
		t.Fatalf("after start: %+v", st)
	}

	// A reload to a backend that does not answer must not advance the generation.
	writeConfig(t, path, deadPort(t))
	if err := a.Reload(); err == nil || !strings.Contains(err.Error(), "failed validation") {
		t.Fatalf("reload err = %v, want a validation error", err)
	}
	st = a.Manager.BackendStatus()
	if st.Active.Generation != 1 || !strings.HasSuffix(st.Active.Addr, fmt.Sprintf(":%d", oldBackend.port())) {
		t.Fatalf("generation advanced on a failed validation: %+v", st.Active)
	}
	if st.Staged == nil || st.Staged.State != "failed" {
		t.Fatalf("staged config not visible to operators: %+v", st.Staged)
	}

	// A reload to a live backend is validated and adopted.
	newBackend := newProbeServer(t)
	writeConfig(t, path, newBackend.port())
	if err := a.Reload(); err != nil {
		t.Fatal(err)
	}
	st = a.Manager.BackendStatus()
	if st.Active.Generation != 2 || !strings.HasSuffix(st.Active.Addr, fmt.Sprintf(":%d", newBackend.port())) {
		t.Fatalf("new backend not adopted: %+v", st.Active)
	}
	if st.Staged != nil {
		t.Fatalf("staged record not cleared after adoption: %+v", st.Staged)
	}
}
