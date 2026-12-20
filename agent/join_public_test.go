package agent

import (
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// joiningAgent is a fresh node about to join the cluster served at url.
func joiningAgent(t *testing.T, url, token string, public bool) *Agent {
	t.Helper()
	a := &Agent{
		hwid:            "laptop-bbbbbbbbbbbb",
		hostname:        "laptop",
		apiPort:         6880,
		joinURL:         url,
		joinToken:       token,
		publicPinnedOff: !public,
		state:           NewState(),
		stateMu:         sync.RWMutex{},
		dataDir:         t.TempDir(),
		composeDir:      t.TempDir(),
		hostsFile:       t.TempDir() + "/hosts",
	}
	a.setWarpIP("100.96.0.42") // already on the mesh: join doesn't configure WARP
	return a
}

func mintJoinToken(a *Agent, id string) {
	a.stateMu.Lock()
	a.state.JoinTokens[id] = &JoinToken{ID: id, CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}
	a.stateMu.Unlock()
}

// A node started with JETTY_PUBLIC=false joins with its public connector
// already switched off, even though the cluster has a tunnel token - so it
// never takes public traffic, not even before an operator could react.
func TestJoin_PublicFalseJoinsWithTunnelDisabled(t *testing.T) {
	cluster := e2eAgent(t)
	cluster.state.CFToken = "cluster-tunnel-token"
	mintJoinToken(cluster, "tok-device")
	srv := httptest.NewServer(mountRoutes(cluster))
	defer srv.Close()

	laptop := joiningAgent(t, srv.URL, "tok-device", false)
	if err := laptop.joinCluster(); err != nil {
		t.Fatalf("join: %v", err)
	}

	laptop.stateMu.RLock()
	disabled, token := laptop.state.CFTunnelDisabled, laptop.state.CFToken
	laptop.stateMu.RUnlock()
	if token != "cluster-tunnel-token" {
		t.Errorf("joiner should still know the cluster token (to re-enable later), got %q", token)
	}
	if !disabled {
		t.Fatal("JETTY_PUBLIC=false must join with CFTunnelDisabled=true")
	}
	if laptop.isTunnelRunning() {
		t.Fatal("cloudflared must not be running on a JETTY_PUBLIC=false node")
	}

	// The cluster still lists the laptop as an ordinary peer: it is on the
	// mesh and reachable, just not public.
	cluster.stateMu.RLock()
	_, ok := cluster.state.Peers["laptop-bbbbbbbbbbbb"]
	cluster.stateMu.RUnlock()
	if !ok {
		t.Fatal("joiner should be registered as a peer")
	}
}

// Without JETTY_PUBLIC=false nothing changes: the flag stays off. (The
// connector start itself isn't exercised here - it needs the binary.)
func TestJoin_PublicDefaultLeavesTunnelEnabled(t *testing.T) {
	cluster := e2eAgent(t) // no CFToken: join won't try to start cloudflared
	mintJoinToken(cluster, "tok-server")
	srv := httptest.NewServer(mountRoutes(cluster))
	defer srv.Close()

	node := joiningAgent(t, srv.URL, "tok-server", true)
	if err := node.joinCluster(); err != nil {
		t.Fatalf("join: %v", err)
	}
	node.stateMu.RLock()
	defer node.stateMu.RUnlock()
	if node.state.CFTunnelDisabled {
		t.Fatal("default join must leave the public connector enabled")
	}
}

func TestEnvEnabled(t *testing.T) {
	for _, c := range []struct {
		val  string
		def  bool
		want bool
	}{
		{"", true, true}, {"", false, false},
		{"false", true, false}, {"FALSE", true, false}, {"0", true, false}, {"no", true, false}, {"off", true, false},
		{"true", false, true}, {"1", false, true}, {"yes", false, true},
	} {
		t.Setenv("JETTY_TEST_TOGGLE", c.val)
		if got := envEnabled("JETTY_TEST_TOGGLE", c.def); got != c.want {
			t.Errorf("envEnabled(%q, def=%v) = %v, want %v", c.val, c.def, got, c.want)
		}
	}
}
