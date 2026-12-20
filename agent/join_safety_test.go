package agent

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func safetyAgent(t *testing.T, public bool) *Agent {
	t.Helper()
	a := &Agent{
		hwid:            "palmer-cccccccccccc",
		hostname:        "palmer",
		publicPinnedOff: !public,
		state:           NewState(),
		stateMu:         sync.RWMutex{},
		dataDir:         t.TempDir(),
		composeDir:      t.TempDir(),
		hostsFile:       t.TempDir() + "/hosts",
	}
	return a
}

// --- JETTY_PUBLIC=false holds on every start and against the toggle ---

func TestEnforcePublicSetting_OldStateCannotTurnItOn(t *testing.T) {
	a := safetyAgent(t, false)
	a.state.CFToken = "old-cluster-token" // e.g. a months-old state.json
	a.state.CFTunnelDisabled = false
	a.enforcePublicSetting()
	if !a.state.CFTunnelDisabled {
		t.Fatal("JETTY_PUBLIC=false must switch the connector off at start, whatever the saved state says")
	}
	if err := a.startCloudflared(); err != nil || a.isTunnelRunning() {
		t.Fatalf("cloudflared must not start: err=%v running=%v", err, a.isTunnelRunning())
	}
}

func TestEnforcePublicSetting_DefaultLeavesStateAlone(t *testing.T) {
	a := safetyAgent(t, true)
	a.state.CFTunnelDisabled = false
	a.enforcePublicSetting()
	if a.state.CFTunnelDisabled {
		t.Fatal("without JETTY_PUBLIC=false the saved setting must be left alone")
	}
}

func TestSetTunnel_ReEnableRefusedWhenPublicFalse(t *testing.T) {
	a := safetyAgent(t, false)
	a.state.CFToken = "cluster-token"
	a.state.CFTunnelDisabled = true
	rec := httptest.NewRecorder()
	a.apiSetTunnel(rec, httptest.NewRequest("POST", "/api/tunnel", nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("re-enable should be 409 on a JETTY_PUBLIC=false node, got %d: %s", rec.Code, rec.Body.String())
	}
	if !a.state.CFTunnelDisabled {
		t.Fatal("refused re-enable must leave the connector off")
	}
}

func TestSetTunnel_ClusterTokenStoredButNodeStaysOff(t *testing.T) {
	a := safetyAgent(t, false)
	a.state.CFTunnelDisabled = true
	rec := httptest.NewRecorder()
	a.apiSetTunnel(rec, httptest.NewRequest("POST", "/api/tunnel?scope=cluster", strings.NewReader(`{"token":"new-token"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("setting the cluster token should succeed, got %d: %s", rec.Code, rec.Body.String())
	}
	if a.state.CFToken != "new-token" || !a.state.CFTunnelDisabled || a.isTunnelRunning() {
		t.Fatalf("token should be stored and the node kept off: token=%q disabled=%v running=%v",
			a.state.CFToken, a.state.CFTunnelDisabled, a.isTunnelRunning())
	}
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	if body["enabled"] != false || body["locked_off"] != true {
		t.Fatalf("response should report enabled=false locked_off=true, got %v", body)
	}
}

func TestGetTunnel_ReportsLockedOff(t *testing.T) {
	for _, public := range []bool{true, false} {
		a := safetyAgent(t, public)
		rec := httptest.NewRecorder()
		a.apiGetTunnel(rec, httptest.NewRequest("GET", "/api/tunnel", nil))
		var body map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		if body["locked_off"] != !public {
			t.Errorf("public=%v: locked_off = %v", public, body["locked_off"])
		}
	}
}

// --- saved state must belong to the cluster JETTY_JOIN points at ---

// livezServer answers /api/livez as the node with the given id.
func livezServer(t *testing.T, id string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/livez" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"id": id})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func withSavedPeer(a *Agent, id string) {
	a.state.AdminKey = "saved-admin-key"
	a.state.Peers[id] = &Peer{ID: id, Name: id, IP: "100.96.0.17"}
}

func TestVerifySavedState_NoStateMeansNormalJoin(t *testing.T) {
	a := safetyAgent(t, true)
	a.joinURL = livezServer(t, "stranger").URL
	if err := a.verifySavedStateMatchesJoinTarget(); err != nil {
		t.Fatalf("no saved state: should not block, got %v", err)
	}
}

func TestVerifySavedState_SameClusterStarts(t *testing.T) {
	a := safetyAgent(t, true)
	withSavedPeer(a, "hetzner-node")
	a.joinURL = livezServer(t, "hetzner-node").URL + "/" // trailing slash, as in the generated command
	if err := a.verifySavedStateMatchesJoinTarget(); err != nil {
		t.Fatalf("join target is a saved peer: should start, got %v", err)
	}
}

func TestVerifySavedState_AnsweringNodeIsSelf(t *testing.T) {
	a := safetyAgent(t, true)
	withSavedPeer(a, "hetzner-node")
	a.joinURL = livezServer(t, a.hwid).URL + "/api/join"
	if err := a.verifySavedStateMatchesJoinTarget(); err != nil {
		t.Fatalf("join address answered by this node: should start, got %v", err)
	}
}

func TestVerifySavedState_OtherClusterRefuses(t *testing.T) {
	a := safetyAgent(t, true)
	withSavedPeer(a, "old-cluster-peer")
	a.joinURL = livezServer(t, "radxa-node").URL
	err := a.verifySavedStateMatchesJoinTarget()
	if err == nil {
		t.Fatal("saved state from another cluster must refuse to start")
	}
	for _, want := range []string{"radxa-node", "state.json", "Refusing to start"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %q: %v", want, err)
		}
	}
}

func TestVerifySavedState_UnreachableTargetStartsWithWarning(t *testing.T) {
	a := safetyAgent(t, true)
	withSavedPeer(a, "hetzner-node")
	srv := livezServer(t, "hetzner-node")
	a.joinURL = srv.URL
	srv.Close() // offline laptop / cluster outage
	if err := a.verifySavedStateMatchesJoinTarget(); err != nil {
		t.Fatalf("unreachable join target: should start with a warning, got %v", err)
	}
}
