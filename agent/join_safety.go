package agent

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// enforcePublicSetting re-asserts JETTY_PUBLIC=false on every start, before
// anything can start cloudflared (join, boot, token sync all go through
// startCloudflared, which honours CFTunnelDisabled).
func (a *Agent) enforcePublicSetting() {
	if !a.publicPinnedOff {
		return
	}
	a.stateMu.Lock()
	changed := !a.state.CFTunnelDisabled
	a.state.CFTunnelDisabled = true
	a.stateMu.Unlock()
	if changed {
		a.saveState()
		logWarnf("JETTY_PUBLIC=false: saved state had this node's public tunnel connector on; switched it off")
	}
}

// joinProbeAttempts is how many times we ask the join address who answers.
// Cloudflare spreads requests across the cluster's public nodes, so a node
// added while this one was offline may answer once; any known answer is
// enough.
const joinProbeAttempts = 3

var joinProbeClient = &http.Client{Timeout: 8 * time.Second}

// verifySavedStateMatchesJoinTarget guards the case where JETTY_JOIN is set
// but the node already has saved state, so the join is skipped. That is
// normal after a successful join (the env var stays in the docker run), but
// it is also what happens when a machine carries state from some other,
// older cluster: it then quietly runs that cluster instead, with whatever
// tokens it held (Palmer, 2026-12-20).
//
// It asks the join address which node answers (/api/livez is public and
// reports the answering node's id). If any answer is this node or one of
// its saved peers, the saved state belongs to that cluster. If every answer
// is a node we have never heard of, refuse to start. If the join address
// can't be reached (offline laptop, outage), start anyway with a warning:
// an unreachable cluster can't be confirmed either way, and refusing would
// stop a node from booting just because it has no network.
func (a *Agent) verifySavedStateMatchesJoinTarget() error {
	if a.joinURL == "" {
		return nil
	}
	a.stateMu.RLock()
	hasState := a.state.CFToken != "" || len(a.state.Peers) > 0 || a.state.AdminKey != ""
	known := map[string]bool{a.hwid: true}
	for id := range a.state.Peers {
		known[id] = true
	}
	peerCount := len(a.state.Peers)
	a.stateMu.RUnlock()
	if !hasState {
		return nil // nothing saved: the normal join path runs
	}

	livez := strings.TrimSuffix(strings.TrimSuffix(a.joinURL, "/api/join"), "/") + "/api/livez"
	var strangers []string
	for i := 0; i < joinProbeAttempts; i++ {
		id, err := probeNodeID(livez)
		if err != nil {
			continue
		}
		if known[id] {
			return nil
		}
		strangers = append(strangers, id)
	}
	if len(strangers) == 0 {
		logWarnf("JETTY_JOIN is set and this node has saved cluster state, but %s could not be reached to confirm they match; starting with the saved state", livez)
		return nil
	}
	return fmt.Errorf("JETTY_JOIN points at a cluster this node's saved state does not belong to: "+
		"the node(s) answering at %s (%s) are not among the %d peers in %s/state.json. "+
		"Refusing to start rather than run the old cluster. To join, move the old state aside "+
		"(e.g. mv %s/state.json %s/state.json.old) and start again",
		livez, strings.Join(strangers, ", "), peerCount, a.dataDir, a.dataDir, a.dataDir)
}

func probeNodeID(url string) (string, error) {
	resp, err := joinProbeClient.Get(url)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("livez: HTTP %d", resp.StatusCode)
	}
	var body struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&body); err != nil {
		return "", err
	}
	if body.ID == "" {
		return "", fmt.Errorf("livez: no id")
	}
	return body.ID, nil
}
