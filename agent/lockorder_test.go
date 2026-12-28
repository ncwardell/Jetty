package agent

import (
	"io"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"
)

// memberlist runs NotifyJoin with its nodeLock held, and our handler then
// takes stateMu. Anything that calls into memberlist while holding stateMu
// takes the same two locks in the opposite order, and the agent wedges. A
// flapping peer hit that repeatedly on 2026-12-28.

// joinWaitsForStateMu stands in for jettyEventDelegate.NotifyJoin. It keeps
// nodeLock held until stateMu is taken (or a grace period passes), so the
// losing interleaving happens every time instead of once in a few hundred flaps.
type joinWaitsForStateMu struct {
	agent   *Agent
	entered chan struct{}
	done    chan struct{}
}

func (e *joinWaitsForStateMu) NotifyJoin(n *memberlist.Node) {
	if n.Name == e.agent.hwid {
		return
	}
	close(e.entered)
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if !e.agent.stateMu.TryRLock() {
			break
		}
		e.agent.stateMu.RUnlock()
	}
	e.agent.stateMu.RLock()
	e.agent.stateMu.RUnlock() //nolint:staticcheck // only acquiring it matters
	close(e.done)
}
func (e *joinWaitsForStateMu) NotifyLeave(*memberlist.Node)  {}
func (e *joinWaitsForStateMu) NotifyUpdate(*memberlist.Node) {}

func loopbackMemberlist(t *testing.T, name string, events memberlist.EventDelegate) *memberlist.Memberlist {
	t.Helper()
	cfg := memberlist.DefaultLocalConfig()
	cfg.Name = name
	cfg.BindAddr = "127.0.0.1"
	cfg.AdvertiseAddr = "127.0.0.1"
	cfg.BindPort = 0
	cfg.AdvertisePort = 0
	cfg.Events = events
	cfg.LogOutput = io.Discard
	ml, err := memberlist.Create(cfg)
	if err != nil {
		t.Fatalf("create memberlist %s: %v", name, err)
	}
	return ml
}

func TestNoMemberlistCallsUnderStateMu(t *testing.T) {
	for name, scan := range map[string]func(*Agent){
		"checkFailover":             (*Agent).checkFailover,
		"refreshMemberlistLastSeen": (*Agent).refreshMemberlistLastSeen,
	} {
		t.Run(name, func(t *testing.T) {
			a := newTestAgent("s")
			a.hwid = "us"
			a.failoverInProgress = map[string]time.Time{}
			a.peerUnhealthySince = map[string]time.Time{}
			a.state.Peers["peer"] = &Peer{ID: "peer", Name: "peer"}
			a.state.Workloads["10.100.0.1"] = &Workload{
				Name: "w", IP: "10.100.0.1", Owner: "peer", Revive: true, Compose: "x",
			}
			events := &joinWaitsForStateMu{agent: a, entered: make(chan struct{}), done: make(chan struct{})}
			a.memberlist = loopbackMemberlist(t, "us", events)
			peer := loopbackMemberlist(t, "peer", nil)

			go func() { _, _ = peer.Join([]string{a.memberlist.LocalNode().Address()}) }()
			select {
			case <-events.entered:
			case <-time.After(10 * time.Second):
				t.Fatal("peer never joined")
			}

			scanned := make(chan struct{})
			go func() { scan(a); close(scanned) }()

			timeout := time.After(10 * time.Second)
			for _, step := range []struct {
				what string
				ch   chan struct{}
			}{{"NotifyJoin", events.done}, {name, scanned}} {
				select {
				case <-step.ch:
				case <-timeout:
					t.Fatalf("%s never finished: %s called memberlist while holding stateMu", step.what, name)
				}
			}
			// Only on success: Shutdown would hang on a deadlocked memberlist.
			_ = peer.Shutdown()
			_ = a.memberlist.Shutdown()
		})
	}
}
