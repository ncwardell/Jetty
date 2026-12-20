package agent

import (
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Embedded dashboard UI - automatically synced from web-ui/index.html during build
//
//go:generate cp ../web-ui/index.html dashboard.html
//go:embed dashboard.html
var dashboardHTML []byte

// Version is the current Jetty agent version (set at build time via -ldflags or defaults to "dev")
// Version is stamped at build time by the Dockerfile's
// -ldflags "-X github.com/ncwardell/jetty/agent.Version=...".
//
// The default is "dev" on purpose. It used to be a version number, which
// meant any binary built without the ldflag - a local `go build`, or a
// release pipeline whose stamping silently broke - confidently reported
// itself as a release it was not. A node claiming the wrong version is worse
// than one admitting it does not know, because it is the field an operator
// uses to decide whether a fix is deployed.
var Version = "dev"

func New() (*Agent, error) {
	dataDir := getEnv("JETTY_DATA_DIR", "/data")
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return nil, fmt.Errorf("create data dir %s: %w", dataDir, err)
	}

	a := &Agent{
		hostname:           getHostname(),
		dataDir:            dataDir,
		apiPort:            getEnvInt("JETTY_API_PORT", 6880),
		serviceCIDR:        getEnv("JETTY_SERVICE_CIDR", "10.100.0.0/16"), // CIDR for workload IPs
		joinURL:            getEnv("JETTY_JOIN", ""),
		joinToken:          getEnv("JETTY_JOIN_TOKEN", ""),
		clusterSecret:      getEnv("JETTY_SECRET", ""),
		tunnelDomain:       getEnv("JETTY_TUNNEL_DOMAIN", ""), // e.g., "cluster.example.com" - Cloudflare tunnel for API access
		tunnelHost:         getEnv("JETTY_TUNNEL_HOST", ""),   // e.g., "node1.cluster.example.com" - this node's specific subdomain
		tunnelStack:        getEnv("JETTY_TUNNEL_STACK", "netstack"),
		hostShellEnabled:   strings.EqualFold(getEnv("JETTY_HOST_SHELL", "false"), "true"),
		publicPinnedOff:    !envEnabled("JETTY_PUBLIC", true),
		cfTunnelID:         getEnv("JETTY_CF_TUNNEL_ID", ""), // WARP connector tunnel ID for route management
		composeDir:         filepath.Join(dataDir, "compose"),
		hostsFile:          "/etc/hosts",
		workloadRoutes:     make(map[string]string),
		routeReconcileCh:   make(chan struct{}, 1),
		ipipWarnedPeers:    make(map[string]bool),
		failoverInProgress: make(map[string]time.Time),
		peerUnhealthySince: make(map[string]time.Time),
		workloadMoveLocks:  make(map[string]*sync.Mutex),
		maroonedLogged:     make(map[string]time.Time),
		healTimes:          make(map[string]time.Time),
		state: &State{
			Peers:            make(map[string]*Peer),
			Workloads:        make(map[string]*Workload),
			DeletedWorkloads: make(map[string]*DeletedWorkload),        // Tombstones for deleted workloads
			CFToken:          getEnv("JETTY_CF_TOKEN", ""),             // Bootstrap tunnel token
			WarpToken:        getEnv("JETTY_WARP_CONNECTOR_TOKEN", ""), // Bootstrap WARP connector token
			EnvData:          make(map[string]string),                  // Encrypted environment variables
		},
		stopCh: make(chan struct{}),
	}

	if err := os.MkdirAll(a.composeDir, 0755); err != nil {
		return nil, fmt.Errorf("create compose dir %s: %w", a.composeDir, err)
	}

	// Load or generate HWID
	a.hwid = a.loadOrCreateHWID()

	return a, nil
}

// cleanupOrphanedState cleans up any leftover state from previous unclean shutdowns.
// This prevents accumulation of orphaned WARP devices in Cloudflare dashboard.
func (a *Agent) cleanupOrphanedState() {
	// Clean up old Jetty container from previous update
	// The update process renames the old container to {name}-old before stopping it
	output, err := runCmdCombined(dockerQueryTimeout, "docker", "ps", "-a", "--filter", "name=-old$", "--format", "{{.Names}}")
	if err == nil {
		for _, name := range strings.Split(strings.TrimSpace(string(output)), "\n") {
			if name != "" && strings.HasSuffix(name, "-old") {
				logInfof("Removing old container from previous update: %s", name)
				if err := runCmd(dockerQueryTimeout, "docker", "rm", "-f", name); err != nil {
					logWarnf("failed to remove old container %s: %v", name, err)
				}
			}
		}
	}

	// Check if there's orphaned jetty0 interface from previous run
	if err := runCmd(hostCommandTimeout, "ip", "link", "show", "jetty0"); err == nil {
		logInfof("Found orphaned jetty0 interface from previous run, cleaning up...")
		if err := runCmd(hostCommandTimeout, "ip", "link", "del", "jetty0"); err != nil {
			logWarnf("failed to delete orphaned jetty0 interface: %v", err)
		}
	}

	// Clean up any orphaned IPIP tunnels (named tun_*)
	output, _ = runCmdCombined(hostCommandTimeout, "ip", "tunnel", "show")
	for _, line := range strings.Split(string(output), "\n") {
		if strings.HasPrefix(line, "tun_") {
			parts := strings.Fields(line)
			if len(parts) > 0 {
				tunName := strings.TrimSuffix(parts[0], ":")
				if err := runCmd(hostCommandTimeout, "ip", "tunnel", "del", tunName); err != nil {
					logWarnf("failed to delete orphaned tunnel %s: %v", tunName, err)
				} else {
					logInfof("Cleaned up orphaned tunnel: %s", tunName)
				}
			}
		}
	}

	// Clean up any orphaned workload /32 routes inside our service CIDR.
	// Scoping to serviceCIDR avoids deleting unrelated /32 routes that other
	// software on the host may own.
	_, svcNet, err := net.ParseCIDR(a.serviceCIDR)
	if err != nil {
		logWarnf("invalid service CIDR %q, skipping orphaned route cleanup: %v", a.serviceCIDR, err)
	} else {
		output, _ = runCmdCombined(hostCommandTimeout, "ip", "route", "show")
		for _, line := range strings.Split(string(output), "\n") {
			line = strings.TrimSpace(line)
			if !strings.Contains(line, "/32") {
				continue
			}
			parts := strings.Fields(line)
			if len(parts) == 0 {
				continue
			}
			ipStr, _, err := net.ParseCIDR(parts[0])
			if err != nil || ipStr == nil || !svcNet.Contains(ipStr) {
				continue
			}
			if err := runCmd(hostCommandTimeout, "ip", "route", "del", parts[0]); err != nil {
				logWarnf("failed to delete orphaned route %s: %v", parts[0], err)
			} else {
				logInfof("Cleaned up orphaned route: %s", parts[0])
			}
		}
	}

	// Clean up any orphaned nftables rules from previous runs
	// Delete our jetty table if it exists (will be recreated in initWarpRules)
	// Ignore error as table may not exist
	_ = runCmd(hostCommandTimeout, "nft", "delete", "table", "ip", "jetty")

	// Also clean up any old-style masquerade rules left in the main nat table
	// These were added before we moved to using our own table
	a.cleanupLegacyNftRules()
}

// cleanupLegacyNftRules removes old masquerade rules that were added directly to nat POSTROUTING
func (a *Agent) cleanupLegacyNftRules() {
	// Get all rules in nat POSTROUTING chain and remove CloudflareWARP masquerade rules
	output, err := runCmdCombined(hostCommandTimeout, "nft", "-a", "list", "chain", "ip", "nat", "POSTROUTING")
	if err != nil {
		return // Chain might not exist
	}

	// Parse output and find handles of CloudflareWARP masquerade rules
	for _, line := range strings.Split(string(output), "\n") {
		if strings.Contains(line, "CloudflareWARP") && strings.Contains(line, "masquerade") {
			// Extract handle number from line like: "oifname "CloudflareWARP" masquerade # handle 123"
			parts := strings.Split(line, "handle")
			if len(parts) == 2 {
				handle := strings.TrimSpace(parts[1])
				if handle != "" {
					if err := runCmd(hostCommandTimeout, "nft", "delete", "rule", "ip", "nat", "POSTROUTING", "handle", handle); err != nil {
						logWarnf("failed to delete legacy nft rule handle %s: %v", handle, err)
					} else {
						logInfof("Cleaned up legacy nft rule handle %s", handle)
					}
				}
			}
		}
	}
}

func (a *Agent) Start() error {
	// Record start time for uptime tracking
	a.startTime = time.Now()

	// First goroutine up, so a wedge anywhere in startup is covered too. It
	// restarts the agent (exit, Docker's restart policy brings it back) if
	// stateMu stays unacquirable for JETTY_WEDGE_RESTART_AFTER. See wedge.go.
	goSupervised("wedgeWatchdogLoop", a.wedgeWatchdogLoop)

	// Warn if the node has no admin key configured AND no peers (i.e.
	// fresh first-ever node and JETTY_SECRET wasn't set). On a joiner
	// the admin key arrives in the join response, so JETTY_SECRET on
	// the joining node is optional.
	a.stateMu.RLock()
	hasAdmin := a.state.AdminKey != ""
	hasPeers := len(a.state.Peers) > 0
	a.stateMu.RUnlock()
	if !hasAdmin && !hasPeers && a.joinURL == "" && a.clusterSecret == "" {
		logWarnf("!!! WARNING: JETTY_SECRET is not set and no cluster state exists - the API will be UNAUTHENTICATED. !!!")
		logWarnf("!!! Set JETTY_SECRET to a strong random value before exposing this node to a network.              !!!")
	}

	if a.hostShellEnabled {
		logWarnf("!!! Host shell endpoint /api/host/shell is ENABLED - anyone with the cluster admin key can run shell commands on this host. !!!")
	}

	// Record whether WARP was already running before we touched anything.
	// If it was, the operator owns it and we must not tear it down on Stop().
	if _, err := net.InterfaceByName("CloudflareWARP"); err == nil {
		a.warpPreexisting = true
		logInfof("CloudflareWARP interface already present - Jetty will not tear it down on shutdown")
	}

	// Clean up any orphaned state from previous unclean shutdown
	a.cleanupOrphanedState()

	// Cache public IP at startup (avoid slow lookups on every health check)
	a.publicIP = getPublicIP()

	// Try to detect WARP IP (may not be available yet if joining)
	a.detectWarpIP()

	// Load saved state
	a.loadState()

	// One-shot upgrade from old (Argon2id-salt-derived) to new (raw
	// EncryptionKey) env-data encryption. No-op on fresh state and on
	// already-migrated state.
	a.migrateLegacyEnvData()

	// Bootstrap the keys this node owns. ensureSelfAPIKey + ensureEncryptionKey
	// are no-ops on a state that already has them (e.g. after a join). The
	// AdminKey is bootstrapped from JETTY_SECRET on the first node only;
	// joiners get it from the /api/join response.
	a.bootstrapKeys()

	// JETTY_PUBLIC=false holds on every start, not only at join: saved
	// state may say otherwise (an old cluster's token, an earlier toggle).
	a.enforcePublicSetting()

	// A node told to join (JETTY_JOIN) that already has saved state must
	// belong to that cluster; otherwise it would quietly run the old one.
	if err := a.verifySavedStateMatchesJoinTarget(); err != nil {
		return err
	}

	// Check if we need to join a cluster first (before WARP is configured)
	a.stateMu.RLock()
	// What counts as "already part of a cluster", and what deliberately does
	// not.
	//
	// A WARP connector token is NODE IDENTITY - it is how this machine
	// authenticates to Cloudflare Mesh - and says nothing about whether we
	// have joined a Jetty cluster. It used to be treated as cluster state,
	// which meant setting JETTY_WARP_CONNECTOR_TOKEN silently suppressed the
	// join: the node bootstrapped itself as a brand-new single-node cluster,
	// came up unauthenticated, and never contacted the cluster it was handed
	// a token for. Nothing logged an error, because from its point of view
	// nothing failed.
	//
	// That was latent until the generated join command started including the
	// per-node Mesh token (which it must, or the node joins as a passive
	// replica and drops all traffic). The two correct fixes collided.
	//
	// CFToken stays: JETTY_CF_TOKEN is documented as bootstrap-node-only, so
	// finding one in the environment really does mean "I am the first node".
	// Peers and AdminKey are the real evidence of a completed join, and are
	// what stop a restart from trying to redeem an already-burned token.
	hasClusterState := a.state.CFToken != "" || len(a.state.Peers) > 0 || a.state.AdminKey != ""
	needsJoin := a.joinURL != "" && !hasClusterState
	a.stateMu.RUnlock()

	if needsJoin {
		// Join cluster first - this will give us the WARP token
		// We join via the tunnel URL, which doesn't require WARP
		logInfof("Joining cluster to obtain WARP configuration...")
		if err := a.joinCluster(); err != nil {
			return fmt.Errorf("join: %w", err)
		}
		// After join, WARP should be configured - detect IP
		a.detectWarpIP()
	}

	// Now we should have WARP IP (either from startup or after join)
	if a.warpIP() == "" {
		return fmt.Errorf("WARP IP not detected - ensure WARP is connected")
	}

	// Initialize network (dummy interface for workload IPs)
	if err := a.initNetwork(); err != nil {
		return fmt.Errorf("network: %w", err)
	}

	// Init WARP nft rules
	if err := a.initWarpRules(); err != nil {
		logWarnf("failed to init WARP rules: %v", err)
	}

	// Sync with existing peers if not a fresh join
	if !needsJoin {
		a.syncStateOnStartup()
	}

	// Announce our current IP to peers (handles IP changes during restart/update)
	goSafe("announceOurIP", a.announceOurIP)

	// Auto-start owned workloads in the background. `docker compose up`
	// can be slow (image pulls, init sidecars on network filesystems,
	// etc.) and used to block the rest of startup - meaning the API,
	// memberlist, and cloudflared couldn't come up until every workload
	// finished deploying. Running it as a goroutine lets the agent come
	// online immediately; new sync rounds and failover behave correctly
	// while autostart is still finishing.
	goSafe("autostartWorkloads", a.autostartWorkloads)

	// Reconcile loop catches workloads that didn't come up cleanly on
	// first try - cold-boot ordering, transient docker errors, image
	// pull races. Idempotent against healthy workloads.
	goSupervised("reconcileWorkloadsLoop", a.reconcileWorkloadsLoop)

	// Route programming runs here and nowhere else. Callers only signal, so
	// no fork/exec ever happens under stateMu - see routereconcile.go.
	goSupervised("routeReconcileLoop", a.routeReconcileLoop)

	// Update hosts file
	a.updateHosts()

	// Start API first (so cloudflared can connect to it)
	goSupervised("runAPI", a.runAPI)

	// Wait for API to be ready before starting cloudflared
	a.waitForAPI()

	// Start Cloudflare tunnel if configured
	if err := a.startCloudflared(); err != nil {
		logWarnf("failed to start cloudflared: %v", err)
	}

	// Initialize memberlist for cluster membership and failure detection
	ml, err := a.initMemberlist()
	if err != nil {
		logWarnf("memberlist init failed: %v - falling back to HTTP gossip", err)
		// Fall back to HTTP-based gossip if memberlist fails
		goSupervised("gossipLoop", a.gossipLoop)
	} else {
		a.memberlist = ml
		// Join known peers
		a.joinMemberlistPeers()
		// Start sync loop (for periodic full state sync, tombstone GC)
		goSupervised("memberlistSyncLoop", a.memberlistSyncLoop)
	}

	// Start failover monitor
	goSupervised("failoverLoop", a.failoverLoop)

	// Start scheduled-backup ticker (no-op when no schedule is set;
	// when set, the lowest-HWID healthy node runs each interval)
	goSupervised("scheduledBackupLoop", a.scheduledBackupLoop)

	// Start IP monitor (detects WARP IP changes and re-announces)
	goSupervised("ipMonitorLoop", a.ipMonitorLoop)

	// Start CPU sampling (background updates for accurate metrics)
	goSupervised("cpuSampleLoop", a.cpuSampleLoop)

	// Keep compose override files (for cross-workload DNS) in sync with the
	// cluster's workload set. Cheap when the set hasn't changed.
	goSupervised("hostsOverrideReconcileLoop", a.hostsOverrideReconcileLoop)

	// Reclaim disk from stranded Docker images (self-updates and moving-tag
	// re-pulls leave the old image behind forever). See prune.go.
	goSupervised("imagePruneLoop", a.imagePruneLoop)

	mode := "warp (" + a.warpIP() + ")"
	if a.tunnelDomain != "" {
		mode += " + tunnel (" + a.tunnelDomain + ")"
	}
	logInfof("Jetty started: %s (%s) @ %s [mode: %s]", a.hostname, shortID(a.hwid, 12), a.warpIP(), mode)
	a.logEffectiveConfig()
	return nil
}

// logEffectiveConfig prints the settings that decide how this node behaves.
//
// Worth its own line because "which code path am I actually on" is the first
// question during any incident or rollout, and the answer was previously
// invisible: JETTY_TUNNEL_STACK selects between a brand-new TCP stack and the
// old hand-rolled one, and nothing logged which had been chosen - including
// when netstack failed to initialise and silently fell back.
func (a *Agent) logEffectiveConfig() {
	tunnelStack := "legacy"
	if a.useNetstackTunnel() {
		tunnelStack = "netstack"
	}
	transport := a.tunnelMode
	if transport == "" {
		if a.tunDevice != nil {
			transport = "userspace"
		} else {
			transport = "none"
		}
	}
	logInfof("Config: tunnel_stack=%s transport=%s api_port=%d service_cidr=%s "+
		"host_shell=%v log_level=%s cf_tunnel=%v",
		tunnelStack, transport, a.apiPort, a.serviceCIDR,
		a.hostShellEnabled, levelVar.Level().String(), a.tunnelDomain != "")
}

func (a *Agent) Stop() {
	logInfof("Shutting down Jetty...")

	// Hand off owned, revivable workloads to peers BEFORE we tear down the
	// network. Each workload is "released" by clearing our ownership and
	// bumping the version - on receipt, peers see an orphaned revivable
	// workload and the deterministic election picks a new owner. Combined
	// with the memberlist-driven NotifyLeave hook on peers, this typically
	// results in a workload being picked up sub-second after we drain it.
	a.gracefulDrain()

	close(a.stopCh)
	a.stopCloudflared()
	a.saveState()

	// Clean up network resources
	a.cleanupNetwork()

	// Tell Cloudflare we're going away so they don't keep this device
	// in the team's connector registry. Skipped when WARP was
	// preexisting (operator owns it; not ours to deregister) or when
	// the container is killed without graceful shutdown (force-rm
	// bypasses Stop entirely).
	if !a.warpPreexisting {
		a.deregisterWarp()
	}
}

// gracefulDrain announces our departure to peers immediately so they can
// start claiming our owned workloads while we still serve them, instead
// of waiting for the heartbeat-based dead-detection.
//
// The bulk of the work is done by memberlist.Leave(), which broadcasts a
// "I'm leaving" notification to peers. Peers' NotifyLeave hook (in
// memberlist.go) calls checkFailover immediately, so peers see our
// workloads as orphans and claim them via the deterministic election.
// Combined with image pre-pull on those peers, the typical handoff is
// sub-second from the operator's perspective.
//
// Bounded by a short deadline so a hung cluster can't block planned
// shutdowns. If memberlist isn't available we just rely on the existing
// HTTP-gossip backstop, which is slower but still correct.
func (a *Agent) gracefulDrain() {
	a.stateMu.RLock()
	var ownedRevivable int
	for _, wl := range a.state.Workloads {
		if wl.Owner == a.hwid && wl.Revive {
			ownedRevivable++
		}
	}
	a.stateMu.RUnlock()

	if a.memberlist == nil {
		if ownedRevivable > 0 {
			logInfof("Graceful drain: %d revivable workload(s) will be picked up by peers via gossip (memberlist unavailable)", ownedRevivable)
		}
		return
	}

	if ownedRevivable > 0 {
		logInfof("Graceful drain: announcing departure to peers (%d revivable workload(s) to hand off)", ownedRevivable)
	} else {
		logInfof("Graceful drain: announcing departure (no revivable workloads to hand off)")
	}

	// Leave() blocks until the broadcast is sent to a few peers; bounded
	// by the deadline. After this returns, peers have already received
	// our departure and started claiming.
	if err := a.memberlist.Leave(2 * time.Second); err != nil {
		logErrorf("Graceful drain: memberlist Leave failed: %v (peers will detect via timeout)", err)
		return
	}

	// Give peers a moment to actually start their replacement deploys
	// before we tear our own network down. Without this we'd remove our
	// /32 routes and DNAT rules right as peers are getting their image
	// pulled, potentially cratering in-flight requests.
	time.Sleep(500 * time.Millisecond)
}

// cleanupNetwork removes all Jetty-created network resources
func (a *Agent) cleanupNetwork() {
	logInfof("Cleaning up network resources...")

	// Clean up workload routes first. Swap the map out under the lock and
	// exec with it released, same as everywhere else.
	a.workloadRoutesMu.Lock()
	staleRoutes := a.workloadRoutes
	a.workloadRoutes = make(map[string]string)
	a.workloadRoutesMu.Unlock()
	for wlIP := range staleRoutes {
		runCmd(hostCommandTimeout, "ip", "route", "del", wlIP+"/32")
		logInfof("Removed route for %s", wlIP)
	}

	// Snapshot what teardown needs, then release stateMu before any exec.
	// This used to hold the read lock across a tunnel delete per peer plus
	// two docker calls and two iptables calls per local workload - minutes of
	// stateMu if docker is slow, and a queued writer (gossip, a late API
	// request during shutdown) would then block every reader behind it.
	type localWorkload struct{ name, ip string }
	a.stateMu.RLock()
	peerIDs := make([]string, 0, len(a.state.Peers))
	for _, peer := range a.state.Peers {
		peerIDs = append(peerIDs, peer.ID)
	}
	var localWls []localWorkload
	for _, wl := range a.state.Workloads {
		if wl.Owner == a.hwid {
			localWls = append(localWls, localWorkload{name: wl.Name, ip: wl.IP})
		}
	}
	a.stateMu.RUnlock()

	// Clean up IPIP tunnels to peers
	for _, peerID := range peerIDs {
		tunName := a.getTunnelName(peerID)
		if err := runCmd(hostCommandTimeout, "ip", "tunnel", "del", tunName); err == nil {
			logInfof("Removed tunnel %s", tunName)
		}
	}

	// Clean up iptables rules for all local workloads
	for _, wl := range localWls {
		// Find container IP and remove DNAT rules
		out, _ := runCmdOutput(dockerQueryTimeout, "docker", "ps", "-q", "-f", "label=com.docker.compose.project=jetty_"+wl.name)
		if len(out) == 0 {
			continue
		}
		containerID := strings.Split(strings.TrimSpace(string(out)), "\n")[0]
		if containerID == "" {
			continue
		}
		out, _ = runCmdOutput(dockerQueryTimeout, "docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", containerID)
		containerIP := strings.TrimSpace(string(out))
		if containerIP != "" {
			runCmd(hostCommandTimeout, "iptables", "-t", "nat", "-D", "PREROUTING", "-d", wl.ip, "-j", "DNAT", "--to", containerIP)
			runCmd(hostCommandTimeout, "iptables", "-t", "nat", "-D", "OUTPUT", "-d", wl.ip, "-j", "DNAT", "--to", containerIP)
			logInfof("Removed iptables rules for %s (%s -> %s)", wl.name, wl.ip, containerIP)
		}
	}

	// Clean up userspace tunnel if active
	a.cleanupUserspaceTunnel()

	// Clean up nftables rules
	a.cleanupWarpRules()

	// Remove jetty0 interface (this also removes all IPs bound to it)
	if err := runCmd(hostCommandTimeout, "ip", "link", "del", "jetty0"); err != nil {
		logWarnf("could not remove jetty0 interface: %v", err)
	} else {
		logInfof("Removed jetty0 interface")
	}

	// If WARP was already running before Jetty started, the operator owns it -
	// leave it alone. Otherwise, tear down the WARP state we set up.
	if a.warpPreexisting {
		logInfof("Leaving WARP intact (was already running before Jetty started)")
		return
	}

	// Disconnect WARP (don't delete registration - state is persisted in /data/warp and reused on restart)
	logInfof("Disconnecting WARP...")
	if output, err := runCmdCombined(warpCLITimeout, "warp-cli", "--accept-tos", "disconnect"); err != nil {
		logInfof("WARP disconnect: %v (%s)", err, strings.TrimSpace(string(output)))
	} else {
		logInfof("WARP disconnected")
	}
	// Registration is preserved in /data/warp for reuse across restarts/updates

	// Clean up WARP network modifications (important for --net host mode)
	// These persist on the host after container stops, breaking SSH/git
	runCmd(hostCommandTimeout, "ip", "link", "delete", "CloudflareWARP")
	runCmd(hostCommandTimeout, "nft", "delete", "table", "inet", "cloudflare-warp")
	runCmd(hostCommandTimeout, "ip", "route", "del", "100.96.0.0/12")
	logInfof("Removed WARP network modifications")
}

// =============================================================================
// HWID
// =============================================================================

func (a *Agent) loadOrCreateHWID() string {
	hwidFile := filepath.Join(a.dataDir, "hwid")

	// Try to load existing
	if data, err := os.ReadFile(hwidFile); err == nil {
		return strings.TrimSpace(string(data))
	}

	// Try machine-id
	if data, err := os.ReadFile("/etc/machine-id"); err == nil {
		hwid := strings.TrimSpace(string(data))
		os.WriteFile(hwidFile, []byte(hwid), 0600)
		return hwid
	}

	// Generate random
	b := make([]byte, 16)
	rand.Read(b)
	hwid := hex.EncodeToString(b)
	os.WriteFile(hwidFile, []byte(hwid), 0600)
	return hwid
}
