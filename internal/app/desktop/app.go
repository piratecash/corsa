package desktop

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/appdata"
	"github.com/piratecash/corsa/internal/core/blocklist"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/debugserver"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/metrics"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/rpc"
	"github.com/piratecash/corsa/internal/core/service"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

const isMobile = runtime.GOOS == "android" || runtime.GOOS == "ios"

type desktopNodeFactory func(config.Node, *identity.Identity, *ebus.Bus) (*node.Service, error)

// Select the role before opening any files. Mobile shares Run but is
// always a light client and must never advertise an overlay relay.
func desktopNodeFromEnvironment(kind config.NodeType, mobile bool) (desktopNodeFactory, error) {
	if mobile {
		return node.NewLightDHTService, nil
	}
	if err := config.ValidateDHTRoleFromEnv(kind); err != nil {
		return nil, err
	}
	return node.NewDHTService, nil
}

func Run() error {
	return RunWithStartup(func(string) {})
}

// RunWithStartup reports the current startup stage synchronously. An embedded
// host can defer creating its Gio view until the window is ready to run.
func RunWithStartup(stage func(string)) error {
	stage("config")
	cfg := config.Default()

	// Configuration is checked FIRST, before anything is opened, started or
	// cleaned up. This check used to sit next to the RPC server, after the
	// shared database was open and the node was running, and it failed through
	// log.Fatal — which is os.Exit: no cancelNode, no drains, no
	// Database.Close, none of the deferred cleanup this function is built
	// around. A half-written pair of credentials is a startup mistake and
	// belongs here, where returning an error costs nothing and nothing has
	// happened yet — not even the staging sweep below, which deletes files.
	if err := cfg.RPC.ValidateAuth(); err != nil {
		return fmt.Errorf("rpc config invalid: %w", err)
	}
	// Mobile runs as a light client, always: config.Default falls back
	// to NodeTypeFull (there is no practical way to set CORSA_NODE_TYPE
	// on phones), which would advertise the "relay" service and open
	// the inbound listener — transit traffic burns battery/data, and the
	// advertised port is unreachable behind mobile NAT anyway. Client
	// mode drops "relay" from ServiceList and disables the listener via
	// EffectiveListenerEnabled.
	if isMobile {
		cfg.Node.Type = config.NodeTypeClient
	}

	newNode, err := desktopNodeFromEnvironment(cfg.Node.Type, isMobile)
	if err != nil {
		return err
	}

	// cancelNode stops the node service (and every ctx-bound worker:
	// metrics collector, resource sampler, status notifier) on the
	// UI-driven shutdown path — see window.SetShutdown below.
	ctx, cancelNode := context.WithCancel(context.Background())

	// uiOwnsShutdown hands every resource below to the UI's own shutdown hook.
	//
	// On desktop app.Main never returns — the UI goroutine exits the process —
	// so the deferred cleanup here is the path for failures BEFORE the window
	// runs. On Android app.Main returns as soon as the Activity is up, while
	// the Activity and the UI goroutine keep running and keep using the node,
	// the bus and the database. Letting the fallback fire there closed the
	// state database out from under a live UI: everything after it got
	// "sql: database is closed".
	uiOwnsShutdown := false
	shutdown := desktopShutdown{cancel: cancelNode}
	defer func() {
		if !uiOwnsShutdown {
			shutdown.run()
		}
	}()

	// A corsa: link on the command line, on a desktop that answers a
	// clicked link by starting the program AGAIN (X11 and Wayland always,
	// macOS whenever the running instance is not the registered bundle).
	// Two things happen here, both before the sweeps below delete anything
	// and before the data directory is opened: an instance that is
	// already running takes the link and this process is done, or this
	// process claims the delivery socket so the NEXT launch hands its
	// link over instead of starting a second node on this identity.
	// Everywhere else this is a no-op: the platform delivers into the
	// live process.
	deepLinkSocket, deepLinkDelivered := beginDeepLinkDelivery(ctx,
		cfg.Node.EffectiveDataDir(), config.PortSuffix(cfg.Node.ListenAddress))
	if deepLinkDelivered {
		return nil
	}
	if deepLinkSocket != nil {
		shutdown.closeLinks = deepLinkSocket.Close
	}
	stage("profile")
	lock, err := appdata.LockProfile(cfg.Node.IdentityPath)
	if err != nil {
		return err
	}
	if lock != nil {
		shutdown.unlock = lock.Close
	}

	// Wipe attachment staging copies from previous runs before any UI
	// (and thus any new pick) exists — the one moment no draft or
	// failed-send entry can reference them. See file_attach_stream.go.
	cleanupAttachTmp()

	// Sweep console overflow directories orphaned by crashed processes
	// (console_output.go) — same moment, same reasoning: no console window
	// exists yet, so nothing can reference them.
	cleanupOrphanedConsoleOverflow(consoleOverflowRoot(), time.Now())
	cleanupOrphanedConsoleOverflow(legacyConsoleOverflowRoot(), time.Now())

	stage("identity")
	id, err := identity.LoadOrCreate(cfg.Node.IdentityPath)
	if err != nil {
		return err
	}

	log.Info().Str("address", id.Address).Str("path", cfg.Node.IdentityPath).Msg("desktop identity loaded")

	stage("settings")
	prefs, err := LoadPreferences(preferencePathForIdentity(cfg.Node.IdentityPath))
	if err != nil {
		return err
	}
	blocks, err := blocklist.Open(cfg.Node.IdentityPath, domain.PeerIdentityFromWire(id.Address))
	if err != nil {
		return fmt.Errorf("load blocked users: %w", err)
	}
	if prefs.Language != "" {
		cfg.App.Language = prefs.Language
	}

	eventBus := ebus.New()
	shutdown.stopBus = eventBus.Shutdown

	// The shared state database opens before any service exists: an
	// unreadable, foreign or unmigratable file must stop the process here,
	// while nothing has started writing, rather than surface later as
	// messages that silently fail to persist.
	stage("database")
	database, err := storage.Open(ctx, storage.Config{
		ExplicitPath:  cfg.Node.StateDBPath,
		DataDir:       cfg.Node.EffectiveDataDir(),
		ListenAddress: domain.ListenAddress(cfg.Node.ListenAddress),
		Owner:         domain.PeerIdentityFromWire(id.Address),
		Catalog:       migrations.Catalog(),
	})
	if err != nil {
		return fmt.Errorf("open state database: %w", err)
	}
	// The run that migrated an existing database through the
	// layered-delivery format owes the user a one-time notice: from now on
	// an earlier release no longer opens the file. Saved at once so a
	// restart before the window shows it does not lose it; a save that fails
	// still shows it this run.
	if prefs.noteLayeredDeliveryUpgrade(migrations.CrossedLayeredDelivery(database.OpenedAtVersion(), database.SchemaVersion())) {
		if err := prefs.Save(); err != nil {
			log.Warn().Err(err).Msg("layered_delivery_notice_save_failed")
		}
	}
	shutdown.closeDB = database.Close

	stage("node")
	nodeService, err := newNode(cfg.Node, id, eventBus)
	if err != nil {
		return fmt.Errorf("create desktop node: %w", err)
	}
	nodeService.RegisterUserBlocks(blocks)
	// A node that must not start (an unsafe or lost pin store, an unusable
	// connection budget) stops the app here, before any listener — pprof
	// included — and before the window: corsa-desktop shows the error, which names the path and
	// the fix, as its startup notice (cmd/corsa-desktop).
	if err := nodeService.StartupRefusal(); err != nil {
		return fmt.Errorf("node refuses to start: %w", err)
	}

	// Opt-in pprof profiling server (CORSA_PPROF_ADDR). Off by default;
	// loopback-only when set. See internal/core/debugserver. Empty addr
	// is a no-op (nil error); a non-empty addr that fails to start
	// (invalid / non-loopback / port in use) is fatal — the operator
	// explicitly asked for profiling, so silently continuing without it
	// would leave them debugging against a server that never came up.
	pprofShutdown, err := debugserver.Start(cfg.Node.PprofAddr)
	if err != nil {
		return fmt.Errorf("pprof debug server (CORSA_PPROF_ADDR=%q): %w", cfg.Node.PprofAddr, err)
	}
	shutdown.stopDebug = pprofShutdown
	runtime := NewNodeRuntime(nodeService)
	shutdown.waitNode = runtime.Wait
	client := service.NewDesktopClient(cfg.App, cfg.Node, id, nodeService, database)
	shutdown.closeClient = client.Close
	if err := client.BackfillEstablished(ctx, time.Now().UTC()); err != nil {
		log.Warn().Err(err).Msg("chatlog established backfill failed")
	}

	// Reactions a peer states arrive on the datagram plane and land in the
	// chatlog through this door. Registered before the node starts, for the
	// same reason the ebus subscribers below are.
	client.RegisterConversationControl(eventBus)

	fileBridge := service.NewFileTransferBridge(client)

	// NodeStatusMonitor aggregates network-layer state from ebus events.
	// It must subscribe BEFORE the node starts publishing — otherwise
	// early bootstrap events (initial peer connections, identity
	// discovery) are lost and the monitor starts with stale state.
	var statusMonitor *service.NodeStatusMonitor
	var router *service.DMRouter

	// Coalesce status-change notifications: NotifyStatusChanged deep-copies
	// the whole NodeStatus, so on a large mesh where peer counts / health /
	// traffic change continuously, forwarding every monitor change straight
	// through would deep-copy on every event and stall the UI. The coalescer
	// collapses a burst into at most one rebuild per window. Signal() is
	// cheap/non-blocking; the actual NotifyStatusChanged runs on the
	// coalescer's Run goroutine (started below).
	statusNotifier := service.NewStatusNotifyCoalescer(0, func() {
		if router != nil {
			router.NotifyStatusChanged()
		}
	})

	statusMonitor = service.NewNodeStatusMonitor(service.NodeStatusMonitorOpts{
		EventBus:  eventBus,
		Client:    client,
		OnChanged: statusNotifier.Signal,
		// Single-domain mutations (resource sample, traffic batch, route /
		// identity / aggregate change) take the lightweight path: patch just
		// the changed field on the cached snapshot instead of deep-copying
		// the whole NodeStatus. Cheap and bounded, so it runs inline on the
		// emitting goroutine rather than through the coalescer.
		OnPartialChanged: func(d service.NodeStatusDomain) {
			if router != nil {
				router.NotifyStatusDomainChanged(d)
			}
		},
	})
	statusMonitor.Start()

	router, err = service.NewDMRouter(client, service.DMRouterOpts{
		FileBridge: fileBridge, EventBus: eventBus, StatusMonitor: statusMonitor,
	})
	if err != nil {
		return fmt.Errorf("create dm router: %w", err)
	}
	shutdown.drainSends = router.DrainSends
	shutdown.stopLoops = router.StopLoops
	shutdown.drainRouter = router.ShutdownDrain
	if isMobile {
		// Phone layout: come up on the contact list. Without this the
		// router's startup would open the first conversation (and clear
		// its unread badge) before the user has seen the list — the UI's
		// own compact-mode guard only covers UI-initiated selection.
		router.SetStartupAutoSelect(false)
	}

	// Metrics collector — samples node traffic every second, keeps 1 hour history.
	// Create it BEFORE runtime.Start and Seed its baseline from the current
	// (zero) counters, so the first Record after runtime.Start captures the
	// genuine bootstrap handshake traffic as a real delta instead of either
	// losing it (previous behavior: first Record skipped delta computation)
	// or spiking it as a single-second burst (alternative: delta = totals with
	// prev=0). The 1s gap between ticker.C firings is the natural granularity
	// of the chart; seeding here makes that first bar honest.
	metricsCollector := metrics.NewCollector(nodeService)
	metricsCollector.Seed()

	// Start the node AFTER all ebus subscribers are registered and the
	// metrics collector baseline is captured.
	runtime.Start(ctx)

	shutdown.workers.Go(func() { metricsCollector.Run(ctx) })

	// Resource sampler — refreshes node memory + uptime into
	// service.NodeStatus once a second so the Info tab ticks live.
	// There is no ebus event for resource usage, so this dedicated
	// ticker is the resource-data analogue of the ebus deltas that keep
	// the other status fields fresh. Runs for the app lifetime.
	shutdown.workers.Go(func() { statusMonitor.RunResourceSampler(ctx) })

	// Drive the coalesced status-notify loop for the app lifetime. Bounds the
	// NodeStatus deep-copy rate under a status-event storm (see
	// service.StatusNotifyCoalescer).
	shutdown.workers.Go(func() { statusNotifier.Run(ctx) })

	// Build command table — single source of truth for all RPC commands.
	// Desktop UI calls this directly (no HTTP), HTTP server wraps it for external clients.
	cmdTable := rpc.NewCommandTable()
	rpc.RegisterAllCommands(cmdTable, nodeService, client, router, metricsCollector)
	rpc.RegisterDesktopOverrides(cmdTable, client, nodeService)

	// Start HTTP RPC server for external access (corsa-cli, third-party tools).
	// RPC is only started when authentication credentials are configured
	// (CORSA_RPC_USERNAME + CORSA_RPC_PASSWORD). Without auth, the server
	// is not created — prevents port conflicts when running multiple
	// instances and avoids exposing an unauthenticated control plane.
	//
	// Mobile never starts it, credentials or not: there is no practical
	// way to hand env credentials to an Android app process, no CLI to
	// serve, and an extra listening socket in a mobile app is pure attack
	// surface.
	// Shut down external commands before closing the router gates.
	if isMobile {
		log.Info().Msg("rpc server disabled on mobile")
	} else if cfg.RPC.AuthEnabled() {
		rpcServer, err := rpc.NewServer(cfg.RPC, cmdTable, nodeService)
		if err != nil {
			// Returned, not log.Fatal: os.Exit here would skip cancelNode,
			// the database close and every other deferred cleanup, with the
			// node already running.
			return fmt.Errorf("rpc server config invalid: %w", err)
		}

		if err := rpcServer.StartAsync(); err != nil {
			log.Error().Err(err).Msg("rpc server failed to start")
		}
		shutdown.stopRPC = rpcServer.ShutdownWithTimeout
	} else {
		log.Info().Msg("rpc server disabled: CORSA_RPC_USERNAME and CORSA_RPC_PASSWORD not set")
	}

	// Desktop UI gets CommandTable directly — no HTTP round-trip needed.
	stage("interface")
	window, err := NewWindow(client, router, eventBus, cmdTable, runtime, prefs)
	if err != nil {
		return fmt.Errorf("initialize desktop window: %w", err)
	}
	// The window now exists, so the link this process was started with —
	// and anything the socket has accepted since it was claimed above —
	// has somewhere to go.
	startDeepLinkDelivery(deepLinkSocket, window)

	// Opt-in GitHub release check. The loop runs for the application's
	// lifetime and withholds the request entirely while the preference is off,
	// which is the default — see internal/core/updatecheck. It is started
	// here, alongside the other ctx-bound workers, and only here: a headless
	// node (cmd/corsa-node) has no user to consent and never gets one.
	if githubReleaseChecks && window.releaseChecker != nil {
		shutdown.workers.Go(func() { window.RunReleaseChecker(ctx) })
	}

	shutdown.drainUI = window.drainUIOps
	window.SetShutdown(shutdown.run)
	// From here the UI owns the shutdown. On Android this is what keeps the
	// resources alive after app.Main returns; on desktop it changes nothing,
	// because app.Main does not return at all.
	uiOwnsShutdown = true
	stage("ready")
	return window.Run()
}

// Both a failed startup and UI exit own the same ordered shutdown. Each
// component registers its stage as soon as it exists, before the next
// operation that can fail. The UI takes ownership only after NewWindow.
type desktopShutdown struct {
	unlock                         func() error
	once                           sync.Once
	workers                        sync.WaitGroup
	closeLinks                     func() error
	stopRPC                        func(time.Duration) error
	stopDebug                      func(context.Context) error
	drainUI, drainSends, stopLoops func(time.Duration) bool
	cancel                         context.CancelFunc
	waitNode                       func(time.Duration) bool
	stopBus                        func()
	drainRouter, closeClient       func(time.Duration) bool
	closeDB                        func() error
}

func (s *desktopShutdown) run() {
	s.once.Do(s.stop)
}

func (s *desktopShutdown) stop() {
	if s.unlock != nil {
		defer func() { _ = s.unlock() }()
	}
	if s.closeLinks != nil {
		if err := s.closeLinks(); err != nil {
			log.Warn().Err(err).Msg("deep link socket close failed")
		}
	}
	clean := true
	if s.stopRPC != nil {
		if err := s.stopRPC(5 * time.Second); err != nil {
			log.Error().Err(err).Msg("rpc server shutdown failed")
			clean = false
		}
	}
	if s.stopDebug != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.stopDebug(ctx); err != nil {
			log.Warn().Err(err).Msg("profiling server shutdown failed")
		}
		cancel()
	}
	join := func(label string, fn func(time.Duration) bool, timeout time.Duration) {
		if fn != nil && !fn(timeout) {
			log.Warn().Str("stage", label).Dur("timeout", timeout).Msg("desktop shutdown timed out")
			clean = false
		}
	}
	// Let outstanding sends reach the wire before stopping publishers.
	join("ui", s.drainUI, 12*time.Second)
	join("sends", s.drainSends, 12*time.Second)
	join("router loops", s.stopLoops, 5*time.Second)
	s.cancel()
	join("node", s.waitNode, 5*time.Second)
	join("desktop workers", func(timeout time.Duration) bool { return waitDesktopStage(s.workers.Wait, timeout) }, 5*time.Second)

	// A timed-out publisher or RPC may still use the bus and database.
	// The bus can itself start router work, so it must drain first.
	if clean && s.stopBus != nil {
		clean = waitDesktopStage(s.stopBus, 10*time.Second)
		if !clean {
			log.Warn().Msg("event bus did not drain within 10s")
		}
	}
	if clean {
		join("router", s.drainRouter, 5*time.Second)
	}
	if clean {
		join("client", s.closeClient, 5*time.Second)
	}
	if !clean {
		log.Warn().Msg("shutdown incomplete: leaving state database open for crash-consistent WAL recovery on next start")
		return
	}
	if s.closeDB != nil {
		if err := s.closeDB(); err != nil {
			log.Error().Err(err).Msg("state database close failed")
		} else {
			log.Info().Msg("state database closed")
		}
	}
}

func waitDesktopStage(stop func(), timeout time.Duration) bool {
	done := make(chan struct{})
	go func() { defer close(done); stop() }()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}
