package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"aegisplane/internal/control"
	"aegisplane/internal/core"
	"aegisplane/internal/egress"
	"aegisplane/internal/objstore"
	"aegisplane/internal/obs"
	"aegisplane/internal/router"
	"aegisplane/internal/store"
	"aegisplane/internal/worker"
	"golang.org/x/sync/errgroup"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("aegis", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "session":
			return runSession(ctx, args[1:])
		case "run":
			return runAgent(ctx, args[1:])
		case "replay":
			fs := flag.NewFlagSet("replay", flag.ContinueOnError)
			dsn := fs.String("pg-dsn", "", "PostgreSQL DSN")
			tenant := fs.String("tenant", "", "tenant ID")
			actor := fs.String("actor", "", "actor UUID")
			if err := fs.Parse(args[1:]); err != nil {
				return err
			}
			id, err := core.ParseUUID(*actor)
			if err != nil {
				return err
			}
			if *tenant == "" {
				return errors.New("replay requires -tenant")
			}
			st, err := store.Open(ctx, *dsn)
			if err != nil {
				return err
			}
			defer st.Close()
			return control.RunReplay(ctx, st, core.TenantID(*tenant), id, os.Stdout)
		}
	}
	fs := flag.NewFlagSet("aegis", flag.ContinueOnError)
	mode := fs.String("mode", "control", "control, worker, egress, or router")
	listen := fs.String("listen", "127.0.0.1:8080", "TCP listen address")
	dsn := fs.String("pg-dsn", "", "PostgreSQL DSN")
	migrate := fs.Bool("migrate", false, "apply database migrations")
	v0 := fs.String("vllm0", "http://127.0.0.1:8000", "first vLLM backend")
	v1 := fs.String("vllm1", "http://127.0.0.1:8001", "second vLLM backend, empty for single-GPU mode")
	totalBlocks := fs.Int("total-blocks", 0, "configured vLLM KV blocks per backend when /metrics exposes only usage_perc")
	treeAware := fs.Bool("tree-aware", true, "enable shared-prefix tree KV accounting")
	routerURL := fs.String("router-url", "", "router notification base URL")
	uds := fs.String("uds-path", "", "egress Unix socket path")
	uid := fs.Uint64("uds-uid", 1000, "allowed Unix peer UID")
	capSecret := fs.String("cap-secret", "", "egress capability signing key")
	secrets := make(map[core.TenantID][]byte)
	fs.Func("tenant-secret", "tenant=secret (repeatable)", func(pair string) error {
		t, key, ok := strings.Cut(pair, "=")
		if !ok || t == "" || key == "" {
			return errors.New("expected tenant=secret")
		}
		secrets[core.TenantID(t)] = []byte(key)
		return nil
	})
	var cfg worker.DriverConfig
	fs.StringVar(&cfg.RunscBin, "runsc-bin", "runsc", "runsc executable")
	fs.StringVar(&cfg.BtrfsRoot, "btrfs-root", "/var/lib/aegis", "btrfs storage root")
	fs.StringVar(&cfg.CheckpointRoot, "checkpoint-root", "/var/lib/aegis/checkpoints", "checkpoint directory")
	fs.StringVar(&cfg.CgroupSlice, "cgroup-slice", "", "worker cgroup slice")
	fs.StringVar(&cfg.RuntimeFingerprint, "fingerprint", "", "sandbox runtime fingerprint")
	cfg.DrainTimeout = 2 * time.Second
	interval := fs.Duration("gc-interval", time.Minute, "manifest collection interval")
	hosts := fs.String("allow-hosts", "", "comma-separated egress hosts")
	workerID := fs.String("worker-id", "worker-1", "worker identity")
	workerEndpoint := fs.String("worker-endpoint", "", "advertised worker URL")
	opsDir := fs.String("ops-dir", "/var/lib/aegis/operations", "durable RPC operations")
	opsRetention := fs.Duration("ops-retention", 15*time.Minute, "worker operation replay retention")
	policyFile := fs.String("egress-policy", "", "egress policy JSON")
	vaultFile := fs.String("vault-file", "", "vault JSON")
	loopback := fs.Bool("allow-loopback-upstream", false, "allow loopback upstreams")
	adminListen := fs.String("admin-listen", "127.0.0.1:0", "egress admin address, empty disables")
	controlURL := fs.String("control-url", "", "control base URL")
	leaderElect := fs.Bool("leader-elect", true, "elect a single control background leader via PG advisory lock")
	autoHibernate := fs.Bool("auto-hibernate", true, "automatically suspend idle actors")
	minDwell := fs.Duration("hib-min-dwell", 60*time.Second, "minimum idle dwell")
	cooldown := fs.Duration("hib-cooldown", 120*time.Second, "hibernate cooldown")
	var objectCfg objstore.Config
	fs.StringVar(&objectCfg.Endpoint, "minio-endpoint", "", "MinIO endpoint")
	fs.StringVar(&objectCfg.AccessKey, "minio-access-key", "", "MinIO access key")
	fs.StringVar(&objectCfg.SecretKey, "minio-secret-key", "", "MinIO secret key")
	fs.StringVar(&objectCfg.Bucket, "minio-bucket", "aegis", "MinIO bucket")
	fs.BoolVar(&objectCfg.UseSSL, "minio-ssl", false, "MinIO TLS")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var objectStore *objstore.Store
	if objectCfg.Endpoint != "" {
		var err error
		objectStore, err = objstore.New(objectCfg)
		if err != nil {
			return err
		}
	}
	metrics := obs.NewMetrics()
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	var st *store.Store
	var err error
	if *mode == "control" || *mode == "worker" || (*mode == "egress" && *dsn != "") {
		st, err = store.Open(ctx, *dsn)
		if err != nil {
			return err
		}
		defer st.Close()
		if *migrate {
			if err = st.Migrate(ctx); err != nil {
				return err
			}
		}
	}
	var handler http.Handler = mux
	var backgrounds []func(context.Context) error
	var admin *http.Server
	var adminListener net.Listener
	var listener net.Listener
	switch *mode {
	case "worker":
		if *opsRetention <= 0 {
			return errors.New("-ops-retention must be positive")
		}
		if *uid > math.MaxUint32 {
			return errors.New("invalid -uds-uid")
		}
		cfg.UDSUID, cfg.UDSGID = int(*uid), int(*uid)
		driver, err := worker.NewRunscDriver(cfg)
		if err != nil {
			return err
		}
		endpoint := *workerEndpoint
		if endpoint == "" {
			endpoint = "http://" + *listen
		}
		bin := ""
		if *capSecret != "" {
			bin, err = os.Executable()
			if err != nil {
				return err
			}
		}
		ws := worker.NewServer(worker.ServerConfig{WorkerID: *workerID, Endpoint: endpoint, Incarnation: core.NewActorUID().String(), RuntimeFingerprint: cfg.RuntimeFingerprint, OpsDir: *opsDir, OpsRetention: *opsRetention, BtrfsRoot: cfg.BtrfsRoot, CheckpointRoot: cfg.CheckpointRoot, UDSRoot: "/run/aegis", EgressBin: bin, PGDSN: *dsn, CapSecret: *capSecret, EgressPolicyFile: *policyFile, VaultFile: *vaultFile, UDSUID: int(*uid), UDSGID: int(*uid), AllowLoopbackUpstream: *loopback, Driver: driver, Store: st, ObjStore: objectStore, Metrics: metrics})
		if err := ws.RecoverHandles(ctx); err != nil {
			return err
		}
		handler = ws.Handler()
		backgrounds = append(backgrounds, ws.RunHeartbeat, ws.RunMarkerGC)
	case "control":
		if *interval <= 0 {
			return errors.New("-gc-interval must be positive")
		}
		cs := control.NewServer(control.ServerConfig{Store: st, ObjStore: objectStore, Metrics: metrics, Hibernate: core.NewHysteresisController(core.DefaultHibernateConfig()), RouterURL: *routerURL, TenantSecrets: secrets, CapSecret: []byte(*capSecret), RuntimeFingerprint: cfg.RuntimeFingerprint, WorkspaceRoot: filepath.Join(cfg.BtrfsRoot, "workspaces"), CheckpointRoot: cfg.CheckpointRoot, UDSRoot: "/run/aegis"})
		handler = cs.Handler()
		runLoops := func(loopCtx context.Context) error {
			g, gctx := errgroup.WithContext(loopCtx)
			loops := []func(context.Context) error{
				control.NewReconciler(cs).Run,
				control.NewGCWorker(st, objectStore, cs.HTTPClient, *interval, 16).Run,
			}
			if *autoHibernate {
				loops = append(loops, control.NewHibernateLoop(cs, *minDwell, *cooldown).Run)
			}
			for _, fn := range loops {
				g.Go(func() error {
					err := fn(gctx)
					if errors.Is(err, context.Canceled) {
						return nil
					}
					return err
				})
			}
			return g.Wait()
		}
		if *leaderElect {
			elector := control.NewLeaderElector(st, metrics)
			backgrounds = append(backgrounds, func(bgCtx context.Context) error {
				return elector.Run(bgCtx, runLoops)
			})
		} else {
			metrics.SetControlLeader(true)
			backgrounds = append(backgrounds, runLoops)
		}
	case "router":
		backends := [2]core.InferenceBackend{}
		for i, url := range []string{*v0, *v1} {
			if url != "" {
				backends[i] = &router.VLLMBackend{Backend: core.BackendID(i), BaseURL: url, Client: http.DefaultClient, TotalBlocks: *totalBlocks}
			}
		}
		policy := router.DefaultPolicy()
		trie := router.NewPrefixTrie()
		trie.FlatMode = !*treeAware
		scheduler := router.NewScheduler(trie, router.NewRoomCache(policy.HeadroomFrac), backends, policy)
		proxy := router.NewProxy(scheduler, secrets, *controlURL)
		mux.Handle("/", proxy)
		backgrounds = append(backgrounds, func(ctx context.Context) error { proxy.Run(ctx); return nil })
	case "egress":
		if *capSecret == "" {
			return errors.New("egress requires -cap-secret")
		}
		allowed := map[string]bool{}
		for _, host := range strings.Split(*hosts, ",") {
			host = strings.TrimSpace(host)
			if host != "" {
				name, _, err := core.NormalizeHostPath(host, "/")
				if err != nil {
					return err
				}
				allowed[name] = true
			}
		}
		allow := &egress.Allowlist{PhaseHosts: map[core.Phase]map[string]bool{core.PhaseSetup: allowed, core.PhaseRead: allowed, core.PhaseExecute: allowed, core.PhaseCommit: allowed}}
		if *policyFile != "" {
			allow, err = egress.LoadPolicyFile(*policyFile)
			if err != nil {
				return err
			}
		}
		vault, err := egress.LoadVault(*vaultFile, "AEGIS_VAULT_")
		if err != nil {
			return err
		}
		if st == nil {
			mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { http.Error(w, "PostgreSQL fence unavailable", 503) })
		} else {
			ep := egress.NewProxy(st, allow, vault, []byte(*capSecret), metrics)
			ep.SetAllowLoopbackUpstream(*loopback)
			mux.Handle("/", ep)
			if *adminListen != "" {
				adminListener, err = net.Listen("tcp", *adminListen)
				if err != nil {
					return err
				}
				admin = &http.Server{Handler: ep.AdminHandler(), ReadHeaderTimeout: 5 * time.Second}
				slog.Info("egress admin listening", "address", adminListener.Addr().String())
			}
		}
		if *uds != "" {
			if *uid > math.MaxUint32 {
				return errors.New("invalid -uds-uid")
			}
			listener, err = egress.ListenSandboxUDS(*uds, uint32(*uid))
		}
	default:
		return fmt.Errorf("unknown mode %q", *mode)
	}
	if err != nil {
		return err
	}
	if listener == nil {
		listener, err = net.Listen("tcp", *listen)
		if err != nil {
			return err
		}
	}
	group, ctx := errgroup.WithContext(ctx)
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	for _, background := range backgrounds {
		group.Go(func() error {
			err := background(ctx)
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		})
	}
	if admin != nil {
		group.Go(func() error {
			e := admin.Serve(adminListener)
			if errors.Is(e, http.ErrServerClosed) {
				return nil
			}
			return e
		})
	}
	group.Go(func() error {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	group.Go(func() error {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if admin != nil {
			defer admin.Shutdown(shutdown)
		}
		return server.Shutdown(shutdown)
	})
	return group.Wait()
}
