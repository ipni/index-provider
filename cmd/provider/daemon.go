package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	datatransfer "github.com/filecoin-project/go-data-transfer/v2/impl"
	dtnetwork "github.com/filecoin-project/go-data-transfer/v2/network"
	gstransport "github.com/filecoin-project/go-data-transfer/v2/transport/graphsync"
	"github.com/gammazero/fsutil"
	"github.com/ipfs/boxo/bootstrap"
	leveldb "github.com/ipfs/go-ds-leveldb"
	gsimpl "github.com/ipfs/go-graphsync/impl"
	gsnet "github.com/ipfs/go-graphsync/network"
	logging "github.com/ipfs/go-log/v2"
	"github.com/ipld/go-car/v2"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	"github.com/ipni/index-provider/cardatatransfer"
	"github.com/ipni/index-provider/cmd/provider/internal/config"
	"github.com/ipni/index-provider/engine"
	"github.com/ipni/index-provider/engine/policy"
	adminserver "github.com/ipni/index-provider/server/admin/http"
	droutingserver "github.com/ipni/index-provider/server/delegatedrouting/server"
	"github.com/ipni/index-provider/supplier"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/gologshim"
	"github.com/multiformats/go-multiaddr"
	"github.com/urfave/cli/v2"
)

var log = logging.Logger("command/reference-provider")

func init() {
	// Set go-log's slog handler as the application-wide default. This ensures
	// all slog-based logging uses go-log's formatting.
	slog.SetDefault(slog.New(logging.SlogHandler()))

	// Wire go-log's slog bridge to go-libp2p's gologshim. This provides
	// go-libp2p loggers with the "logger" attribute for per-subsystem level
	// control.
	gologshim.SetDefaultHandler(logging.SlogHandler())
}

var (
	ErrDaemonStart  = errors.New("daemon did not start correctly")
	ErrDaemonStop   = errors.New("daemon did not stop gracefully")
	ErrCleanupFiles = errors.New("unable to cleanup temporary files correctly")
)

const (
	// shutdownTimeout is the duration that a graceful shutdown has to complete
	shutdownTimeout = 5 * time.Second
)

var DaemonCmd = &cli.Command{
	Name:   "daemon",
	Usage:  "Starts a reference provider",
	Flags:  daemonFlags,
	Action: daemonCommand,
}

var carZeroLengthAsEOFFlagValue bool

var daemonFlags = []cli.Flag{
	&cli.BoolFlag{
		Name:        "carZeroLengthAsEOF",
		Aliases:     []string{"cz"},
		Usage:       "Specifies whether zero-length blocks in CAR should be consideted as EOF.",
		Value:       false, // Default to disabled, consistent with go-car/v2 defaults.
		Destination: &carZeroLengthAsEOFFlagValue,
	},
	&cli.StringFlag{
		Name:     "log-level",
		Usage:    "Set the log level",
		EnvVars:  []string{"GOLOG_LOG_LEVEL"},
		Value:    "info",
		Required: false,
	},
}

func daemonCommand(cctx *cli.Context) error {
	err := logging.SetLogLevel("*", cctx.String("log-level"))
	if err != nil {
		return err
	}

	cfg, err := config.Load("")
	if err != nil {
		if errors.Is(err, config.ErrNotInitialized) {
			return errors.New("reference provider is not initialized\nTo initialize, run using the \"init\" command")
		}
		return fmt.Errorf("cannot load config file: %w", err)
	}

	// Initialize libp2p host
	ctx, cancelp2p := context.WithCancel(cctx.Context)
	defer cancelp2p()

	peerID, privKey, err := cfg.Identity.DecodeOrCreate(cctx.App.Writer)
	if err != nil {
		return err
	}

	syncPolicy, err := policy.New(cfg.Ingest.SyncPolicy.Allow, cfg.Ingest.SyncPolicy.Except)
	if err != nil {
		return err
	}

	p2pmaddr, err := multiaddr.NewMultiaddr(cfg.ProviderServer.ListenMultiaddr)
	if err != nil {
		return fmt.Errorf("bad p2p address in config %s: %s", cfg.ProviderServer.ListenMultiaddr, err)
	}
	h, err := libp2p.New(
		// Use the keypair generated during init
		libp2p.Identity(privKey),
		// Listen to p2p addr specified in config
		libp2p.ListenAddrs(p2pmaddr),
	)
	if err != nil {
		return err
	}
	log.Infow("libp2p host initialized", "host_id", h.ID(), "multiaddr", p2pmaddr)

	// Initialize datastore
	if cfg.Datastore.Type != "levelds" {
		return fmt.Errorf("only levelds datastore type supported, %q not supported", cfg.Datastore.Type)
	}
	dataStorePath, err := config.Path("", cfg.Datastore.Dir)
	if err != nil {
		return err
	}
	err = dirWritable(dataStorePath)
	if err != nil {
		return err
	}
	ds, err := leveldb.NewDatastore(dataStorePath, nil)
	if err != nil {
		return err
	}

	gsnet := gsnet.NewFromLibp2pHost(h)
	dtNet := dtnetwork.NewFromLibp2pHost(h)
	gs := gsimpl.New(context.Background(), gsnet, cidlink.DefaultLinkSystem())
	tp := gstransport.NewTransport(h.ID(), gs)
	dt, err := datatransfer.NewDataTransfer(ds, dtNet, tp)
	if err != nil {
		return err
	}
	err = dt.Start(context.Background())
	if err != nil {
		return err
	}

	httpListenAddr, err := cfg.Ingest.HttpPublisher.ListenNetAddr()
	if err != nil {
		return err
	}

	// Delegated routing publishes advertisements for the IPFS node, signed
	// by the node's key.
	providerKey, acceptedProvider, unsafeSign, err := cfg.DelegatedRouting.SigningKey(peerID)
	if err != nil {
		return err
	}
	var providerKeys []crypto.PrivKey
	if providerKey != nil {
		providerKeys = append(providerKeys, providerKey)
	}
	if unsafeSign {
		log.Warnw("DelegatedRouting.UnsafeSignWithPublisherKey is set: the IPFS node's advertisements are signed with this index-provider's key. "+
			"Indexers reject them unless explicitly configured to accept them; set DelegatedRouting.ProviderKey instead.", "publisher", peerID)
	}

	// Starting provider core
	eng, err := engine.New(
		engine.WithDatastore(ds),
		engine.WithDirectAnnounce(cfg.DirectAnnounce.URLs...),
		engine.WithHost(h),
		engine.WithEntriesCacheCapacity(cfg.Ingest.LinkCacheSize),
		engine.WithChainedEntries(cfg.Ingest.LinkedChunkSize),
		engine.WithTopicName(cfg.Ingest.PubSubTopic),
		engine.WithPublisherKind(engine.PublisherKind(cfg.Ingest.PublisherKind)),
		engine.WithHttpPublisherListenAddr(httpListenAddr),
		engine.WithHttpPublisherAnnounceAddr(cfg.Ingest.HttpPublisher.AnnounceMultiaddr),
		engine.WithPubsubAnnounce(!cfg.DirectAnnounce.NoPubsubAnnounce),
		engine.WithSyncPolicy(syncPolicy),
		engine.WithRetrievalPeerID(cfg.ProviderServer.RetrievalPeerID),
		engine.WithRetrievalAddrs(cfg.ProviderServer.RetrievalMultiaddrs...),
		engine.WithProviderKeys(providerKeys...),
		engine.WithUnsafeSignWithPublisherKey(unsafeSign),
	)
	if err != nil {
		return err
	}

	err = eng.Start(ctx)
	if err != nil {
		return err
	}

	// Instantiate CAR supplier and register it as the multihash lister onto the engine.
	cs := supplier.NewCarSupplier(eng, ds, car.ZeroLengthSectionAsEOF(carZeroLengthAsEOFFlagValue))

	// Start serving CAR files for retrieval requests
	err = cardatatransfer.StartCarDataTransfer(dt, cs)
	if err != nil {
		return err
	}

	// TODO: unclear why the admin config takes multiaddr if it is always converted to net addr; simplify.
	addr, err := cfg.AdminServer.ListenNetAddr()
	if err != nil {
		return err
	}

	adminSvr, err := adminserver.New(
		h,
		eng,
		cs,
		adminserver.WithListenAddr(addr),
		adminserver.WithReadTimeout(time.Duration(cfg.AdminServer.ReadTimeout)),
		adminserver.WithWriteTimeout(time.Duration(cfg.AdminServer.WriteTimeout)),
	)

	if err != nil {
		return err
	}
	log.Infow("admin server initialized", "address", cfg.AdminServer.ListenMultiaddr)

	adminErrChan := make(chan error, 1)
	fmt.Fprintf(cctx.App.ErrWriter, "Starting admin server on %s ...", cfg.AdminServer.ListenMultiaddr)
	go func() {
		adminErrChan <- adminSvr.Start()
	}()

	droutingErrChan := make(chan error, 1)
	// If there are bootstrap peers and bootstrapping is enabled, then try to
	// connect to the minimum set of peers.
	if len(cfg.Bootstrap.Peers) != 0 && cfg.Bootstrap.MinimumPeers != 0 {
		addrs, err := cfg.Bootstrap.PeerAddrs()
		if err != nil {
			return fmt.Errorf("bad bootstrap peer: %s", err)
		}

		bootCfg := bootstrap.BootstrapConfigWithPeers(addrs)
		bootCfg.MinPeerThreshold = cfg.Bootstrap.MinimumPeers

		bootstrapper, err := bootstrap.Bootstrap(peerID, h, nil, bootCfg)
		if err != nil {
			return fmt.Errorf("bootstrap failed: %s", err)
		}
		defer bootstrapper.Close()
	}

	// setting up delegated routing server
	var droutingSrv *droutingserver.Server
	if len(cfg.DelegatedRouting.ListenMultiaddr) != 0 {
		droutingAddr, err := cfg.DelegatedRouting.ListenNetAddr()
		if err != nil {
			return err
		}

		droutingOpts := []droutingserver.Option{
			droutingserver.WithListenAddr(droutingAddr),
			droutingserver.WithReadTimeout(time.Duration(cfg.DelegatedRouting.ReadTimeout)),
			droutingserver.WithWriteTimeout(time.Duration(cfg.DelegatedRouting.WriteTimeout)),
			droutingserver.WithAdFlushFrequency(time.Duration(cfg.DelegatedRouting.AdFlushFrequency)),
		}
		if acceptedProvider != "" {
			// This index-provider can sign only for acceptedProvider. Without
			// ProviderID, the IPFS node's peer ID is known only from its
			// provide requests, which show whether it is acceptedProvider.
			log.Infow("Delegated routing accepts provide requests only for the provider it has the key of", "provider", acceptedProvider)
			droutingOpts = append(droutingOpts, droutingserver.WithAcceptedProvider(acceptedProvider))
		}
		droutingSrv, err = droutingserver.New(
			time.Duration(cfg.DelegatedRouting.CidTtl),
			cfg.DelegatedRouting.ChunkSize,
			cfg.DelegatedRouting.SnapshotSize,
			cfg.DelegatedRouting.DsPageSize,
			cfg.DelegatedRouting.ProviderID,
			cfg.DelegatedRouting.Addrs,
			eng,
			ds,
			droutingOpts...,
		)

		if err != nil {
			return err
		}
		log.Infow("delegated routing server initialized", "address", cfg.DelegatedRouting.ListenMultiaddr)

		fmt.Fprintf(cctx.App.ErrWriter, "Starting delegated routing server on %s ...", cfg.DelegatedRouting.ListenMultiaddr)
		go func() {
			droutingErrChan <- droutingSrv.Start()
		}()
	}

	var finalErr error
	// Keep process running.
	select {
	case <-cctx.Done():
	case err = <-adminErrChan:
		log.Errorw("Failed to start admin server", "err", err)
		finalErr = ErrDaemonStart
	case err = <-droutingErrChan:
		log.Errorw("Failed to start delegated routing server", "err", err)
		finalErr = ErrDaemonStart
	}

	log.Infow("Shutting down daemon")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	go func() {
		// Wait for context to be canceled. If timeout, then exit with error.
		<-shutdownCtx.Done()
		if shutdownCtx.Err() == context.DeadlineExceeded {
			fmt.Println("Timed out on shutdown, terminating...")
			os.Exit(-1)
		}
	}()

	if err = eng.Shutdown(); err != nil {
		log.Errorf("Error closing provider core: %s", err)
		finalErr = ErrDaemonStop
	}

	if err = ds.Close(); err != nil {
		log.Errorf("Error closing provider datastore: %s", err)
		finalErr = ErrDaemonStop
	}

	// cancel libp2p server
	cancelp2p()

	if err = adminSvr.Shutdown(shutdownCtx); err != nil {
		log.Errorw("Error shutting down admin server: %s", err)
		finalErr = ErrDaemonStop
	}
	if droutingSrv != nil {
		if err = droutingSrv.Shutdown(shutdownCtx); err != nil {
			log.Errorw("Error shutting down delegated routing server.", "err", err)
			finalErr = ErrDaemonStop
		}
	}
	log.Infow("node stopped")
	return finalErr
}

// dirWritable checks if a directory is writable. If the directory does
// not exist it is created with writable permission.
func dirWritable(dir string) error {
	var err error
	dir, err = fsutil.ExpandHome(dir)
	if err != nil {
		return err
	}
	return fsutil.DirWritable(dir)
}
