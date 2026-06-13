package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/oilfield/lwd-pulse-decoder/internal/model"
	"github.com/oilfield/lwd-pulse-decoder/internal/server"
	"github.com/oilfield/lwd-pulse-decoder/internal/storage"
	"github.com/oilfield/lwd-pulse-decoder/pkg/config"
)

var (
	frameCount atomic.Uint64
	byteCount  atomic.Uint64
)

func main() {
	cfg := config.Default()

	batcher, err := storage.NewAsyncBatcher(cfg)
	if err != nil {
		log.Fatalf("Failed to init storage batcher: %v", err)
	}
	defer batcher.Stop()

	frameHandler := func(frame *model.MptFrame) error {
		frameCount.Add(1)
		byteCount.Add(uint64(len(frame.RawPayload)))
		points := storage.FrameToPoints(frame)
		for _, p := range points {
			batcher.Enqueue(p)
		}
		return nil
	}

	srv := server.New(cfg, frameHandler)
	if err := srv.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
	defer srv.Stop()

	log.Println("LWD Pulse Decoder engine started")
	log.Printf("TCP: %s  UDP: %s", cfg.TCP.ListenAddr, cfg.UDP.ListenAddr)
	log.Printf("Storage: %s batch=%d flush=%dms", cfg.Storage.Type, cfg.Storage.BatchSize, cfg.Storage.FlushIntervalMs)

	go statsPrinter(srv, batcher)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	log.Printf("Received signal %v, shutting down...", sig)
}

func statsPrinter(srv *server.Server, batcher *storage.AsyncBatcher) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var lastFrames uint64
	var lastBytes uint64
	for range ticker.C {
		written, dropped, queued := batcher.Stats()
		curFrames := frameCount.Load()
		curBytes := byteCount.Load()
		fps := float64(curFrames-lastFrames) / 5.0
		bps := float64(curBytes-lastBytes) / 5.0
		fmt.Printf("[STATS] frames=%d | %.1f fps %.1f B/s | tcp_conns=%d | storage: written=%d dropped=%d queued=%d\n",
			curFrames, fps, bps, srv.TCPConnCount(), written, dropped, queued)
		lastFrames = curFrames
		lastBytes = curBytes
	}
}
