package server

import (
	"bufio"
	"context"
	"log"
	"net"
	"sync"
	"sync/atomic"

	"github.com/oilfield/lwd-pulse-decoder/internal/codec"
	"github.com/oilfield/lwd-pulse-decoder/pkg/config"
)

type TCPServer struct {
	cfg       *config.Config
	handler   codec.FrameHandler
	listener  net.Listener
	conns     sync.Map
	connCount int64
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

func NewTCPServer(cfg *config.Config, handler codec.FrameHandler) *TCPServer {
	ctx, cancel := context.WithCancel(context.Background())
	return &TCPServer{
		cfg:     cfg,
		handler: handler,
		ctx:     ctx,
		cancel:  cancel,
	}
}

func (s *TCPServer) Start() error {
	ln, err := net.Listen("tcp", s.cfg.TCP.ListenAddr)
	if err != nil {
		return err
	}
	s.listener = ln
	log.Printf("[TCP] listening on %s", s.cfg.TCP.ListenAddr)
	s.wg.Add(1)
	go s.acceptLoop()
	return nil
}

func (s *TCPServer) Stop() {
	s.cancel()
	if s.listener != nil {
		s.listener.Close()
	}
	s.conns.Range(func(key, value interface{}) bool {
		if conn, ok := value.(net.Conn); ok {
			conn.Close()
		}
		return true
	})
	s.wg.Wait()
}

func (s *TCPServer) ConnCount() int64 {
	return atomic.LoadInt64(&s.connCount)
}

func (s *TCPServer) acceptLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}
		conn, err := s.listener.Accept()
		if err != nil {
			if s.ctx.Err() != nil {
				return
			}
			log.Printf("[TCP] accept error: %v", err)
			continue
		}
		atomic.AddInt64(&s.connCount, 1)
		remoteAddr := conn.RemoteAddr().String()
		log.Printf("[TCP] new connection from %s (total: %d)", remoteAddr, atomic.LoadInt64(&s.connCount))
		s.conns.Store(remoteAddr, conn)
		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

func (s *TCPServer) handleConn(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		remoteAddr := conn.RemoteAddr().String()
		conn.Close()
		s.conns.Delete(remoteAddr)
		atomic.AddInt64(&s.connCount, -1)
		log.Printf("[TCP] connection closed %s (total: %d)", remoteAddr, atomic.LoadInt64(&s.connCount))
	}()

	decoder := codec.NewMptDecoder(s.handler)
	reader := bufio.NewReaderSize(conn, s.cfg.TCP.ReadBufferSize)
	buf := make([]byte, s.cfg.TCP.ReadBufferSize)

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}
		n, err := reader.Read(buf)
		if err != nil {
			if s.ctx.Err() != nil {
				return
			}
			log.Printf("[TCP] read error from %s: %v", conn.RemoteAddr().String(), err)
			return
		}
		if n > 0 {
			if derr := decoder.Feed(buf[:n]); derr != nil {
				log.Printf("[TCP] decoder feed error: %v", derr)
			}
		}
	}
}
