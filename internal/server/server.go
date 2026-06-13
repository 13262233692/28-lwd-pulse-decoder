package server

import (
	"context"
	"sync"

	"github.com/oilfield/lwd-pulse-decoder/internal/codec"
	"github.com/oilfield/lwd-pulse-decoder/pkg/config"
)

type Server struct {
	cfg       *config.Config
	handler   codec.FrameHandler
	tcpSrv    *TCPServer
	udpSrv    *UDPServer
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

func New(cfg *config.Config, handler codec.FrameHandler) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		cfg:     cfg,
		handler: handler,
		ctx:     ctx,
		cancel:  cancel,
	}
}

func (s *Server) Start() error {
	if s.cfg.TCP.Enabled {
		s.tcpSrv = NewTCPServer(s.cfg, s.handler)
		if err := s.tcpSrv.Start(); err != nil {
			return err
		}
	}
	if s.cfg.UDP.Enabled {
		s.udpSrv = NewUDPServer(s.cfg, s.handler)
		if err := s.udpSrv.Start(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) Stop() {
	s.cancel()
	if s.tcpSrv != nil {
		s.tcpSrv.Stop()
	}
	if s.udpSrv != nil {
		s.udpSrv.Stop()
	}
	s.wg.Wait()
}

func (s *Server) TCPConnCount() int64 {
	if s.tcpSrv != nil {
		return s.tcpSrv.ConnCount()
	}
	return 0
}
