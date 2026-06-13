package server

import (
	"context"
	"log"
	"net"

	"github.com/oilfield/lwd-pulse-decoder/internal/codec"
	"github.com/oilfield/lwd-pulse-decoder/pkg/config"
)

type UDPServer struct {
	cfg      *config.Config
	handler  codec.FrameHandler
	conn     net.PacketConn
	decoder  *codec.MptDecoder
	ctx      context.Context
	cancel   context.CancelFunc
}

func NewUDPServer(cfg *config.Config, handler codec.FrameHandler) *UDPServer {
	ctx, cancel := context.WithCancel(context.Background())
	return &UDPServer{
		cfg:     cfg,
		handler: handler,
		ctx:     ctx,
		cancel:  cancel,
	}
}

func (s *UDPServer) Start() error {
	pc, err := net.ListenPacket("udp", s.cfg.UDP.ListenAddr)
	if err != nil {
		return err
	}
	s.conn = pc
	s.decoder = codec.NewMptDecoder(s.handler)
	log.Printf("[UDP] listening on %s", s.cfg.UDP.ListenAddr)
	go s.readLoop()
	return nil
}

func (s *UDPServer) Stop() {
	s.cancel()
	if s.conn != nil {
		s.conn.Close()
	}
}

func (s *UDPServer) readLoop() {
	buf := make([]byte, s.cfg.UDP.ReadBufferSize)
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}
		n, addr, err := s.conn.ReadFrom(buf)
		if err != nil {
			if s.ctx.Err() != nil {
				return
			}
			log.Printf("[UDP] read error from %s: %v", addr.String(), err)
			continue
		}
		if n > 0 {
			if derr := s.decoder.Feed(buf[:n]); derr != nil {
				log.Printf("[UDP] decoder feed error: %v", derr)
			}
		}
	}
}
