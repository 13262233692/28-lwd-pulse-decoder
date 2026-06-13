package monitor

import (
	"sync"
	"time"

	"github.com/oilfield/lwd-pulse-decoder/internal/model"
)

type SignalQuality struct {
	SyncLossCount    uint64
	CRCErrors        uint64
	FrameRate        float64
	ByteRate         float64
	SignalNoiseRatio float64
	LastFrameTime    time.Time
	RecoveryCount    uint64
}

type Monitor struct {
	mu              sync.RWMutex
	quality         SignalQuality
	frameTimes      []time.Time
	frameTimeIdx    int
	frameTimeCap    int
	bytesInWindow   uint64
	windowStart     time.Time
	onSyncLoss      []func()
	onRecovery      []func()
}

func NewMonitor() *Monitor {
	return &Monitor{
		frameTimeCap: 1000,
		frameTimes:   make([]time.Time, 1000),
		windowStart:  time.Now(),
	}
}

func (m *Monitor) OnFrameDecoded(frame *model.MptFrame) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	m.quality.LastFrameTime = now
	m.frameTimes[m.frameTimeIdx] = now
	m.frameTimeIdx = (m.frameTimeIdx + 1) % m.frameTimeCap

	elapsed := now.Sub(m.windowStart).Seconds()
	if elapsed > 0 {
		m.quality.FrameRate = float64(m.frameTimeIdx) / elapsed
		if elapsed > 60 {
			m.frameTimeIdx = 0
			m.windowStart = now
		}
	}

	if m.quality.SyncLossCount > 0 && now.Sub(m.quality.LastFrameTime) < 5*time.Second {
		m.quality.RecoveryCount++
		for _, fn := range m.onRecovery {
			fn()
		}
	}
	m.quality.SyncLossCount = 0
}

func (m *Monitor) OnCRCError() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.quality.CRCErrors++
}

func (m *Monitor) OnSyncLoss() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.quality.SyncLossCount++
	for _, fn := range m.onSyncLoss {
		fn()
	}
}

func (m *Monitor) OnBytesRead(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bytesInWindow += uint64(n)
	elapsed := time.Since(m.windowStart).Seconds()
	if elapsed > 0 {
		m.quality.ByteRate = float64(m.bytesInWindow) / elapsed
	}
	if elapsed > 60 {
		m.bytesInWindow = 0
		m.windowStart = time.Now()
	}
}

func (m *Monitor) Quality() SignalQuality {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.quality
}

func (m *Monitor) OnSyncLossHandler(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onSyncLoss = append(m.onSyncLoss, fn)
}

func (m *Monitor) OnRecoveryHandler(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onRecovery = append(m.onRecovery, fn)
}

func (m *Monitor) IsHealthy() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.quality.LastFrameTime.IsZero() {
		return false
	}
	return time.Since(m.quality.LastFrameTime) < 30*time.Second && m.quality.CRCErrors < 100
}
