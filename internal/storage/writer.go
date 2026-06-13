package storage

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/oilfield/lwd-pulse-decoder/internal/model"
	"github.com/oilfield/lwd-pulse-decoder/pkg/config"
)

type Writer interface {
	Write(points []model.TimeSeriesPoint) error
	Close() error
}

type AsyncBatcher struct {
	cfg         *config.Config
	writer      Writer
	queue       chan model.TimeSeriesPoint
	batch       []model.TimeSeriesPoint
	mu          sync.Mutex
	flushTimer  *time.Ticker
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	dropped     uint64
	written     uint64
}

func NewAsyncBatcher(cfg *config.Config) (*AsyncBatcher, error) {
	var writer Writer
	var err error
	switch cfg.Storage.Type {
	case "influxdb":
		writer, err = NewInfluxDBWriter(cfg)
		if err != nil {
			return nil, err
		}
	default:
		writer = &noopWriter{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &AsyncBatcher{
		cfg:        cfg,
		writer:     writer,
		queue:      make(chan model.TimeSeriesPoint, cfg.Storage.MaxQueueSize),
		batch:      make([]model.TimeSeriesPoint, 0, cfg.Storage.BatchSize),
		flushTimer: time.NewTicker(time.Duration(cfg.Storage.FlushIntervalMs) * time.Millisecond),
		ctx:        ctx,
		cancel:     cancel,
	}
	b.wg.Add(1)
	go b.runLoop()
	return b, nil
}

func (b *AsyncBatcher) Enqueue(p model.TimeSeriesPoint) {
	select {
	case b.queue <- p:
	default:
		b.mu.Lock()
		b.dropped++
		b.mu.Unlock()
	}
}

func (b *AsyncBatcher) runLoop() {
	defer b.wg.Done()
	for {
		select {
		case <-b.ctx.Done():
			b.flush()
			return
		case <-b.flushTimer.C:
			b.flush()
		case p, ok := <-b.queue:
			if !ok {
				b.flush()
				return
			}
			b.mu.Lock()
			b.batch = append(b.batch, p)
			shouldFlush := len(b.batch) >= b.cfg.Storage.BatchSize
			b.mu.Unlock()
			if shouldFlush {
				b.flush()
			}
		}
	}
}

func (b *AsyncBatcher) flush() {
	b.mu.Lock()
	if len(b.batch) == 0 {
		b.mu.Unlock()
		return
	}
	toWrite := b.batch
	b.batch = make([]model.TimeSeriesPoint, 0, b.cfg.Storage.BatchSize)
	b.mu.Unlock()

	if err := b.writer.Write(toWrite); err != nil {
		log.Printf("storage write error: %v", err)
	} else {
		b.mu.Lock()
		b.written += uint64(len(toWrite))
		b.mu.Unlock()
	}
}

func (b *AsyncBatcher) Stats() (written, dropped uint64, queued int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.written, b.dropped, len(b.queue)
}

func (b *AsyncBatcher) Stop() {
	b.cancel()
	b.flushTimer.Stop()
	b.wg.Wait()
	b.writer.Close()
}

type noopWriter struct{}

func (w *noopWriter) Write(points []model.TimeSeriesPoint) error { return nil }
func (w *noopWriter) Close() error                              { return nil }

func FrameToPoints(frame *model.MptFrame) []model.TimeSeriesPoint {
	points := make([]model.TimeSeriesPoint, 0, 1+len(frame.AcousticWaves)*8)
	baseTags := map[string]string{
		"frame_type": fmt.Sprintf("%d", frame.FrameType),
		"seq_num":    fmt.Sprintf("%d", frame.SequenceNum),
	}
	baseTs := time.Unix(0, int64(frame.Timestamp)*1000)

	depthPoint := model.TimeSeriesPoint{
		Measurement: "lwd_depth",
		Tags:        baseTags,
		Fields: map[string]interface{}{
			"bit_depth":  float64(frame.BitDepth) * 0.1,
			"hole_depth": float64(frame.HoleDepth) * 0.1,
		},
		Timestamp: baseTs,
	}
	points = append(points, depthPoint)

	waveNames := map[model.WaveType]string{
		model.WaveTypeP:        "p_wave",
		model.WaveTypeS:        "s_wave",
		model.WaveTypeStoneley: "stoneley_wave",
	}

	for _, wave := range frame.AcousticWaves {
		name, ok := waveNames[wave.Type]
		if !ok {
			continue
		}
		waveTags := make(map[string]string, len(baseTags)+1)
		for k, v := range baseTags {
			waveTags[k] = v
		}
		waveTags["wave_type"] = name
		waveTags["sample_rate"] = fmt.Sprintf("%d", wave.SampleRate)

		stepNanos := int64(1_000_000_000) / int64(wave.SampleRate)
		downsample := 1
		if len(wave.Samples) > 512 {
			downsample = (len(wave.Samples) + 511) / 512
		}

		for i := 0; i < len(wave.Samples); i += downsample {
			sampleTs := wave.Timestamp.Add(time.Duration(int64(i) * stepNanos))
			p := model.TimeSeriesPoint{
				Measurement: "lwd_acoustic",
				Tags:        waveTags,
				Fields: map[string]interface{}{
					"sample_idx": i,
					"amplitude":  int64(wave.Samples[i]),
				},
				Timestamp: sampleTs,
			}
			points = append(points, p)
		}
	}
	return points
}
