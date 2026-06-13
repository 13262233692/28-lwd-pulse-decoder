package codec

import (
	"testing"

	"github.com/oilfield/lwd-pulse-decoder/internal/model"
)

func buildTestFrame() *model.MptFrame {
	return &model.MptFrame{
		FrameHeader: FrameSyncWord,
		FrameType:   FrameTypeData,
		SequenceNum: 42,
		BitDepth:    35000,
		HoleDepth:   35200,
		Timestamp:   1099511627775,
		AcousticWaves: []model.AcousticWave{
			{
				Type:       model.WaveTypeP,
				Samples:    []int32{100, -200, 300, -400, 500},
				SampleRate: 20000,
			},
			{
				Type:       model.WaveTypeS,
				Samples:    []int32{-50, 150, -250},
				SampleRate: 20000,
			},
			{
				Type:       model.WaveTypeStoneley,
				Samples:    []int32{10, -20, 30, -40},
				SampleRate: 20000,
			},
		},
	}
}

func TestMptRoundTrip(t *testing.T) {
	frame := buildTestFrame()
	encoded := EncodeMptFrame(frame)

	var decoded *model.MptFrame
	decoder := NewMptDecoder(func(f *model.MptFrame) error {
		decoded = f
		return nil
	})

	if err := decoder.Feed(encoded); err != nil {
		t.Fatalf("feed error: %v", err)
	}

	if decoded == nil {
		t.Fatal("frame was not decoded")
	}

	if decoded.FrameType != FrameTypeData {
		t.Fatalf("expected frame type %d, got %d", FrameTypeData, decoded.FrameType)
	}
	if decoded.SequenceNum != 42 {
		t.Fatalf("expected seq 42, got %d", decoded.SequenceNum)
	}
	if decoded.BitDepth != 35000 {
		t.Fatalf("expected bitDepth 35000, got %d", decoded.BitDepth)
	}
	if decoded.HoleDepth != 35200 {
		t.Fatalf("expected holeDepth 35200, got %d", decoded.HoleDepth)
	}
	if decoded.Timestamp != 1099511627775 {
		t.Fatalf("expected timestamp 1099511627775, got %d", decoded.Timestamp)
	}
	if len(decoded.AcousticWaves) != 3 {
		t.Fatalf("expected 3 wave types, got %d", len(decoded.AcousticWaves))
	}

	pWave := decoded.AcousticWaves[0]
	if pWave.Type != model.WaveTypeP {
		t.Fatalf("expected P-wave, got %d", pWave.Type)
	}
	if len(pWave.Samples) != 5 {
		t.Fatalf("expected 5 P-wave samples, got %d", len(pWave.Samples))
	}
	if pWave.Samples[0] != 100 || pWave.Samples[1] != -200 {
		t.Fatalf("P-wave samples mismatch: %v", pWave.Samples[:2])
	}

	sWave := decoded.AcousticWaves[1]
	if sWave.Type != model.WaveTypeS {
		t.Fatalf("expected S-wave, got %d", sWave.Type)
	}
	if len(sWave.Samples) != 3 {
		t.Fatalf("expected 3 S-wave samples, got %d", len(sWave.Samples))
	}

	stWave := decoded.AcousticWaves[2]
	if stWave.Type != model.WaveTypeStoneley {
		t.Fatalf("expected Stoneley wave, got %d", stWave.Type)
	}
	if len(stWave.Samples) != 4 {
		t.Fatalf("expected 4 Stoneley samples, got %d", len(stWave.Samples))
	}
}

func TestMptMultipleFrames(t *testing.T) {
	f1 := buildTestFrame()
	f1.SequenceNum = 1
	f2 := buildTestFrame()
	f2.SequenceNum = 2
	f2.BitDepth = 36000

	data1 := EncodeMptFrame(f1)
	data2 := EncodeMptFrame(f2)

	combined := make([]byte, 0, len(data1)+len(data2))
	combined = append(combined, data1...)
	combined = append(combined, data2...)

	var decoded []*model.MptFrame
	decoder := NewMptDecoder(func(f *model.MptFrame) error {
		decoded = append(decoded, f)
		return nil
	})

	if err := decoder.Feed(combined); err != nil {
		t.Fatalf("feed error: %v", err)
	}

	if len(decoded) != 2 {
		t.Fatalf("expected 2 decoded frames, got %d", len(decoded))
	}
	if decoded[0].SequenceNum != 1 {
		t.Fatalf("frame 0: expected seq 1, got %d", decoded[0].SequenceNum)
	}
	if decoded[1].SequenceNum != 2 {
		t.Fatalf("frame 1: expected seq 2, got %d", decoded[1].SequenceNum)
	}
	if decoded[1].BitDepth != 36000 {
		t.Fatalf("frame 1: expected bitDepth 36000, got %d", decoded[1].BitDepth)
	}
}

func TestMptFrameWithNoise(t *testing.T) {
	frame := buildTestFrame()
	encoded := EncodeMptFrame(frame)

	noise := make([]byte, 7)
	for i := range noise {
		noise[i] = byte(i + 1)
	}

	stream := make([]byte, 0, len(noise)+len(encoded))
	stream = append(stream, noise...)
	stream = append(stream, encoded...)

	var decoded *model.MptFrame
	decoder := NewMptDecoder(func(f *model.MptFrame) error {
		decoded = f
		return nil
	})

	if err := decoder.Feed(stream); err != nil {
		t.Fatalf("feed error: %v", err)
	}

	if decoded == nil {
		t.Fatal("frame was not decoded through noise")
	}
	if decoded.SequenceNum != 42 {
		t.Fatalf("expected seq 42, got %d", decoded.SequenceNum)
	}
}

func TestMptChunkedFeed(t *testing.T) {
	frame := buildTestFrame()
	encoded := EncodeMptFrame(frame)

	var decoded *model.MptFrame
	decoder := NewMptDecoder(func(f *model.MptFrame) error {
		decoded = f
		return nil
	})

	chunkSize := 3
	for i := 0; i < len(encoded); i += chunkSize {
		end := i + chunkSize
		if end > len(encoded) {
			end = len(encoded)
		}
		if err := decoder.Feed(encoded[i:end]); err != nil {
			t.Fatalf("feed chunk error at %d: %v", i, err)
		}
	}

	if decoded == nil {
		t.Fatal("frame was not decoded with chunked feed")
	}
	if decoded.SequenceNum != 42 {
		t.Fatalf("expected seq 42, got %d", decoded.SequenceNum)
	}
}
