package codec

import (
	"errors"
	"sync"
	"time"

	"github.com/oilfield/lwd-pulse-decoder/internal/model"
)

const (
	FrameSyncWord     uint16 = 0xA5A5
	FrameHeaderBits   int    = 16
	FrameTypeBits     int    = 4
	SeqNumBits        int    = 12
	BitDepthBits      int    = 28
	HoleDepthBits     int    = 28
	TimestampBits     int    = 40
	PSampleCountBits  int    = 8
	SSampleCountBits  int    = 8
	StSampleCountBits int    = 8
	SampleRateBits    int    = 4
	ReservedBits      int    = 4
	PerSampleBits     int    = 12
	CRCBits           int    = 16

	FrameTypeData     uint8 = 0x0
	FrameTypeCommand  uint8 = 0x1
	FrameTypeHeartbeat uint8 = 0x2

	DepthScale       = 0.1
	SampleRateIndex20k = 0x0
)

var (
	ErrFrameSyncNotFound    = errors.New("frame sync word not found")
	ErrCRCValidationFailed  = errors.New("crc validation failed")
	ErrInvalidFrameType     = errors.New("invalid frame type")
)

type FrameHandler func(*model.MptFrame) error

type MptDecoder struct {
	mu          sync.RWMutex
	bitDecoder  *BitDecoder
	handler     FrameHandler
	stats       model.DecoderStats
	huntState   bool
}

func NewMptDecoder(handler FrameHandler) *MptDecoder {
	return &MptDecoder{
		bitDecoder: NewBitDecoder(64 * 1024),
		handler:    handler,
		huntState:  true,
	}
}

func (d *MptDecoder) Feed(data []byte) error {
	d.bitDecoder.Write(data)
	d.mu.Lock()
	d.stats.BytesRead += uint64(len(data))
	d.mu.Unlock()
	return d.decodeLoop()
}

func (d *MptDecoder) Stats() model.DecoderStats {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.stats
}

func (d *MptDecoder) sampleRateFromIndex(idx uint8) uint32 {
	switch idx {
	case SampleRateIndex20k:
		return 20000
	case 0x1:
		return 10000
	case 0x2:
		return 40000
	case 0x3:
		return 80000
	default:
		return 20000
	}
}

func (d *MptDecoder) decodeLoop() error {
	for {
		if d.huntState {
			aligned, err := d.huntSyncWord()
			if err != nil {
				return nil
			}
			if !aligned {
				return nil
			}
			d.huntState = false
		}
		frame, err := d.tryDecodeFrame()
		if err != nil {
			if errors.Is(err, ErrNotEnoughBits) {
				return nil
			}
			d.mu.Lock()
			d.stats.FramesFailed++
			d.mu.Unlock()
			d.huntState = true
			continue
		}
		if d.handler != nil {
			if herr := d.handler(frame); herr != nil {
				return herr
			}
		}
		d.mu.Lock()
		d.stats.FramesDecoded++
		d.stats.LastSyncTime = time.Now()
		d.mu.Unlock()
		d.huntState = true
		d.bitDecoder.DiscardReadBytes()
	}
}

func (d *MptDecoder) huntSyncWord() (bool, error) {
	for d.bitDecoder.ReadableBytes() >= 2 {
		b0, _ := d.bitDecoder.PeekByte(0)
		b1, _ := d.bitDecoder.PeekByte(1)
		word := (uint16(b0) << 8) | uint16(b1)
		if word == FrameSyncWord {
			_, err := d.bitDecoder.ReadBits(16)
			if err != nil {
				return false, err
			}
			return true, nil
		}
		if err := d.bitDecoder.SkipBits(1); err != nil {
			return false, err
		}
	}
	return false, nil
}

func (d *MptDecoder) tryDecodeFrame() (*model.MptFrame, error) {
	d.bitDecoder.Mark()

	neededBits := FrameTypeBits + SeqNumBits + BitDepthBits + HoleDepthBits +
		TimestampBits + PSampleCountBits + SSampleCountBits +
		StSampleCountBits + SampleRateBits + ReservedBits + CRCBits

	if d.bitDecoder.ReadableBits() < neededBits {
		d.bitDecoder.Reset()
		return nil, ErrNotEnoughBits
	}

	frame := &model.MptFrame{
		FrameHeader: FrameSyncWord,
	}

	frameTypeVal, err := d.bitDecoder.ReadBits(FrameTypeBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	frame.FrameType = uint8(frameTypeVal)

	seqVal, err := d.bitDecoder.ReadBits(SeqNumBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	frame.SequenceNum = uint16(seqVal)

	bitDepthRaw, err := d.bitDecoder.ReadSignedBits(BitDepthBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	frame.BitDepth = int32(bitDepthRaw)

	holeDepthRaw, err := d.bitDecoder.ReadSignedBits(HoleDepthBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	frame.HoleDepth = int32(holeDepthRaw)

	tsVal, err := d.bitDecoder.ReadBits(TimestampBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	frame.Timestamp = tsVal

	pCountVal, err := d.bitDecoder.ReadBits(PSampleCountBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	pCount := int(pCountVal)

	sCountVal, err := d.bitDecoder.ReadBits(SSampleCountBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	sCount := int(sCountVal)

	stCountVal, err := d.bitDecoder.ReadBits(StSampleCountBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	stCount := int(stCountVal)

	srVal, err := d.bitDecoder.ReadBits(SampleRateBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	sampleRate := d.sampleRateFromIndex(uint8(srVal))

	_, err = d.bitDecoder.ReadBits(ReservedBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}

	totalSampleBits := (pCount + sCount + stCount) * PerSampleBits
	if d.bitDecoder.ReadableBits() < totalSampleBits+CRCBits {
		d.bitDecoder.Reset()
		return nil, ErrNotEnoughBits
	}

	frame.AcousticWaves = make([]model.AcousticWave, 0, 3)
	baseTs := time.Unix(0, int64(frame.Timestamp)*1000)

	if pCount > 0 {
		pWave, err := d.readWaveSamples(model.WaveTypeP, pCount, sampleRate, baseTs)
		if err != nil {
			d.bitDecoder.Reset()
			return nil, err
		}
		frame.AcousticWaves = append(frame.AcousticWaves, pWave)
	}

	if sCount > 0 {
		sWave, err := d.readWaveSamples(model.WaveTypeS, sCount, sampleRate, baseTs)
		if err != nil {
			d.bitDecoder.Reset()
			return nil, err
		}
		frame.AcousticWaves = append(frame.AcousticWaves, sWave)
	}

	if stCount > 0 {
		stWave, err := d.readWaveSamples(model.WaveTypeStoneley, stCount, sampleRate, baseTs)
		if err != nil {
			d.bitDecoder.Reset()
			return nil, err
		}
		frame.AcousticWaves = append(frame.AcousticWaves, stWave)
	}

	crcVal, err := d.bitDecoder.ReadBits(CRCBits)
	if err != nil {
		d.bitDecoder.Reset()
		return nil, err
	}
	frame.CRC16 = uint16(crcVal)

	return frame, nil
}

func (d *MptDecoder) readWaveSamples(wt model.WaveType, count int, sampleRate uint32, baseTs time.Time) (model.AcousticWave, error) {
	wave := model.AcousticWave{
		Type:       wt,
		Samples:    make([]int32, count),
		SampleRate: sampleRate,
		Timestamp:  baseTs,
	}
	for i := 0; i < count; i++ {
		v, err := d.bitDecoder.ReadSignedBits(PerSampleBits)
		if err != nil {
			return wave, err
		}
		wave.Samples[i] = int32(v)
	}
	return wave, nil
}
