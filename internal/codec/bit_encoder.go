package codec

import (
	"github.com/oilfield/lwd-pulse-decoder/internal/model"
)

type BitEncoder struct {
	buf    []byte
	offset int
	bitPos int
}

func NewBitEncoder(initialCap int) *BitEncoder {
	if initialCap < 256 {
		initialCap = 4096
	}
	return &BitEncoder{
		buf: make([]byte, initialCap),
	}
}

func (e *BitEncoder) WriteBit(bit uint8) {
	if bit&1 == 1 {
		e.buf[e.offset] |= 1 << (7 - e.bitPos)
	}
	e.bitPos++
	if e.bitPos >= 8 {
		e.bitPos = 0
		e.offset++
		e.ensureCap(e.offset + 1)
	}
}

func (e *BitEncoder) WriteBits(val uint64, n int) {
	for i := n - 1; i >= 0; i-- {
		e.WriteBit(uint8((val >> i) & 1))
	}
}

func (e *BitEncoder) WriteSignedBits(val int64, n int) {
	if val < 0 {
		e.WriteBits(uint64(val)&((1<<n)-1), n)
	} else {
		e.WriteBits(uint64(val), n)
	}
}

func (e *BitEncoder) WriteUint8(v uint8)   { e.WriteBits(uint64(v), 8) }
func (e *BitEncoder) WriteUint16(v uint16) { e.WriteBits(uint64(v), 16) }
func (e *BitEncoder) WriteUint32(v uint32) { e.WriteBits(uint64(v), 32) }

func (e *BitEncoder) WriteBytes(data []byte) {
	for _, b := range data {
		e.WriteUint8(b)
	}
}

func (e *BitEncoder) Bytes() []byte {
	totalBytes := e.offset
	if e.bitPos > 0 {
		totalBytes++
	}
	result := make([]byte, totalBytes)
	copy(result, e.buf[:totalBytes])
	return result
}

func (e *BitEncoder) Len() int {
	return e.offset*8 + e.bitPos
}

func (e *BitEncoder) Reset() {
	for i := range e.buf {
		e.buf[i] = 0
	}
	e.offset = 0
	e.bitPos = 0
}

func (e *BitEncoder) ensureCap(needed int) {
	if needed <= len(e.buf) {
		return
	}
	newCap := len(e.buf) * 2
	if newCap < needed {
		newCap = needed
	}
	newBuf := make([]byte, newCap)
	copy(newBuf, e.buf)
	e.buf = newBuf
}

func EncodeMptFrame(frame *model.MptFrame) []byte {
	enc := NewBitEncoder(512)
	enc.WriteUint16(FrameSyncWord)
	enc.WriteBits(uint64(frame.FrameType), FrameTypeBits)
	enc.WriteBits(uint64(frame.SequenceNum), SeqNumBits)
	enc.WriteSignedBits(int64(frame.BitDepth), BitDepthBits)
	enc.WriteSignedBits(int64(frame.HoleDepth), HoleDepthBits)
	enc.WriteBits(frame.Timestamp, TimestampBits)

	pCount, sCount, stCount := 0, 0, 0
	var pSamples, sSamples, stSamples []int32
	for _, w := range frame.AcousticWaves {
		switch w.Type {
		case model.WaveTypeP:
			pCount = len(w.Samples)
			pSamples = w.Samples
		case model.WaveTypeS:
			sCount = len(w.Samples)
			sSamples = w.Samples
		case model.WaveTypeStoneley:
			stCount = len(w.Samples)
			stSamples = w.Samples
		}
	}

	enc.WriteBits(uint64(pCount), PSampleCountBits)
	enc.WriteBits(uint64(sCount), SSampleCountBits)
	enc.WriteBits(uint64(stCount), StSampleCountBits)

	srIdx := sampleRateToIndex(getFirstSampleRate(frame))
	enc.WriteBits(uint64(srIdx), SampleRateBits)
	enc.WriteBits(0, ReservedBits)

	for _, s := range pSamples {
		enc.WriteSignedBits(int64(s), PerSampleBits)
	}
	for _, s := range sSamples {
		enc.WriteSignedBits(int64(s), PerSampleBits)
	}
	for _, s := range stSamples {
		enc.WriteSignedBits(int64(s), PerSampleBits)
	}

	payload := enc.Bytes()
	crc := CRC16Modbus(payload)
	enc.WriteUint16(crc)

	return enc.Bytes()
}

func getFirstSampleRate(frame *model.MptFrame) uint32 {
	for _, w := range frame.AcousticWaves {
		if w.SampleRate > 0 {
			return w.SampleRate
		}
	}
	return 20000
}

func sampleRateToIndex(sr uint32) uint8 {
	switch {
	case sr <= 10000:
		return 0x1
	case sr <= 20000:
		return 0x0
	case sr <= 40000:
		return 0x2
	default:
		return 0x3
	}
}
