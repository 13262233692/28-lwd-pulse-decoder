package codec

import (
	"encoding/binary"
	"errors"
	"math"
	"sync"
)

var (
	ErrNotEnoughBits   = errors.New("not enough bits available")
	ErrInvalidBitCount = errors.New("invalid bit count")
)

type BitDecoder struct {
	mu       sync.RWMutex
	buf      []byte
	rd       int
	bitRd    int
	markedRd  int
	markedBit int
}

func NewBitDecoder(initialCap int) *BitDecoder {
	if initialCap < 1024 {
		initialCap = 4096
	}
	return &BitDecoder{
		buf: make([]byte, 0, initialCap),
	}
}

func (d *BitDecoder) Write(data []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.buf = append(d.buf, data...)
}

func (d *BitDecoder) ReadableBytes() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.buf) - d.rd
}

func (d *BitDecoder) ReadableBits() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return (len(d.buf)-d.rd)*8 - d.bitRd
}

func (d *BitDecoder) Mark() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.markedRd = d.rd
	d.markedBit = d.bitRd
}

func (d *BitDecoder) Reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rd = d.markedRd
	d.bitRd = d.markedBit
}

func (d *BitDecoder) DiscardReadBytes() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.rd > 0 {
		copy(d.buf, d.buf[d.rd:])
		d.buf = d.buf[:len(d.buf)-d.rd]
		d.rd = 0
	}
}

func (d *BitDecoder) Clear() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.buf = d.buf[:0]
	d.rd = 0
	d.bitRd = 0
	d.markedRd = 0
	d.markedBit = 0
}

func (d *BitDecoder) ReadBit() (uint8, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.rd >= len(d.buf) {
		return 0, ErrNotEnoughBits
	}
	b := d.buf[d.rd]
	bit := (b >> (7 - d.bitRd)) & 0x01
	d.bitRd++
	if d.bitRd >= 8 {
		d.bitRd = 0
		d.rd++
	}
	return bit, nil
}

func (d *BitDecoder) ReadBits(n int) (uint64, error) {
	if n <= 0 || n > 64 {
		return 0, ErrInvalidBitCount
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	available := (len(d.buf)-d.rd)*8 - d.bitRd
	if available < n {
		return 0, ErrNotEnoughBits
	}
	var result uint64
	remaining := n
	for remaining > 0 {
		b := d.buf[d.rd]
		bitsLeftInByte := 8 - d.bitRd
		bitsToRead := remaining
		if bitsToRead > bitsLeftInByte {
			bitsToRead = bitsLeftInByte
		}
		shift := bitsLeftInByte - bitsToRead
		mask := uint8((1 << bitsToRead) - 1)
		val := (b >> shift) & mask
		result = (result << bitsToRead) | uint64(val)
		d.bitRd += bitsToRead
		remaining -= bitsToRead
		if d.bitRd >= 8 {
			d.bitRd = 0
			d.rd++
		}
	}
	return result, nil
}

func (d *BitDecoder) ReadSignedBits(n int) (int64, error) {
	if n <= 0 || n > 64 {
		return 0, ErrInvalidBitCount
	}
	val, err := d.ReadBits(n)
	if err != nil {
		return 0, err
	}
	if n == 64 {
		return int64(val), nil
	}
	signBit := uint64(1) << (n - 1)
	if val&signBit != 0 {
		mask := (uint64(1) << n) - 1
		val = val | (^mask)
	}
	return int64(val), nil
}

func (d *BitDecoder) ReadUint8() (uint8, error) {
	v, err := d.ReadBits(8)
	return uint8(v), err
}

func (d *BitDecoder) ReadUint16BE() (uint16, error) {
	v, err := d.ReadBits(16)
	return uint16(v), err
}

func (d *BitDecoder) ReadUint32BE() (uint32, error) {
	v, err := d.ReadBits(32)
	return uint32(v), err
}

func (d *BitDecoder) ReadUint64BE() (uint64, error) {
	return d.ReadBits(64)
}

func (d *BitDecoder) ReadInt32BE() (int32, error) {
	v, err := d.ReadSignedBits(32)
	return int32(v), err
}

func (d *BitDecoder) ReadInt16BE() (int16, error) {
	v, err := d.ReadSignedBits(16)
	return int16(v), err
}

func (d *BitDecoder) ReadBytes(n int) ([]byte, error) {
	if n <= 0 {
		return nil, ErrInvalidBitCount
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.bitRd != 0 {
		d.mu.Unlock()
		result := make([]byte, n)
		for i := 0; i < n; i++ {
			v, err := d.ReadBits(8)
			if err != nil {
				return nil, err
			}
			result[i] = byte(v)
		}
		return result, nil
	}
	available := len(d.buf) - d.rd
	if available < n {
		return nil, ErrNotEnoughBits
	}
	result := make([]byte, n)
	copy(result, d.buf[d.rd:d.rd+n])
	d.rd += n
	return result, nil
}

func (d *BitDecoder) ReadFloat32BE() (float32, error) {
	v, err := d.ReadBits(32)
	if err != nil {
		return 0, err
	}
	bits := make([]byte, 4)
	binary.BigEndian.PutUint32(bits, uint32(v))
	return math.Float32frombits(binary.BigEndian.Uint32(bits)), nil
}

func (d *BitDecoder) PeekByte(offset int) (uint8, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	idx := d.rd + offset
	if idx >= len(d.buf) {
		return 0, ErrNotEnoughBits
	}
	return d.buf[idx], nil
}

func (d *BitDecoder) PeekBytes(offset, n int) ([]byte, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	start := d.rd + offset
	end := start + n
	if start < 0 || end > len(d.buf) {
		return nil, ErrNotEnoughBits
	}
	result := make([]byte, n)
	copy(result, d.buf[start:end])
	return result, nil
}

func (d *BitDecoder) SkipBits(n int) error {
	if n < 0 {
		return ErrInvalidBitCount
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	available := (len(d.buf)-d.rd)*8 - d.bitRd
	if available < n {
		return ErrNotEnoughBits
	}
	totalBits := d.bitRd + n
	d.rd += totalBits / 8
	d.bitRd = totalBits % 8
	return nil
}

func (d *BitDecoder) SkipBytes(n int) error {
	return d.SkipBits(n * 8)
}

func (d *BitDecoder) ByteAligned() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.bitRd == 0
}

func (d *BitDecoder) AlignToByte() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.bitRd != 0 {
		d.bitRd = 0
		d.rd++
	}
}
