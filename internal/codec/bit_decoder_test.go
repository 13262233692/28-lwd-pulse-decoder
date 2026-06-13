package codec

import (
	"testing"
)

func TestBitDecoder_Basic(t *testing.T) {
	bd := NewBitDecoder(1024)
	data := []byte{0xA5, 0xA5, 0x12, 0x34}
	bd.Write(data)

	if bd.ReadableBits() != 32 {
		t.Fatalf("expected 32 readable bits, got %d", bd.ReadableBits())
	}

	v, err := bd.ReadBits(16)
	if err != nil {
		t.Fatal(err)
	}
	if v != 0xA5A5 {
		t.Fatalf("expected 0xA5A5, got 0x%04X", v)
	}

	v8, err := bd.ReadUint8()
	if err != nil {
		t.Fatal(err)
	}
	if v8 != 0x12 {
		t.Fatalf("expected 0x12, got 0x%02X", v8)
	}

	bd.Mark()
	_, err = bd.ReadUint16BE()
	if err == nil {
		t.Fatal("expected error reading 16 bits with only 8 left")
	}
	bd.Reset()

	v8_2, err := bd.ReadUint8()
	if err != nil {
		t.Fatal(err)
	}
	if v8_2 != 0x34 {
		t.Fatalf("expected 0x34, got 0x%02X", v8_2)
	}
}

func TestBitDecoder_SignedBits(t *testing.T) {
	bd := NewBitDecoder(1024)
	bd.Write([]byte{0xFF, 0x0F})
	v, err := bd.ReadSignedBits(12)
	if err != nil {
		t.Fatal(err)
	}
	if v != -16 {
		t.Fatalf("expected -16, got %d", v)
	}
}

func TestBitDecoder_Unaligned(t *testing.T) {
	bd := NewBitDecoder(1024)
	bd.Write([]byte{0xAB, 0xCD, 0xEF})
	bd.SkipBits(4)
	v, err := bd.ReadBits(8)
	if err != nil {
		t.Fatal(err)
	}
	if v != 0xBC {
		t.Fatalf("expected 0xBC, got 0x%02X", v)
	}
}

func TestBitDecoder_Discard(t *testing.T) {
	bd := NewBitDecoder(1024)
	bd.Write([]byte{0x01, 0x02, 0x03, 0x04})
	bd.ReadBytes(2)
	bd.DiscardReadBytes()
	if bd.ReadableBytes() != 2 {
		t.Fatalf("expected 2 readable bytes, got %d", bd.ReadableBytes())
	}
}

func TestCRC16Modbus(t *testing.T) {
	data := []byte{0x01, 0x03, 0x00, 0x00, 0x00, 0x0A}
	crc := CRC16Modbus(data)
	if crc != 0xCDC5 {
		t.Fatalf("expected 0xCDC5, got 0x%04X", crc)
	}
}
