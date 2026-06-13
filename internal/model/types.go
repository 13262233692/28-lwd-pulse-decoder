package model

import "time"

type WaveType int

const (
	WaveTypeP WaveType = iota
	WaveTypeS
	WaveTypeStoneley
)

type AcousticWave struct {
	Type      WaveType
	Samples   []int32
	SampleRate uint32
	Timestamp time.Time
}

type MptFrame struct {
	FrameHeader   uint16
	FrameType     uint8
	SequenceNum   uint16
	BitDepth      int32
	HoleDepth     int32
	Timestamp     uint64
	CRC16         uint16
	AcousticWaves []AcousticWave
	RawPayload    []byte
}

type TimeSeriesPoint struct {
	Measurement string
	Tags        map[string]string
	Fields      map[string]interface{}
	Timestamp   time.Time
}

type DecoderStats struct {
	BytesRead        uint64
	FramesDecoded    uint64
	FramesFailed     uint64
	CRCErrors        uint64
	LastSyncTime     time.Time
}
