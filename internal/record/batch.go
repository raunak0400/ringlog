// Package record reads and writes Kafka record batches (message format v2), the
// unit Ringlog stores and replicates. A batch is kept exactly as the producer
// sent it; the broker rewrites only the base offset and the partition leader epoch,
// which the format deliberately leaves outside the checksum.
//
// Layout (big-endian), from Kafka's message-format documentation:
//
//	 0  BaseOffset           int64
//	 8  Length               int32   bytes after this field
//	12  PartitionLeaderEpoch int32
//	16  Magic                int8    2
//	17  CRC                  uint32  CRC-32C of everything from Attributes to the end
//	21  Attributes           int16
//	23  LastOffsetDelta      int32
//	27  BaseTimestamp        int64
//	35  MaxTimestamp         int64
//	43  ProducerId           int64
//	51  ProducerEpoch        int16
//	53  BaseSequence         int32
//	57  RecordCount          int32
//	61  records (one compressed block if the codec bits are set)
//
// The package is pure: no I/O, no clock.
package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// HeaderSize is the size of the fixed batch header.
	HeaderSize = 61
	// lengthOverhead is the part of a batch not counted by its Length field.
	lengthOverhead = 12
	crcOffset      = 17
	crcDataOffset  = 21

	attrCodecMask     = 0x07
	attrTimestampType = 0x08
	attrTransactional = 0x10
	attrControl       = 0x20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Errors returned by Parse and Validate. The broker maps them to protocol error codes.
var (
	ErrShort       = errors.New("record: batch shorter than its header or its length field")
	ErrMagic       = errors.New("record: unsupported magic (only format v2 is accepted)")
	ErrCRC         = errors.New("record: CRC-32C mismatch")
	ErrInvalid     = errors.New("record: malformed batch")
	ErrTrailing    = errors.New("record: bytes after the batch")
	ErrBatchLength = errors.New("record: implausible batch length")
)

// Header is the decoded fixed part of a batch.
type Header struct {
	BaseOffset      int64
	Length          int32
	LeaderEpoch     int32
	Magic           int8
	CRC             uint32
	Attributes      int16
	LastOffsetDelta int32
	BaseTimestamp   int64
	MaxTimestamp    int64
	ProducerID      int64
	ProducerEpoch   int16
	BaseSequence    int32
	RecordCount     int32
}

// Size is the batch's total size in bytes, header included.
func (h Header) Size() int { return lengthOverhead + int(h.Length) }

// LastOffset is the offset of the batch's last record.
func (h Header) LastOffset() int64 { return h.BaseOffset + int64(h.LastOffsetDelta) }

// NextOffset is the offset following the batch.
func (h Header) NextOffset() int64 { return h.LastOffset() + 1 }

// Codec returns the compression bits: 0 none, 1 gzip, 2 snappy, 3 lz4, 4 zstd.
func (h Header) Codec() int { return int(h.Attributes & attrCodecMask) }

func (h Header) IsControl() bool       { return h.Attributes&attrControl != 0 }
func (h Header) IsTransactional() bool { return h.Attributes&attrTransactional != 0 }
func (h Header) LogAppendTime() bool   { return h.Attributes&attrTimestampType != 0 }

// ParseHeader decodes the fixed header. It checks only that enough bytes are
// present and that the length field is plausible; use Validate for the rest.
func ParseHeader(b []byte) (Header, error) {
	if len(b) < HeaderSize {
		return Header{}, ErrShort
	}
	h := Header{
		BaseOffset:      int64(binary.BigEndian.Uint64(b[0:])),
		Length:          int32(binary.BigEndian.Uint32(b[8:])),
		LeaderEpoch:     int32(binary.BigEndian.Uint32(b[12:])),
		Magic:           int8(b[16]),
		CRC:             binary.BigEndian.Uint32(b[17:]),
		Attributes:      int16(binary.BigEndian.Uint16(b[21:])),
		LastOffsetDelta: int32(binary.BigEndian.Uint32(b[23:])),
		BaseTimestamp:   int64(binary.BigEndian.Uint64(b[27:])),
		MaxTimestamp:    int64(binary.BigEndian.Uint64(b[35:])),
		ProducerID:      int64(binary.BigEndian.Uint64(b[43:])),
		ProducerEpoch:   int16(binary.BigEndian.Uint16(b[51:])),
		BaseSequence:    int32(binary.BigEndian.Uint32(b[53:])),
		RecordCount:     int32(binary.BigEndian.Uint32(b[57:])),
	}
	if h.Length < HeaderSize-lengthOverhead {
		return h, ErrBatchLength
	}
	return h, nil
}

// VerifyCRC reports whether the stored checksum matches the batch contents. b must
// hold exactly one batch.
func VerifyCRC(b []byte) bool {
	return len(b) >= HeaderSize &&
		crc32.Checksum(b[crcDataOffset:], castagnoli) == binary.BigEndian.Uint32(b[crcOffset:])
}

// SetBaseOffset rewrites the base offset in place. It is outside the CRC.
func SetBaseOffset(b []byte, offset int64) { binary.BigEndian.PutUint64(b[0:], uint64(offset)) }

// SetLeaderEpoch rewrites the partition leader epoch in place. It is outside the CRC.
func SetLeaderEpoch(b []byte, epoch int32) { binary.BigEndian.PutUint32(b[12:], uint32(epoch)) }

