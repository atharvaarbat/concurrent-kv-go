package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
	"time"
)

type Command byte

const (
	CmdGet    Command = 0x01
	CmdSet    Command = 0x02
	CmdDel    Command = 0x03
	CmdExpire Command = 0x04
)

type Request struct {
	Cmd   Command
	Key   []byte
	Value []byte
	TTL   time.Duration // 0 means none
}

// DecodeRequest reads one request from reader using length‑prefixed framing.
func DecodeRequest(r io.Reader) (*Request, error) {
	var msgLen uint32
	if err := binary.Read(r, binary.LittleEndian, &msgLen); err != nil {
		return nil, err
	}
	msg := make([]byte, msgLen)
	if _, err := io.ReadFull(r, msg); err != nil {
		return nil, err
	}
	if len(msg) < 3 {
		return nil, fmt.Errorf("message too short")
	}

	req := &Request{}
	req.Cmd = Command(msg[0])
	keyLen := binary.LittleEndian.Uint16(msg[1:])
	off := 3 // start of command-specific part

	switch req.Cmd {
	case CmdSet:
		// [TTL 4][valLen 2][key][value]
		if off+4 > len(msg) {
			return nil, fmt.Errorf("missing TTL in SET")
		}
		ttlSec := binary.LittleEndian.Uint32(msg[off:])
		req.TTL = time.Duration(ttlSec) * time.Second
		off += 4

		if off+2 > len(msg) {
			return nil, fmt.Errorf("missing value length in SET")
		}
		valLen := binary.LittleEndian.Uint16(msg[off:])
		off += 2

		if off+int(keyLen) > len(msg) {
			return nil, fmt.Errorf("invalid key length in SET")
		}
		req.Key = make([]byte, keyLen)
		copy(req.Key, msg[off:off+int(keyLen)])
		off += int(keyLen)

		if off+int(valLen) > len(msg) {
			return nil, fmt.Errorf("invalid value length in SET")
		}
		req.Value = make([]byte, valLen)
		copy(req.Value, msg[off:off+int(valLen)])

	case CmdExpire:
		// [TTL 4][key]
		if off+4 > len(msg) {
			return nil, fmt.Errorf("missing TTL in EXPIRE")
		}
		ttlSec := binary.LittleEndian.Uint32(msg[off:])
		req.TTL = time.Duration(ttlSec) * time.Second
		off += 4

		if off+int(keyLen) > len(msg) {
			return nil, fmt.Errorf("invalid key length in EXPIRE")
		}
		req.Key = make([]byte, keyLen)
		copy(req.Key, msg[off:off+int(keyLen)])

	default: // GET, DEL – key only
		if off+int(keyLen) > len(msg) {
			return nil, fmt.Errorf("invalid key length")
		}
		req.Key = make([]byte, keyLen)
		copy(req.Key, msg[off:off+int(keyLen)])
	}

	return req, nil
}

// Response helpers
func EncodeGetResponse(value []byte, found bool) []byte {
	if !found {
		return []byte{0x01} // not found
	}
	buf := make([]byte, 1+4+len(value))
	buf[0] = 0x00 // found
	binary.LittleEndian.PutUint32(buf[1:], uint32(len(value)))
	copy(buf[5:], value)
	return buf
}

func EncodeStatusResponse(success bool) []byte {
	if success {
		return []byte{0x00}
	}
	return []byte{0x01}
}

// FrameResponse prepends 4‑byte length of payload.
func FrameResponse(payload []byte) []byte {
	buf := make([]byte, 4+len(payload))
	binary.LittleEndian.PutUint32(buf, uint32(len(payload)))
	copy(buf[4:], payload)
	return buf
}