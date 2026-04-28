package wal

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

type OpType byte

const (
	OpSet    OpType = 0x01
	OpDel    OpType = 0x02
	OpExpire OpType = 0x03
)

type Record struct {
	Type  OpType
	Key   []byte
	Value []byte // only for SET
	TTL   uint32 // seconds, only for SET and EXPIRE
}

type WAL struct {
	file    *os.File
	writer  *bufio.Writer
	mu      sync.Mutex
	entries chan Record
	done    chan struct{}
}

func NewWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	w := &WAL{
		file:    f,
		writer:  bufio.NewWriterSize(f, 65536),
		entries: make(chan Record, 1024),
		done:    make(chan struct{}),
	}
	go w.worker()
	return w, nil
}

func (w *WAL) worker() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer close(w.done)
	for {
		select {
		case rec, ok := <-w.entries:
			if !ok {
				w.sync()
				return
			}
			w.writeRecord(rec)
		case <-ticker.C:
			w.sync()
		}
	}
}

func (w *WAL) writeRecord(rec Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Binary format: [1b op][2b key len K][K bytes key][ if SET: 4b TTL + 2b val len V + V bytes ]
	var buf []byte
	switch rec.Type {
	case OpSet:
		buf = make([]byte, 1+2+len(rec.Key)+4+2+len(rec.Value))
		buf[0] = byte(OpSet)
		binary.LittleEndian.PutUint16(buf[1:], uint16(len(rec.Key)))
		copy(buf[3:], rec.Key)
		off := 3 + len(rec.Key)
		binary.LittleEndian.PutUint32(buf[off:], rec.TTL)
		off += 4
		binary.LittleEndian.PutUint16(buf[off:], uint16(len(rec.Value)))
		off += 2
		copy(buf[off:], rec.Value)
	case OpDel:
		buf = make([]byte, 1+2+len(rec.Key))
		buf[0] = byte(OpDel)
		binary.LittleEndian.PutUint16(buf[1:], uint16(len(rec.Key)))
		copy(buf[3:], rec.Key)
	case OpExpire:
		buf = make([]byte, 1+2+len(rec.Key)+4)
		buf[0] = byte(OpExpire)
		binary.LittleEndian.PutUint16(buf[1:], uint16(len(rec.Key)))
		copy(buf[3:], rec.Key)
		off := 3 + len(rec.Key)
		binary.LittleEndian.PutUint32(buf[off:], rec.TTL)
	}
	w.writer.Write(buf)
}

func (w *WAL) sync() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writer.Flush()
	w.file.Sync()
}

func (w *WAL) Append(rec Record) {
	w.entries <- rec
}

func (w *WAL) Close() {
	close(w.entries)
	<-w.done
	w.file.Close()
}

// Replay reads all records from the WAL file and applies them via the given handler.
func Replay(path string, apply func(Record)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	reader := bufio.NewReader(f)
	for {
		opByte, err := reader.ReadByte()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("wal replay: read op: %w", err)
		}
		rec := Record{Type: OpType(opByte)}
		// key length
		var keyLen uint16
		if err := binary.Read(reader, binary.LittleEndian, &keyLen); err != nil {
			return fmt.Errorf("wal replay: key len: %w", err)
		}
		rec.Key = make([]byte, keyLen)
		if _, err := io.ReadFull(reader, rec.Key); err != nil {
			return fmt.Errorf("wal replay: key: %w", err)
		}
		switch rec.Type {
		case OpSet:
			if err := binary.Read(reader, binary.LittleEndian, &rec.TTL); err != nil {
				return fmt.Errorf("wal replay: ttl: %w", err)
			}
			var valLen uint16
			if err := binary.Read(reader, binary.LittleEndian, &valLen); err != nil {
				return fmt.Errorf("wal replay: val len: %w", err)
			}
			rec.Value = make([]byte, valLen)
			if _, err := io.ReadFull(reader, rec.Value); err != nil {
				return fmt.Errorf("wal replay: value: %w", err)
			}
		case OpExpire:
			if err := binary.Read(reader, binary.LittleEndian, &rec.TTL); err != nil {
				return fmt.Errorf("wal replay: ttl: %w", err)
			}
		}
		apply(rec)
	}
}