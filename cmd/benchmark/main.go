package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"
)

func main() {
	conn, err := net.Dial("tcp", "127.0.0.1:31337")
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	const numRequests = 50000
	key := []byte("benchkey")
	value := make([]byte, 128) // 128‑byte value

	start := time.Now()

	go func() {
		// Write SET requests in a tight loop
		for i := 0; i < numRequests; i++ {
			msg := encodeSet(key, value, 0)
			conn.Write(msg)
		}
	}()

	var count int64
	buf := make([]byte, 4096)
	// Read responses (we expect numRequests responses)
	for i := 0; i < numRequests; i++ {
		// read length
		if _, err := io.ReadFull(conn, buf[:4]); err != nil {
			fmt.Println("read len error:", err)
			return
		}
		msgLen := binary.LittleEndian.Uint32(buf[:4])
		payload := make([]byte, msgLen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			fmt.Println("read payload error:", err)
			return
		}
		if len(payload) > 0 && payload[0] == 0x00 {
			atomic.AddInt64(&count, 1)
		}
	}
	elapsed := time.Since(start)
	ops := float64(atomic.LoadInt64(&count)) / elapsed.Seconds()
	fmt.Printf("Completed %d SETs in %v, %.0f ops/sec\n", count, elapsed, ops)
}

func encodeSet(key, value []byte, ttl uint32) []byte {
	// Command: 1 + 2 + 4 + 2 + len(key) + len(value)
	payloadLen := 1 + 2 + 4 + 2 + len(key) + len(value)
	msg := make([]byte, 4+payloadLen)
	binary.LittleEndian.PutUint32(msg, uint32(payloadLen))
	msg[4] = 0x02 // SET
	binary.LittleEndian.PutUint16(msg[5:], uint16(len(key)))
	binary.LittleEndian.PutUint32(msg[7:], ttl)
	binary.LittleEndian.PutUint16(msg[11:], uint16(len(value)))
	copy(msg[13:], key)
	copy(msg[13+len(key):], value)
	return msg
}