package server

import (
	"bufio"
	"io"
	"log"
	"net"
	"sync"

	"github.com/concurrentkv/protocol"
	"github.com/concurrentkv/queue"
)

type TCPServer struct {
	addr      string
	workQueue *queue.MPSCQueue
	pool      *WorkerPool
}

func NewTCPServer(addr string, q *queue.MPSCQueue, pool *WorkerPool) *TCPServer {
	return &TCPServer{
		addr:      addr,
		workQueue: q,
		pool:      pool,
	}
}

func (s *TCPServer) Run() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	log.Printf("Listening on %s", s.addr)
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept error: %v", err)
			continue
		}
		go s.handleConn(conn)
	}
}

func (s *TCPServer) handleConn(conn net.Conn) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	pending := make(chan chan []byte, 128) // ordered response channels

	var wg sync.WaitGroup
	wg.Add(2)

	// Reader goroutine
	go func() {
		defer wg.Done()
		defer close(pending) // signal writer to stop when no more requests
		for {
			req, err := protocol.DecodeRequest(reader)
			if err != nil {
				if err != io.EOF {
					log.Printf("decode error: %v", err)
				}
				return
			}
			respCh := make(chan []byte, 1)
			s.workQueue.Enqueue(&WorkerRequest{
				Req:    req,
				RespCh: respCh,
			})
			pending <- respCh
		}
	}()

	// Writer goroutine
	go func() {
		defer wg.Done()
		for ch := range pending {
			resp := <-ch
			_, err := conn.Write(resp)
			if err != nil {
				log.Printf("write error: %v", err)
				return
			}
		}
	}()

	wg.Wait()
}