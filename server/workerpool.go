package server

import (
	"github.com/concurrentkv/protocol"
	"github.com/concurrentkv/queue"
	"github.com/concurrentkv/store"
	"github.com/concurrentkv/wal"
)

// WorkerRequest is what gets enqueued to the MPSC queue.
type WorkerRequest struct {
	Req    *protocol.Request
	RespCh chan []byte
}

type WorkerPool struct {
	queue *queue.MPSCQueue
	store *store.KVStore
	wal   *wal.WAL
	n     int
}

func NewWorkerPool(q *queue.MPSCQueue, store *store.KVStore, wal *wal.WAL, workers int) *WorkerPool {
	wp := &WorkerPool{
		queue: q,
		store: store,
		wal:   wal,
		n:     workers,
	}
	for i := 0; i < workers; i++ {
		go wp.worker()
	}
	return wp
}

func (wp *WorkerPool) worker() {
	for {
		val := wp.queue.Dequeue()
		if val == nil {
			// shutdown signal? We'll just continue, or break if we implement close.
			continue
		}
		req := val.(*WorkerRequest)
		wp.process(req)
	}
}

func (wp *WorkerPool) process(wr *WorkerRequest) {
	var respPayload []byte
	switch wr.Req.Cmd {
	case protocol.CmdGet:
		val, found := wp.store.Get(string(wr.Req.Key))
		respPayload = protocol.EncodeGetResponse(val, found)
	case protocol.CmdSet:
		wp.store.Set(string(wr.Req.Key), wr.Req.Value, wr.Req.TTL)
		// WAL append
		if wp.wal != nil {
			wp.wal.Append(wal.Record{
				Type:  wal.OpSet,
				Key:   wr.Req.Key,
				Value: wr.Req.Value,
				TTL:   uint32(wr.Req.TTL.Seconds()),
			})
		}
		respPayload = protocol.EncodeStatusResponse(true)
	case protocol.CmdDel:
		success := wp.store.Del(string(wr.Req.Key))
		if success && wp.wal != nil {
			wp.wal.Append(wal.Record{
				Type: wal.OpDel,
				Key:  wr.Req.Key,
			})
		}
		respPayload = protocol.EncodeStatusResponse(success)
	case protocol.CmdExpire:
		success := wp.store.Expire(string(wr.Req.Key), wr.Req.TTL)
		if success && wp.wal != nil {
			wp.wal.Append(wal.Record{
				Type: wal.OpExpire,
				Key:  wr.Req.Key,
				TTL:  uint32(wr.Req.TTL.Seconds()),
			})
		}
		respPayload = protocol.EncodeStatusResponse(success)
	}
	wr.RespCh <- protocol.FrameResponse(respPayload)
}