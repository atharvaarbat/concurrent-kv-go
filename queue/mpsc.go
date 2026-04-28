package queue

import (
	"sync/atomic"
)

type node struct {
	next atomic.Pointer[node]
	val  Request   // correct: store the interface directly, not a pointer to interface
}

// Request is an alias for any type (the empty interface).
type Request = interface{}

// MPSCQueue is a bounded-none lock-free multiple-producer single-consumer queue.
type MPSCQueue struct {
	head atomic.Pointer[node]
	tail atomic.Pointer[node]
}

func NewMPSCQueue() *MPSCQueue {
	q := &MPSCQueue{}
	// sentinel node
	n := &node{}
	q.head.Store(n)
	q.tail.Store(n)
	return q
}

func (q *MPSCQueue) Enqueue(val Request) {
	newNode := &node{val: val}
	for {
		tail := q.tail.Load()
		next := tail.next.Load()
		if tail == q.tail.Load() {
			if next == nil {
				// try to link
				if tail.next.CompareAndSwap(nil, newNode) {
					// success, advance tail
					q.tail.CompareAndSwap(tail, newNode)
					return
				}
			} else {
				// help advance tail
				q.tail.CompareAndSwap(tail, next)
			}
		}
	}
}

func (q *MPSCQueue) Dequeue() Request {
	for {
		head := q.head.Load()
		tail := q.tail.Load()
		next := head.next.Load()
		if head == q.head.Load() {
			if head == tail {
				if next == nil {
					return nil
				}
				// help advance tail
				q.tail.CompareAndSwap(tail, next)
			} else {
				// read value before CAS, otherwise another dequeue could free it
				val := next.val
				if q.head.CompareAndSwap(head, next) {
					// The dequeued node can be GC'd.
					return val
				}
			}
		}
	}
}