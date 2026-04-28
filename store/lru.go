package store

import "sync"

type lruNode struct {
	key        string
	prev, next *lruNode
}

type lruList struct {
	mu   sync.Mutex
	head *lruNode // sentinel head
	tail *lruNode // sentinel tail
	size int
}

func newLRUList() *lruList {
	head := &lruNode{}
	tail := &lruNode{}
	head.next = tail
	tail.prev = head
	return &lruList{
		head: head,
		tail: tail,
	}
}

// pushFront inserts key after head, returns node.
func (l *lruList) pushFront(key string) *lruNode {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := &lruNode{key: key}
	n.prev = l.head
	n.next = l.head.next
	l.head.next.prev = n
	l.head.next = n
	l.size++
	return n
}

// moveToFront moves existing node to front.
func (l *lruList) moveToFront(n *lruNode) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n == nil || n.prev == nil {
		return
	}
	// detach
	n.prev.next = n.next
	n.next.prev = n.prev
	// attach after head
	n.prev = l.head
	n.next = l.head.next
	l.head.next.prev = n
	l.head.next = n
}

// removeNode detaches node.
func (l *lruList) removeNode(n *lruNode) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n == nil || n.prev == nil {
		return
	}
	n.prev.next = n.next
	n.next.prev = n.prev
	l.size--
}

// back returns the key of the least recently used node (the one before tail).
func (l *lruList) back() (string, *lruNode) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.tail.prev == l.head {
		return "", nil
	}
	n := l.tail.prev
	return n.key, n
}

func (l *lruList) len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}