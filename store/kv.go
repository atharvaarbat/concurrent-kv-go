package store

import (
	"sync"
	"time"
)

type entry struct {
	value    []byte
	expireAt time.Time // zero if no expiry
	node     *lruNode
}

type KVStore struct {
	mu       sync.Mutex
	capacity int
	data     map[string]*entry
	lru      *lruList
}

func NewKVStore(maxKeys int) *KVStore {
	return &KVStore{
		capacity: maxKeys,
		data:     make(map[string]*entry),
		lru:      newLRUList(),
	}
}

func (s *KVStore) Get(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return nil, false
	}
	if !e.expireAt.IsZero() && time.Now().After(e.expireAt) {
		// lazy expiration
		s.deleteKey(key)
		return nil, false
	}
	// update LRU
	s.lru.moveToFront(e.node)
	return e.value, true
}

func (s *KVStore) Set(key string, value []byte, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setInternal(key, value, ttl)
}

func (s *KVStore) setInternal(key string, value []byte, ttl time.Duration) {
	e, exists := s.data[key]
	if exists {
		// update
		s.lru.moveToFront(e.node)
		e.value = value
		if ttl > 0 {
			e.expireAt = time.Now().Add(ttl)
		} else {
			e.expireAt = time.Time{}
		}
		return
	}
	// evict if needed
	if s.lru.len() >= s.capacity {
		evictKey, _ := s.lru.back()
		if evictKey != "" {
			s.deleteKey(evictKey)
		}
	}
	// insert
	n := s.lru.pushFront(key)
	var exp time.Time
	if ttl > 0 {
		exp = time.Now().Add(ttl)
	}
	s.data[key] = &entry{
		value:    value,
		expireAt: exp,
		node:     n,
	}
}

func (s *KVStore) Del(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteKey(key)
}

func (s *KVStore) deleteKey(key string) bool {
	e, ok := s.data[key]
	if !ok {
		return false
	}
	s.lru.removeNode(e.node)
	delete(s.data, key)
	return true
}

func (s *KVStore) Expire(key string, ttl time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return false
	}
	if ttl > 0 {
		e.expireAt = time.Now().Add(ttl)
	} else {
		e.expireAt = time.Time{} // remove TTL
	}
	return true
}