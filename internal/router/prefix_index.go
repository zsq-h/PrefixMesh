package router

import (
	"container/list"
	"encoding/binary"
	"sync"
	"time"
)

const shardCount = 256
const offset = 14695981039346656037
const prime = 1099511628211

func Blocks(data []byte, size int) []uint64 {
	hashes := make([]uint64, 0, len(data)/size)
	var previous uint64
	for len(data) >= size {
		hash := uint64(offset)
		if len(hashes) > 0 {
			for j := 0; j < 8; j++ {
				hash = (hash ^ uint64(byte(previous>>(j*8)))) * prime
			}
		}
		for _, value := range data[:size] {
			hash = (hash ^ uint64(value)) * prime
		}
		hashes = append(hashes, hash)
		previous = hash
		data = data[size:]
	}
	return hashes
}

func TokenBlocks(tokens []uint32) []uint64 {
	bytes := make([]byte, 4*len(tokens))
	for i, token := range tokens {
		binary.LittleEndian.PutUint32(bytes[4*i:], token)
	}
	return Blocks(bytes, 64)
}

type key struct {
	node int
	hash uint64
}
type entry struct {
	key   key
	until time.Time
}
type shard struct {
	mu       sync.RWMutex
	capacity int
	lru      list.List
	entries  map[key]*list.Element
}

type Index struct {
	shards []shard
	ttl    time.Duration
}

func NewIndex(capacity int, ttl time.Duration, naive bool) *Index {
	count := shardCount
	if naive {
		count = 1
	}
	p := &Index{shards: make([]shard, count), ttl: ttl}
	for i := range p.shards {
		s := &p.shards[i]
		s.capacity = capacity / count
		if i < capacity%count {
			s.capacity++
		}
		s.entries = make(map[key]*list.Element)
	}
	return p
}

func (p *Index) at(hash uint64) *shard { return &p.shards[hash&uint64(len(p.shards)-1)] }

func (p *Index) Clear(node int) {
	for i := range p.shards {
		s := &p.shards[i]
		s.mu.Lock()
		for key, elem := range s.entries {
			if key.node == node {
				s.lru.Remove(elem)
				delete(s.entries, key)
			}
		}
		s.mu.Unlock()
	}
}

func (p *Index) Add(node int, blocks []uint64, now time.Time) {
	until := now.Add(p.ttl)
	for _, hash := range blocks {
		s := p.at(hash)
		k := key{node, hash}
		s.mu.Lock()
		if e := s.entries[k]; e != nil {
			e.Value = entry{k, until}
			s.lru.MoveToFront(e)
		} else {
			if s.lru.Len() >= s.capacity {
				last := s.lru.Back()
				if last != nil {
					delete(s.entries, last.Value.(entry).key)
					s.lru.Remove(last)
				}
			}
			if s.capacity > 0 {
				s.entries[k] = s.lru.PushFront(entry{k, until})
			}
		}
		s.mu.Unlock()
	}
}

func (p *Index) Contains(node int, hash uint64, now time.Time) bool {
	s := p.at(hash)
	k := key{node, hash}
	if len(p.shards) > 1 {
		s.mu.RLock()
		e := s.entries[k]
		exists := e != nil && e.Value.(entry).until.After(now)
		atFront := exists && e == s.lru.Front()
		s.mu.RUnlock()
		if !exists || atFront {
			return exists
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.entries[k]; e != nil && e.Value.(entry).until.After(now) {
		s.lru.MoveToFront(e)
		return true
	}
	return false
}

func (p *Index) LCP(node int, blocks []uint64, now time.Time) int {
	for i, hash := range blocks {
		if !p.Contains(node, hash, now) {
			return i
		}
	}
	return len(blocks)
}
