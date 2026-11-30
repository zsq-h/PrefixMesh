package router

import (
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"prefixmesh/internal/resilience"
)

type Snapshot struct {
	Running, Waiting  int
	KV, Hits, Queries float64
}
type Node struct {
	ID                     int
	URL                    string
	Inflight, PromptTokens atomic.Int64
	Telemetry              atomic.Pointer[Snapshot]
	Breaker                resilience.Breaker
}

type point struct {
	hash uint64
	node int
}
type Scheduler struct {
	Nodes              []*Node
	Index              *Index
	Alpha, Beta, Gamma float64
	Soft, Hard, Gap    int
	ring               []point
	counter            atomic.Uint64
}

func NewScheduler(urls []string, index *Index, alpha, beta, gamma float64, soft, hard, gap int) *Scheduler {
	s := &Scheduler{Index: index, Alpha: alpha, Beta: beta, Gamma: gamma, Soft: soft, Hard: hard, Gap: gap}
	for i, url := range urls {
		s.Nodes = append(s.Nodes, &Node{ID: i, URL: url})
		for v := 0; v < 150; v++ {
			s.ring = append(s.ring, point{hashString(url + "/" + strconv.Itoa(v)), i})
		}
	}
	sort.Slice(s.ring, func(i, j int) bool { return s.ring[i].hash < s.ring[j].hash })
	return s
}

func ValidPolicy(p string) bool {
	switch p {
	case "round_robin", "least_inflight", "consistent_hash", "prefix_mesh":
		return true
	}
	return false
}

func hashString(s string) uint64 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}

func (s *Scheduler) Choose(policy, affinity string, blocks []uint64, excluded int) *Node {
	eligible := func(n *Node) bool { return n.ID != excluded && n.Breaker.Available() }
	if policy == "round_robin" {
		start := int((s.counter.Add(1) - 1) % uint64(len(s.Nodes)))
		for i := range s.Nodes {
			n := s.Nodes[(start+i)%len(s.Nodes)]
			if eligible(n) {
				return n
			}
		}
		return nil
	}
	if policy == "consistent_hash" {
		hash := hashString(affinity)
		if affinity == "" && len(blocks) > 0 {
			var raw [8]byte
			binary.LittleEndian.PutUint64(raw[:], blocks[0])
			hash = hashString(string(raw[:]))
		}
		start := sort.Search(len(s.ring), func(i int) bool { return s.ring[i].hash >= hash })
		for i := range s.ring {
			n := s.Nodes[s.ring[(start+i)%len(s.ring)].node]
			if eligible(n) {
				return n
			}
		}
		return nil
	}
	var candidates [256]candidate
	available := candidates[:0]
	var best *Node
	minLoad, bestLoad := int(^uint(0)>>1), 0
	bestScore := -1e99
	bestKV := 0.0
	now := time.Now()
	offset := int((s.counter.Add(1) - 1) % uint64(len(s.Nodes)))
	for i := range s.Nodes {
		n := s.Nodes[(offset+i)%len(s.Nodes)]
		if !eligible(n) {
			continue
		}
		load := int(n.Inflight.Load())
		if policy == "least_inflight" {
			if load < minLoad {
				minLoad = load
				best = n
			}
			continue
		}
		kv := 0.0
		if v := n.Telemetry.Load(); v != nil {
			load += v.Waiting
			kv = v.KV
		}
		available = append(available, candidate{n, load, kv})
		if load < minLoad {
			minLoad = load
		}
		hit := 0.0
		if len(blocks) > 0 {
			hit = float64(s.Index.LCP(n.ID, blocks, now)) / float64(len(blocks))
		}
		score := s.Alpha*hit - s.Beta*float64(load)/float64(s.Soft) - s.Gamma*kv
		if score > bestScore {
			bestScore = score
			best = n
			bestLoad = load
			bestKV = kv
		}
	}
	if policy != "prefix_mesh" || len(available) < 2 {
		return best
	}
	if bestLoad < s.Hard && bestKV < 0.88 && bestLoad-minLoad < s.Gap {
		return best
	}
	return Overflow(available, best.ID, len(s.Nodes) <= 4)
}

type candidate struct {
	n    *Node
	load int
	kv   float64
}

func lighter(a, b candidate) bool {
	if (a.kv >= 0.88) != (b.kv >= 0.88) {
		return a.kv < 0.88
	}
	if a.load != b.load {
		return a.load < b.load
	}
	return a.kv < b.kv
}

func Overflow(available []candidate, current int, exact bool) *Node {
	if exact {
		chosen := available[0]
		for _, v := range available[1:] {
			if lighter(v, chosen) {
				chosen = v
			}
		}
		return chosen.n
	}
	first := rand.IntN(len(available))
	second := rand.IntN(len(available) - 1)
	if second >= first {
		second++
	}
	a, b := available[first], available[second]
	if a.n.ID == current || (b.n.ID != current && lighter(b, a)) {
		return b.n
	}
	return a.n
}
