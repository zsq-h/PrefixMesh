package router

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestCanonicalBlockPrefixAndCacheIsolation(t *testing.T) {
	a, e := Canonicalize([]byte(`{"model":"m","messages":[{"role":"system","content":"` + strings.Repeat("system ", 30) + `"}],"tools":[{"function":{"parameters":{"z":2,"a":1}}}],"temperature":0}`))
	if e != nil {
		t.Fatal(e)
	}
	b, e := Canonicalize([]byte(`{"temperature":0,"tools":[{"function":{"parameters":{"a":1,"z":2}}}],"messages":[{"content":"` + strings.Repeat("system ", 30) + `","role":"system"}],"model":"m"}`))
	if e != nil || string(a.Body) != string(b.Body) || !a.Cacheable {
		t.Fatal(e, string(a.Body), string(b.Body))
	}
	if CacheKey("a", a.Body) == CacheKey("b", a.Body) {
		t.Fatal("tenant collision")
	}
	c, e := Canonicalize([]byte(strings.Replace(string(a.Body), `"}],"model"`, `"},{"role":"user","content":"`+strings.Repeat("new ", 30)+`"}],"model"`, 1)))
	if e != nil {
		t.Fatal(e)
	}
	before, after := Blocks(a.Prefix, 64), Blocks(c.Prefix, 64)
	index := NewIndex(1024, time.Second, false)
	now := time.Now()
	index.Add(0, before, now)
	if len(after) <= len(before) || index.LCP(0, after, now) != len(before) || index.LCP(0, after, now.Add(time.Second)) != 0 {
		t.Fatal("wrong prefix or expiry", len(before), len(after))
	}
}

func TestOverflowAndConsistentAffinity(t *testing.T) {
	now := time.Now()
	index := NewIndex(4096, time.Minute, false)
	s := NewScheduler([]string{"a", "b"}, index, 1, .65, .8, 16, 24, 8)
	blocks := Blocks([]byte(strings.Repeat("warm ", 100)), 64)
	index.Add(0, blocks, now)
	if s.Choose("prefix_mesh", "key", blocks, -1).ID != 0 {
		t.Fatal("missed warm replica")
	}
	s.Nodes[0].Inflight.Store(9)
	if s.Choose("prefix_mesh", "key", blocks, -1).ID != 1 {
		t.Fatal("failed to overflow overloaded replica")
	}
	first := s.Choose("consistent_hash", "affinity", blocks, -1)
	for range 100 {
		if s.Choose("consistent_hash", "affinity", nil, -1) != first {
			t.Fatal("unstable hash affinity")
		}
	}
}

func BenchmarkRouting(b *testing.B) {
	for _, n := range []int{2, 16, 64, 256} {
		b.Run(fmt.Sprintf("N%d", n), func(b *testing.B) {
			nodes := make([]string, n)
			for i := range nodes {
				nodes[i] = fmt.Sprintf("replica-%d", i)
			}
			index := NewIndex(65536, time.Minute, false)
			s := NewScheduler(nodes, index, 1, .65, .8, 16, 24, 8)
			blocks := Blocks([]byte(strings.Repeat("prefix data ", 300)), 64)
			index.Add(0, blocks, time.Now())
			s.Nodes[0].Inflight.Store(10)
			available := make([]candidate, n)
			for i, node := range s.Nodes {
				available[i] = candidate{node, int(node.Inflight.Load()), 0}
			}
			b.Run("Full", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_ = s.Choose("prefix_mesh", "", blocks, -1)
				}
			})
			b.Run("Overflow", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_ = Overflow(available, 0, n <= 4)
				}
			})
		})
	}
}
