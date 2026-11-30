package cache

import (
	"container/list"
	"context"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

type tokenEntry struct {
	key    string
	tokens []uint32
}

type Tokens struct {
	mu    sync.Mutex
	lru   list.List
	items map[string]*list.Element
	group singleflight.Group
}

func (t *Tokens) get(key string) []uint32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if elem := t.items[key]; elem != nil {
		t.lru.MoveToFront(elem)
		return elem.Value.(tokenEntry).tokens
	}
	return nil
}

func (t *Tokens) Fetch(ctx context.Context, key string, load func(context.Context) ([]uint32, error)) ([]uint32, error) {
	if tokens := t.get(key); tokens != nil {
		return tokens, nil
	}
	ch := t.group.DoChan(key, func() (any, error) {
		if tokens := t.get(key); tokens != nil {
			return tokens, nil
		}
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		tokens, e := load(work)
		if e != nil {
			return nil, e
		}
		if len(tokens) > 16384 {
			return tokens, nil
		}
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.items == nil {
			t.items = make(map[string]*list.Element)
		}
		if t.lru.Len() >= 512 {
			last := t.lru.Back()
			delete(t.items, last.Value.(tokenEntry).key)
			t.lru.Remove(last)
		}
		t.items[key] = t.lru.PushFront(tokenEntry{key, tokens})
		return tokens, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-ch:
		if result.Err != nil {
			return nil, result.Err
		}
		return result.Val.([]uint32), nil
	}
}
