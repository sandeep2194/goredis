package server

import (
	"sync"

	"github.com/sandeep2194/goredis/internal/resp"
	"github.com/sandeep2194/goredis/internal/store"
)

func init() {
	register(
		command{name: "subscribe", arity: -2, fn: cmdSubscribe, noLock: true, noTx: true, inSubscribeMode: true},
		command{name: "unsubscribe", arity: -1, fn: cmdUnsubscribe, noLock: true, noTx: true, inSubscribeMode: true},
		command{name: "psubscribe", arity: -2, fn: cmdPSubscribe, noLock: true, noTx: true, inSubscribeMode: true},
		command{name: "punsubscribe", arity: -1, fn: cmdPUnsubscribe, noLock: true, noTx: true, inSubscribeMode: true},
		command{name: "publish", arity: 3, fn: cmdPublish, noLock: true},
	)
}

// hub routes published messages to subscribers. It has its own lock so that
// publishing never waits for the database lock.
type hub struct {
	mu       sync.RWMutex
	channels map[string]map[*client]struct{}
	patterns map[string]map[*client]struct{}
}

func newHub() *hub {
	return &hub{
		channels: map[string]map[*client]struct{}{},
		patterns: map[string]map[*client]struct{}{},
	}
}

func (h *hub) add(table map[string]map[*client]struct{}, key string, c *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if table[key] == nil {
		table[key] = map[*client]struct{}{}
	}
	table[key][c] = struct{}{}
}

func (h *hub) remove(table map[string]map[*client]struct{}, key string, c *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(table[key], c)
	if len(table[key]) == 0 {
		delete(table, key)
	}
}

// publish sends msg to every subscriber of channel and of a matching pattern
// and returns how many received it.
func (h *hub) publish(channel, msg string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	n := 0
	if subs := h.channels[channel]; len(subs) > 0 {
		var frame []byte
		frame = resp.AppendArray(frame, 3)
		frame = resp.AppendBulk(frame, "message")
		frame = resp.AppendBulk(frame, channel)
		frame = resp.AppendBulk(frame, msg)
		for c := range subs {
			c.deliver(frame)
			n++
		}
	}
	for pattern, subs := range h.patterns {
		if !store.GlobMatch(pattern, channel) {
			continue
		}
		var frame []byte
		frame = resp.AppendArray(frame, 4)
		frame = resp.AppendBulk(frame, "pmessage")
		frame = resp.AppendBulk(frame, pattern)
		frame = resp.AppendBulk(frame, channel)
		frame = resp.AppendBulk(frame, msg)
		for c := range subs {
			c.deliver(frame)
			n++
		}
	}
	return n
}

// drop removes every subscription of a client that is leaving.
func (h *hub) drop(c *client) {
	for ch := range c.channels {
		h.remove(h.channels, ch, c)
	}
	for p := range c.patterns {
		h.remove(h.patterns, p, c)
	}
	clear(c.channels)
	clear(c.patterns)
}

func cmdPublish(x *call) {
	x.w.Int(int64(x.s.hub.publish(x.args[1], x.args[2])))
}

func cmdSubscribe(x *call)  { subscribe(x, "subscribe", x.c.channels, x.s.hub.channels) }
func cmdPSubscribe(x *call) { subscribe(x, "psubscribe", x.c.patterns, x.s.hub.patterns) }

func cmdUnsubscribe(x *call) {
	unsubscribe(x, "unsubscribe", x.c.channels, x.s.hub.channels)
}

func cmdPUnsubscribe(x *call) {
	unsubscribe(x, "punsubscribe", x.c.patterns, x.s.hub.patterns)
}

// subscribe replies once per name with the kind, the name and how many
// subscriptions the client has now.
func subscribe(x *call, kind string, own map[string]struct{}, table map[string]map[*client]struct{}) {
	x.c.startPush()
	for _, name := range x.args[1:] {
		x.s.hub.add(table, name, x.c)
		own[name] = struct{}{}
		subscriptionReply(x, kind, name)
	}
}

func unsubscribe(x *call, kind string, own map[string]struct{}, table map[string]map[*client]struct{}) {
	names := x.args[1:]
	if len(names) == 0 { // no names means all of them
		for name := range own {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		x.w.Array(3)
		x.w.Bulk(kind)
		x.w.Null()
		x.w.Int(int64(len(x.c.channels) + len(x.c.patterns)))
		return
	}
	for _, name := range names {
		x.s.hub.remove(table, name, x.c)
		delete(own, name)
		subscriptionReply(x, kind, name)
	}
}

func subscriptionReply(x *call, kind, name string) {
	x.w.Array(3)
	x.w.Bulk(kind)
	x.w.Bulk(name)
	x.w.Int(int64(len(x.c.channels) + len(x.c.patterns)))
}
