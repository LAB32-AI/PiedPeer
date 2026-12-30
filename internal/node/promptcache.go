package node

import (
	"encoding/json"
	"sync"

	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// The engine keeps what it computed for a prompt and uses it again for the
// next prompt that begins the same. Whoever sends that next prompt learns,
// from the time the answer takes, how far it agrees with the one before.
// So the node decides for every request whether the engine may use what it
// kept: only when the slot holds a prompt of the same requester. A member
// of a group is a requester in that group only; the node's own user is one
// more requester, so a member learns nothing about the owner's prompts and
// the owner's cache is not kept for a member.

// promptOwner names the node's own user as a requester. A member's name
// holds a "/", so no member can have this one.
const promptOwner = "owner"

func promptMember(groupID, peerID string) string { return groupID + "/" + peerID }

// promptSlot is what the node knows about one slot of an engine.
type promptSlot struct {
	holds string // the requester whose prompt the slot holds; "" when not known
	busy  int    // requests sent to the slot that have not ended
	turn  uint64 // counts the requests sent to the slot
	used  uint64 // promptSlots.clock when the slot was last chosen
}

type promptSlots struct {
	mu     sync.Mutex
	clock  uint64
	models map[manifest.ID][]promptSlot
}

// forRequest sets "cache_prompt" and "id_slot" in a request body for an
// engine that knows them, and returns the body to send. done must be
// called when the request has ended (its first call counts); processed
// says that the engine demonstrably read this request's prompt: it
// answered with 200, the answer was read to its end, and it reported more
// than zero prompt tokens.
//
// The slot is named because the engine would otherwise pick the slot whose
// prompt is most like the new one, which may be another requester's.
//
// The requester is noted as the one whose prompt the slot holds only after
// such an answer. In every other case the slot may still hold the prompt
// of the requester before: a request that is cancelled or fails before
// its prompt was read, one the engine refuses, one with an empty prompt
// (llama-server answers that with 200 and leaves the slot as it was).
// Then the slot is held by nobody and the next request in it, whoever
// makes it, is sent without the cache.
//
// What was checked with llama-server build 12359 and -np 2: "id_slot" is
// honoured, also when that slot is busy (the request waits for it while
// another slot is idle) and for every prompt of a prompt array; a request
// with "n" or "n_cmpl" of 2 runs in the named slot and puts a copy of its
// prompt into the other one. Only the owner can send such a request
// (clampRequest refuses "n" other than 1 and drops "n_cmpl"). While it
// runs no slot of the model is held by anybody, and none after it.
func (p *promptSlots) forRequest(id manifest.ID, eng engine.Engine, ep engine.Endpoint, who string, body []byte) (out []byte, done func(processed bool)) {
	caps := eng.Capabilities()
	var m map[string]json.RawMessage
	if !caps.PromptCache || ep == engine.Embeddings || json.Unmarshal(body, &m) != nil || m == nil {
		return body, func(bool) {}
	}
	wide := notOne(m["n"]) || notOne(m["n_cmpl"])
	p.mu.Lock()
	slots := p.models[id]
	if len(slots) != max(caps.Slots, 1) {
		slots = make([]promptSlot, max(caps.Slots, 1))
		if p.models == nil {
			p.models = map[manifest.ID][]promptSlot{}
		}
		p.models[id] = slots
	}
	pick, cache := -1, false
	for i := range slots {
		if !wide && slots[i].busy == 0 && slots[i].holds == who {
			pick, cache = i, true
			break
		}
	}
	if pick < 0 {
		// The slot with the fewest requests, then the one unused longest.
		pick = 0
		for i := range slots {
			if slots[i].busy < slots[pick].busy || slots[i].busy == slots[pick].busy && slots[i].used < slots[pick].used {
				pick = i
			}
		}
	}
	// touched are the slots this request may write to.
	touched := slots[pick : pick+1]
	if wide {
		touched = slots
	}
	p.clock++
	slots[pick].used = p.clock
	for i := range touched {
		touched[i].busy++
		touched[i].turn++
		touched[i].holds = ""
	}
	turn := slots[pick].turn
	p.mu.Unlock()

	m["cache_prompt"], _ = json.Marshal(cache)
	m["id_slot"], _ = json.Marshal(pick)
	out, _ = json.Marshal(m) // m was read from JSON, so this does not fail
	ended := false
	return out, func(processed bool) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if ended {
			return
		}
		ended = true
		for i := range touched {
			touched[i].busy--
			if wide {
				// Whatever ran in the slot meanwhile, a copy of this
				// request's prompt may have come after it.
				touched[i].turn++
				touched[i].holds = ""
			}
		}
		if !wide && processed && slots[pick].turn == turn {
			slots[pick].holds = who
		}
	}
}

// notOne reports whether a count in a request is given and is not 1.
func notOne(raw json.RawMessage) bool {
	var v float64
	return raw != nil && (json.Unmarshal(raw, &v) != nil || v != 1)
}

// upstreamApart reports whether this node's engine may answer group
// members. An engine of kind "openai" is somebody else's server behind a
// URL: the node cannot tell it whose prompt a slot holds (forRequest does
// nothing for it), so if that server keeps prompts, a member can learn
// from the time an answer takes how far its prompt agrees with another
// requester's (finding R2-ROUTE-5). Such an engine answers the node's own
// user only, unless the owner states in the config that the server keeps
// no prompts between requests (engine.upstream_keeps_no_prompts). The
// node cannot check that statement.
func (n *Node) upstreamApart() bool {
	return n.Cfg.Engine.Kind != "openai" || n.Cfg.Engine.UpstreamKeepsNoPrompts
}

// notApartMessage is what a member is told that asks for a model this
// node would serve to its group but for upstreamApart.
const notApartMessage = "model is not shared with members: this node's engine is another server, and its owner has not stated that it keeps no prompts between requests"

// warnSharedUpstream writes one warning at start when the engine is of
// kind "openai", the owner chose to share a model with a group and has
// not made the statement of upstreamApart: the model is then not served
// to members. The engine's kind is logged and nothing else of its
// settings: the URL may hold a password.
func (n *Node) warnSharedUpstream(models []store.Model) {
	if n.upstreamApart() {
		return
	}
	for _, g := range n.Groups.All() {
		sh := n.sharing(g.ID())
		for _, m := range models {
			if sh.use(m.ID) {
				n.Log.Warn("a model is set to be shared with a group and the engine is another server: this node cannot keep that server's prompt cache apart between requesters, "+
					"so the model is NOT shared: members are not offered it and their requests are refused (your own requests work as before). "+
					"If that server keeps prompts between requests, a member could learn from the time an answer takes how far its prompt agrees with the prompt of another member or of the owner. "+
					"To share the model, make sure that the server keeps no prompt cache between requests and set upstream_keeps_no_prompts = true in the [engine] section of the config",
					"engine_kind", n.Cfg.Engine.Kind)
				return
			}
		}
	}
}
