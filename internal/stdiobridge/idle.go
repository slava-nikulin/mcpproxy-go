package stdiobridge

import (
	"bytes"
	"crypto/sha256"
)

// The client sees only the first initialize response. Keep fingerprints of
// the negotiated fields rather than retaining a potentially large result.
// A differently encoded capability set conservatively fails closed.
type initContract struct {
	version                    string
	capabilities, instructions [sha256.Size]byte
	tools, prompts, resources  bool
}

func handshakeContract(version string, result []byte) initContract {
	members, _ := objectMembers(result) // already checked by validInitializeResult
	caps := lookup(members, "capabilities")
	changed := func(name string) bool {
		return bytes.Equal(paramMember(paramMember(caps, name), "listChanged"), []byte("true"))
	}
	return initContract{
		version:      version,
		capabilities: sha256.Sum256(caps),
		instructions: sha256.Sum256(lookup(members, "instructions")),
		tools:        changed("tools"),
		prompts:      changed("prompts"),
		resources:    changed("resources"),
	}
}

// Until state replay is implemented (FR-009b), never fall back to a
// default profile, log level or subscription set after a stateful request.
func changesSession(m *message) bool {
	switch m.method {
	case "logging/setLevel", "resources/subscribe", "resources/unsubscribe":
		return true
	case "tools/call":
		name := paramMember(m.params, "name")
		return valueKind(name) != 's' || decodeString(name) == "set_profile"
	}
	return false
}

// reopenIdle handles a 404 on a previously established GET stream, after
// the response's instance and header bounds have been checked. Only an
// idle, stateless session on the same core can use this path. No ordinary
// request is ever replayed, even for an explicit --url.
func (b *Bridge) reopenIdle(gen uint64, sh sessionHeaders, trusted bool) bool {
	b.mu.Lock()
	if gen != b.gen || b.stopping() || b.phase != phaseReady || !b.streamOpened ||
		sh.id == "" || sh.instance == "" || b.sessionBound ||
		!b.inflight.alone() || len(b.srvByBridge) != 0 || len(b.srvRejecting) != 0 {
		b.mu.Unlock()
		return false
	}
	// Only the GET worker is active. The dispatcher takes b.mu before
	// starting each POST, so closing the gate here also covers requests
	// that are queued but have not yet acquired an HTTP connection.
	// Hold new input in the normal bounded queue until initialized and
	// the replacement stream are ready. Keep the original target and peer checks.
	b.gateOpen = false
	b.phase = phaseHandshake
	b.streamOpened = false
	b.gen++
	t, p := b.target, b.initReq
	b.mu.Unlock()

	if !trusted {
		b.deleteSession()
	}
	if !b.stopping() && !b.tryInitialize(p, t, attemptTimeout, sh) {
		b.sessionLost(false)
	}
	return true
}

// FR-010: let the client refresh cached lists after a successful re-open.
func (b *Bridge) refreshLists(gen uint64) {
	notify := func(name string, enabled bool) {
		if !enabled {
			return
		}
		method := "notifications/" + name + "/list_changed"
		raw := []byte(`{"jsonrpc":"2.0","method":"` + method + `"}`)
		b.serverNotification(&message{method: method, raw: raw}, gen, b.reqCtx.Done())
	}
	notify("tools", b.contract.tools)
	notify("prompts", b.contract.prompts)
	notify("resources", b.contract.resources)
}
