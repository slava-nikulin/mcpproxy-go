package stdiobridge

import (
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Reproduce #2462 without a real 30-minute wait. The idle sweep closes
// the SSE stream, then the core refuses the next GET for the expired ID.
func idleCore(t *testing.T, expire <-chan struct{}, afterExpiry func(http.ResponseWriter, *http.Request, http.Handler)) *fixture {
	t.Helper()
	var expired atomic.Bool
	return newFixture(t, fixtureOptions{instance: "inst-1", noSocket: true, wrap: func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if expired.Load() {
				afterExpiry(w, r, next)
				return
			}
			if r.Method == http.MethodGet {
				w.Header().Set("Content-Type", "text/event-stream")
				w.(http.Flusher).Flush()
				select {
				case <-expire:
					expired.Store(true)
				case <-r.Context().Done():
				}
				return
			}
			next.ServeHTTP(w, r)
		})
	}})
}

func TestBridge_IdleSessionReopens(t *testing.T) {
	expire := make(chan struct{})
	replay := make(chan struct{})
	proceed := make(chan struct{})
	var refused atomic.Bool
	f := idleCore(t, expire, func(w http.ResponseWriter, r *http.Request, next http.Handler) {
		switch {
		case r.Method == http.MethodGet && !refused.Swap(true):
			http.Error(w, "Session not found", http.StatusNotFound)
			return
		case r.Method == http.MethodPost && r.Header.Get(headerSession) == "":
			close(replay)
			select {
			case <-proceed:
			case <-r.Context().Done():
				return
			}
		}
		next.ServeHTTP(w, r)
	})
	h := startBridge(t, defaultOptions(Candidate{Kind: KindExplicit, URL: f.tcpURL + "/all"}))
	h.initialize()
	h.send(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	require.NotNil(t, h.recvID(2)["result"])
	close(expire)
	select {
	case <-replay:
	case err := <-h.done:
		t.Fatalf("bridge exited on idle expiry: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no new initialize after GET 404")
	}
	// A client request received during recovery must wait for the new session.
	h.send(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"count","arguments":{}}}`)
	close(proceed)
	require.Equal(t, "notifications/tools/list_changed", h.recv()["method"])
	reply := h.recv()
	require.Equal(t, float64(3), reply["id"])
	require.Equal(t, "1", resultText(t, reply))
	require.NoError(t, h.in.Close())
	require.NoError(t, h.wait())

	var posts []recordedRequest
	for _, r := range f.recorded() {
		if r.method == http.MethodPost {
			posts = append(posts, r)
		}
	}
	require.Len(t, posts, 6)
	require.Equal(t, initLine, posts[3].body)
	require.Equal(t, "inst-1", posts[3].header.Get(headerInstance))
	require.Empty(t, posts[3].header.Get(headerSession))
	require.Equal(t, initializedLine, posts[4].body)
	oldID, newID := posts[1].header.Get(headerSession), posts[4].header.Get(headerSession)
	require.NotEmpty(t, oldID)
	require.NotEmpty(t, newID)
	require.NotEqual(t, oldID, newID)
	require.Equal(t, newID, posts[5].header.Get(headerSession))
	require.Equal(t, int32(1), f.calls.Load())
}

// Do not continue with a different server or a different client-visible
// contract. A failed replay must neither answer initialize twice nor loop.
func TestBridge_IdleRecoveryFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name           string
		changeInstance bool
		request        string
		initReply      string
		wantInits      int
	}{
		{name: "changed instance", changeInstance: true, wantInits: 1},
		{name: "changed capabilities", initReply: `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}}`, wantInits: 2},
		{name: "rejected initialize", initReply: `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"refused"}}`, wantInits: 2},
		{name: "new stream refused", wantInits: 2},
		{name: "profile", request: `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"set_profile","arguments":{}}}`, wantInits: 1},
		{name: "subscription", request: `{"jsonrpc":"2.0","id":2,"method":"resources/subscribe","params":{"uri":"test://r"}}`, wantInits: 1},
		{name: "log level", request: `{"jsonrpc":"2.0","id":2,"method":"logging/setLevel","params":{"level":"info"}}`, wantInits: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expire := make(chan struct{})
			f := idleCore(t, expire, func(w http.ResponseWriter, r *http.Request, next http.Handler) {
				if r.Method == http.MethodGet {
					if tc.changeInstance {
						w.Header().Set(headerInstance, "inst-2")
					}
					http.Error(w, "Session not found", http.StatusNotFound)
					return
				}
				if tc.initReply != "" && r.Method == http.MethodPost && r.Header.Get(headerSession) == "" {
					w.Header().Set(headerSession, "replacement")
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, tc.initReply)
					return
				}
				next.ServeHTTP(w, r)
			})
			h := startBridge(t, defaultOptions(Candidate{Kind: KindExplicit, URL: f.tcpURL}))
			h.initialize()
			if tc.request != "" {
				h.send(tc.request)
				h.recvID(2) // even an unsuccessful state change conservatively blocks recovery
			} else {
				h.send(`{"jsonrpc":"2.0","id":2,"method":"ping"}`)
				require.NotNil(t, h.recvID(2)["result"])
			}
			close(expire)
			var exit *ExitError
			require.ErrorAs(t, h.wait(), &exit)
			require.Equal(t, 1, exit.Code)
			var inits int
			for _, r := range f.recorded() {
				if r.body == initLine {
					inits++
				}
			}
			require.Equal(t, tc.wantInits, inits)
			for line := range h.lines {
				t.Errorf("unexpected replay output: %s", line)
			}
		})
	}
}
