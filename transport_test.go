package fundingbook

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// This is the actual Gorilla transport on loopback only. It never dials the
// public endpoint, supplies credentials, or changes production configuration.
func localBookServer(t *testing.T, gap bool) (*httptest.Server, <-chan error) {
	t.Helper()
	finished := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrade := websocket.Upgrader{}
		conn, err := upgrade.Upgrade(w, r, nil)
		if err != nil {
			finished <- err
			return
		}
		defer conn.Close()
		err = func() error {
			conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
			var conf map[string]any
			if err := conn.ReadJSON(&conf); err != nil {
				return err
			}
			if conf["event"] != "conf" || conf["flags"] != float64(SequenceFlag) || len(conf) != 2 {
				return fmt.Errorf("unexpected conf: %v", conf)
			}
			if err := conn.WriteJSON(map[string]any{"event": "conf", "status": "OK", "flags": SequenceFlag}); err != nil {
				return err
			}
			var sub map[string]any
			if err := conn.ReadJSON(&sub); err != nil {
				return err
			}
			if sub["event"] != "subscribe" || sub["channel"] != "book" || sub["symbol"] != "fUSD" || sub["prec"] != "P0" || sub["freq"] != "F0" || sub["len"] != "100" || len(sub) != 6 {
				return fmt.Errorf("unexpected subscription: %v", sub)
			}
			frames := []string{`{"event":"subscribed","channel":"book","symbol":"fUSD","prec":"P0","freq":"F0","len":"100","chanId":42}`, `[42,[[0.0002,2,1,10]],0]`, `[42,"hb",1]`}
			if gap {
				frames = append(frames, `[42,"hb",3]`)
			}
			for _, raw := range frames {
				if err := conn.WriteMessage(websocket.TextMessage, []byte(raw)); err != nil {
					return err
				}
			}
			// The client must close the real network connection after gap or cancellation.
			if _, _, err := conn.ReadMessage(); err == nil {
				return errors.New("expected client disconnect")
			} else {
				var timeout net.Error
				if errors.As(err, &timeout) && timeout.Timeout() {
					return errors.New("client socket remained open until server timeout")
				}
			}
			return nil
		}()
		finished <- err
	}))
	t.Cleanup(server.Close)
	return server, finished
}
func localConnector(server *httptest.Server) connector {
	return func(ctx context.Context) (socket, error) {
		conn, _, err := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		return conn, err
	}
}
func serverFinished(t *testing.T, finished <-chan error) {
	t.Helper()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("local websocket was not closed")
	}
}
func TestRealTransportHandshakeSnapshotAndGap(t *testing.T) {
	server, finished := localBookServer(t, true)
	s := serviceFor(t, &fakeSink{})
	conn, err := localConnector(server)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer closeSocket(conn)
	err = s.receive(context.Background(), conn)
	var gap *ResyncError
	if !errors.As(err, &gap) || gap.Reason != "sequence_gap_or_reordering" {
		t.Fatal(err)
	}
	capture := snapshot(t, s.book, 0)
	equal(t, capture.Status, "gap")
	equal(t, capture.Features["book_features"], nil)
	equal(t, *capture.LastSequence, 1)
	closeSocket(conn)
	serverFinished(t, finished)
}
func TestRealTransportCanceledReadIsJoinedAndClosed(t *testing.T) {
	server, finished := localBookServer(t, false)
	s := serviceFor(t, &fakeSink{})
	s.connect = localConnector(server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for !s.book.Initialized() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !s.book.Initialized() {
		t.Fatal("loopback snapshot not received")
	}
	equal(t, side(t, s.book, "offer")["total_amount"], "10")
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("real socket cancellation exceeded bound")
	}
	serverFinished(t, finished)
	equal(t, snapshot(t, s.book, 0).Status, "disconnected")
	if !s.writer.idle() {
		t.Fatal("writer not joined")
	}
}
