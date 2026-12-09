package meowcaller

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

type fakeRelay struct {
	mu   sync.Mutex
	sent [][]byte
	in   chan []byte
	fail chan struct{}
}

func newFakeRelay() *fakeRelay {
	return &fakeRelay{in: make(chan []byte, 8), fail: make(chan struct{})}
}

func (f *fakeRelay) Send(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, append([]byte(nil), p...))
	return len(p), nil
}

func (f *fakeRelay) Recv(buf []byte) (int, error) {
	select {
	case p := <-f.in:
		return copy(buf, p), nil
	case <-f.fail:
		return 0, errors.New("down")
	}
}

func (f *fakeRelay) BufferedAmount() uint64 { return 0 }
func (f *fakeRelay) Close() error           { return nil }

func (f *fakeRelay) sentPackets() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.sent...)
}

func TestDualRelaySendsToBothAndSwapsAllocate(t *testing.T) {
	a, b := newFakeRelay(), newFakeRelay()
	d := newDualRelayChannel(zerolog.Nop(), a, []byte("alloc-a"), "a")
	defer d.Close()
	if _, err := d.Send([]byte("rtp-1")); err != nil {
		t.Fatal(err)
	}
	if !d.attachSecondary(b, []byte("alloc-b"), "b") {
		t.Fatal("attach failed")
	}
	if _, err := d.Send([]byte("alloc-a")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Send([]byte("rtp-2")); err != nil {
		t.Fatal(err)
	}
	gotA, gotB := a.sentPackets(), b.sentPackets()
	if len(gotA) != 3 || string(gotA[1]) != "alloc-a" || string(gotA[2]) != "rtp-2" {
		t.Fatalf("primary got %q", gotA)
	}
	if len(gotB) != 2 || string(gotB[0]) != "alloc-b" || string(gotB[1]) != "rtp-2" {
		t.Fatalf("secondary got %q", gotB)
	}
}

func TestDualRelayReceivesFromEither(t *testing.T) {
	a, b := newFakeRelay(), newFakeRelay()
	d := newDualRelayChannel(zerolog.Nop(), a, []byte("alloc-a"), "a")
	defer d.Close()
	d.attachSecondary(b, []byte("alloc-b"), "b")
	b.in <- []byte("from-b")
	buf := make([]byte, 64)
	n, err := d.Recv(buf)
	if err != nil || string(buf[:n]) != "from-b" {
		t.Fatalf("got %q %v", buf[:n], err)
	}
	close(a.fail)
	time.Sleep(20 * time.Millisecond)
	b.in <- []byte("still-b")
	n, err = d.Recv(buf)
	if err != nil || string(buf[:n]) != "still-b" {
		t.Fatalf("got %q %v", buf[:n], err)
	}
	close(b.fail)
	if _, err = d.Recv(buf); err == nil {
		t.Fatal("expected an error once both relays are down")
	}
}
