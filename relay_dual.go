package meowcaller

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/rs/zerolog"
)

type dualRelayChannel struct {
	log zerolog.Logger

	mu        sync.RWMutex
	secondary relayChannel
	secAlloc  []byte
	closed    bool

	primary      relayChannel
	primaryAlloc []byte
	primaryName  string
	secName      string
	primaryAlive atomic.Bool
	secAlive     atomic.Bool

	rx   chan []byte
	errs chan error
	done chan struct{}
}

func newDualRelayChannel(log zerolog.Logger, primary relayChannel, primaryAlloc []byte, primaryName string) *dualRelayChannel {
	d := &dualRelayChannel{
		log:          log,
		primary:      primary,
		primaryAlloc: bytes.Clone(primaryAlloc),
		primaryName:  primaryName,
		rx:           make(chan []byte, 64),
		errs:         make(chan error, 2),
		done:         make(chan struct{}),
	}
	d.primaryAlive.Store(true)
	go d.pump(primary, primaryName, &d.primaryAlive)
	return d
}

func (d *dualRelayChannel) attachSecondary(ch relayChannel, alloc []byte, name string) bool {
	d.mu.Lock()
	if d.closed || d.secondary != nil {
		d.mu.Unlock()
		return false
	}
	d.secondary = ch
	d.secAlloc = bytes.Clone(alloc)
	d.secName = name
	d.mu.Unlock()
	d.secAlive.Store(true)
	go d.pump(ch, name, &d.secAlive)
	return true
}

func (d *dualRelayChannel) pump(ch relayChannel, name string, alive *atomic.Bool) {
	buf := make([]byte, 1500)
	first := true
	for {
		n, err := ch.Recv(buf)
		if err != nil {
			alive.Store(false)
			select {
			case d.errs <- err:
			default:
			}
			return
		}
		if first {
			first = false
			d.log.Info().Str("relay_name", name).Int("bytes", n).Msg("first packet from relay")
		}
		pkt := append([]byte(nil), buf[:n]...)
		select {
		case d.rx <- pkt:
		case <-d.done:
			return
		}
	}
}

func (d *dualRelayChannel) Send(packet []byte) (int, error) {
	d.mu.RLock()
	secondary, secAlloc := d.secondary, d.secAlloc
	d.mu.RUnlock()
	var n int
	var err error
	if d.primaryAlive.Load() {
		n, err = d.primary.Send(packet)
		if err != nil {
			d.primaryAlive.Store(false)
		}
	} else {
		err = errors.New("primary relay is down")
	}
	if secondary != nil && d.secAlive.Load() {
		sec := packet
		if bytes.Equal(packet, d.primaryAlloc) {
			sec = secAlloc
		}
		if _, serr := secondary.Send(sec); serr != nil {
			d.secAlive.Store(false)
		} else if err != nil {
			return len(packet), nil
		}
	}
	return n, err
}

func (d *dualRelayChannel) Recv(buf []byte) (int, error) {
	for {
		select {
		case pkt := <-d.rx:
			return copy(buf, pkt), nil
		case err := <-d.errs:
			if !d.primaryAlive.Load() && !d.secAlive.Load() {
				return 0, err
			}
		case <-d.done:
			return 0, errors.New("meowcaller: relay link closed")
		}
	}
}

func (d *dualRelayChannel) BufferedAmount() uint64 {
	d.mu.RLock()
	secondary := d.secondary
	d.mu.RUnlock()
	total := d.primary.BufferedAmount()
	if secondary != nil {
		if b := secondary.BufferedAmount(); b > total {
			total = b
		}
	}
	return total
}

func (d *dualRelayChannel) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	secondary := d.secondary
	d.mu.Unlock()
	close(d.done)
	err := d.primary.Close()
	if secondary != nil {
		_ = secondary.Close()
	}
	return err
}
