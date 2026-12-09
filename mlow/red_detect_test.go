package mlow

import "testing"

func TestRedDetectLatchesOnConsistentRedPackets(t *testing.T) {
	d := NewMlowDecoder()
	d.EnableRedDetect()
	pkt := []byte{0x86, 0x01, 0x00, 0x14, 0x00}
	for i := 0; i < 3; i++ {
		d.Decode(pkt)
	}
	if !d.redLatched {
		t.Fatal("expected RED to be detected")
	}
}

func TestRedDetectIgnoresBareFrames(t *testing.T) {
	d := NewMlowDecoder()
	d.EnableRedDetect()
	for _, b := range []byte{0x12, 0x34, 0x56, 0x22, 0x40, 0x11} {
		d.Decode([]byte{b, 0x01, 0x02, 0x03, 0x04})
	}
	if d.redLatched {
		t.Fatal("bare frames must not latch RED")
	}
}
