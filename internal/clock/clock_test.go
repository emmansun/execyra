package clock

import (
	"testing"
	"time"
)

func TestSystemNowIsUTC(t *testing.T) {
	t.Parallel()
	got := System{}.Now()
	if got.Location() != time.UTC {
		t.Fatalf("System.Now location = %v, want UTC", got.Location())
	}
	if time.Since(got) > time.Minute {
		t.Fatalf("System.Now returned stale time: %v", got)
	}
}

func TestFake(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("X", 8*3600))
	f := NewFake(start)
	if got := f.Now(); !got.Equal(start.UTC()) || got.Location() != time.UTC {
		t.Fatalf("Now() = %v (%v), want %v UTC", got, got.Location(), start.UTC())
	}
	f.Advance(90 * time.Second)
	if got, want := f.Now(), start.UTC().Add(90*time.Second); !got.Equal(want) {
		t.Fatalf("after Advance Now() = %v, want %v", got, want)
	}
	next := time.Date(2030, 6, 7, 8, 9, 10, 0, time.FixedZone("Y", -5*3600))
	f.Set(next)
	if got := f.Now(); !got.Equal(next.UTC()) || got.Location() != time.UTC {
		t.Fatalf("after Set Now() = %v (%v), want %v UTC", got, got.Location(), next.UTC())
	}
}

func TestFakeConcurrentAccess(t *testing.T) {
	t.Parallel()
	f := NewFake(time.Unix(0, 0).UTC())
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for j := 0; j < 100; j++ {
				f.Advance(time.Millisecond)
				_ = f.Now()
			}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}
	if got, want := f.Now(), time.Unix(0, 0).UTC().Add(800*time.Millisecond); !got.Equal(want) {
		t.Fatalf("Now() = %v, want %v", got, want)
	}
}
