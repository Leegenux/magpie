package gateway

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/yetone/magpie/internal/provider"
)

// Who answered a conversation is written to affinity.json behind the
// answer, once in a while: each answer marshalled up to 512 conversations
// and wrote and renamed the file, one answer after another.
func TestSticksWrittenBehind(t *testing.T) {
	fresh(t)
	was := sticksFlushAfter
	sticksFlushAfter = 2 * time.Second // as outside a test binary
	t.Cleanup(func() { flushSticks(); sticksFlushAfter = was })
	sticks.Lock()
	sticks.m = map[string]stick{}
	sticks.Unlock()
	os.Remove(sticksPath())
	c := candidate{p: provider.Provider{ID: "a", Key: "k"}, model: "m", rest: "a"}
	for i := range 200 {
		answered(fmt.Sprintf("conv-%d", i), c, 1, Usage{})
	}
	if _, err := os.Stat(sticksPath()); err == nil {
		t.Fatal("affinity.json written on a request answered")
	}
	sticks.Lock()
	_, ok := stickOf("conv-199")
	sticks.Unlock()
	if !ok {
		t.Fatal("the last answer isn't known in memory")
	}
	flushSticks() // as the gateway ends
	b, err := os.ReadFile(sticksPath())
	if err != nil {
		t.Fatalf("not written as the gateway ends: %v", err)
	}
	var saved map[string]savedStick
	if err := json.Unmarshal(b, &saved); err != nil || len(saved) != 200 {
		t.Fatalf("written %d conversations (%v), want 200", len(saved), err)
	}

	// and by itself, a moment later
	sticksFlushAfter = 10 * time.Millisecond
	os.Remove(sticksPath())
	answered("conv-late", c, 1, Usage{})
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if b, err := os.ReadFile(sticksPath()); err == nil && json.Unmarshal(b, &saved) == nil && saved["conv-late"].Who != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("an answer never written")
		}
	}
}

func TestSticksBurstWrites(t *testing.T) {
	fresh(t)
	was := sticksFlushAfter
	sticksFlushAfter = 2 * time.Second
	defer func() { sticksFlushAfter = was }()
	synctest.Test(t, func(t *testing.T) {
		c := candidate{p: provider.Provider{ID: "a", Key: "k"}, model: "m", rest: "a"}
		turn := func() int {
			t.Helper()
			b, err := os.ReadFile(sticksPath())
			if err != nil {
				t.Fatal(err)
			}
			var saved map[string]savedStick
			if err := json.Unmarshal(b, &saved); err != nil {
				t.Fatal(err)
			}
			return saved["busy"].Turn
		}
		last, writes := 0, 0
		for i := 1; i <= 7; i++ {
			answered("busy", c, i, Usage{})
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if got := turn(); got != last {
				last, writes = got, writes+1
			}
			time.Sleep(time.Second)
		}
		t.Logf("7 answers over 21 seconds: %d snapshots before shutdown, latest turn %d", writes, last)
		if writes != 2 || last < 4 {
			t.Errorf("want two snapshots with progress during the burst, got %d through turn %d", writes, last)
		}
		flushSticks()
		if got := turn(); got != 7 {
			t.Errorf("shutdown persisted turn %d, want 7", got)
		}
	})
}

func TestSticksShutdownRetriesFailedWrite(t *testing.T) {
	fresh(t)
	was := sticksFlushAfter
	sticksFlushAfter = 2 * time.Second
	defer func() { sticksFlushAfter = was }()
	synctest.Test(t, func(t *testing.T) {
		tmp := sticksPath() + ".magpie-tmp"
		if err := os.MkdirAll(tmp, 0700); err != nil {
			t.Fatal(err)
		}
		answered("retry", candidate{p: provider.Provider{ID: "a", Key: "k"}, model: "m", rest: "a"}, 8, Usage{})
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if _, err := os.Stat(sticksPath()); !os.IsNotExist(err) {
			t.Fatal("initial write should fail")
		}
		os.Remove(tmp)
		flushSticks()
		b, err := os.ReadFile(sticksPath())
		var saved map[string]savedStick
		if err != nil || json.Unmarshal(b, &saved) != nil || saved["retry"].Turn != 8 {
			t.Fatalf("shutdown did not retry: %v", err)
		}
	})
}

func BenchmarkAnswered(b *testing.B) {
	was := sticksFlushAfter
	sticksFlushAfter = 2 * time.Second // as outside a test binary
	b.Cleanup(func() { flushSticks(); sticksFlushAfter = was })
	sticks.Lock()
	sticks.m = map[string]stick{}
	for i := range sticksKept {
		sticks.m[fmt.Sprintf("conv-%d", i)] = stick{rest: "a", who: "a#k", model: "m", turn: 3, at: time.Now()}
	}
	sticks.Unlock()
	c := candidate{p: provider.Provider{ID: "a", Key: "k"}, model: "m", rest: "a"}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		answered(fmt.Sprintf("conv-%d", i%sticksKept), c, 3, Usage{Input: 100})
	}
	b.StopTimer()
	flushSticks()
}
