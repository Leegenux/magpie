package agentplug

import (
	"testing"
	"time"
)

func TestCurrentReturnsCachedAgentsWhileStampRefreshes(t *testing.T) {
	oldCur := cur.Load()
	oldNext := nextCheck.Load()
	oldStamp := stampFunc
	oldRefreshing := refreshing.Load()
	t.Cleanup(func() {
		cur.Store(oldCur)
		nextCheck.Store(oldNext)
		stampFunc = oldStamp
		refreshing.Store(oldRefreshing)
	})

	previous := &set{stamp: "old"}
	cur.Store(previous)
	nextCheck.Store(0)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	stampFunc = func() string {
		close(started)
		<-release
		close(done)
		return "new"
	}
	refreshing.Store(false)

	got := current()
	if got != previous {
		t.Fatalf("current() returned %p, want cached set %p", got, previous)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		 t.Fatal("background stamp refresh did not start")
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("background stamp refresh did not finish")
	}
	deadline := time.Now().Add(time.Second)
	for {
		got := cur.Load()
		if got != nil && got.stamp == "new" {
			break
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if got := cur.Load(); got == nil || got.stamp != "new" {
		stamp := "<nil>"
		if got != nil {
			stamp = got.stamp
		}
		t.Fatalf("background refresh published stamp %q, want %q", stamp, "new")
	}
}

func TestRefreshDoesNotOverwriteReloadedAgents(t *testing.T) {
	oldCur := cur.Load()
	oldNext := nextCheck.Load()
	oldStamp := stampFunc
	oldRefreshing := refreshing.Load()
	t.Cleanup(func() {
		cur.Store(oldCur)
		nextCheck.Store(oldNext)
		stampFunc = oldStamp
		refreshing.Store(oldRefreshing)
	})

	previous := &set{stamp: "old"}
	reloaded := &set{stamp: "reloaded"}
	cur.Store(previous)
	nextCheck.Store(0)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	stampFunc = func() string {
		close(started)
		<-release
		close(done)
		return "stale-refresh"
	}
	refreshing.Store(false)

	if got := current(); got != previous {
		t.Fatalf("current() returned %p, want cached set %p", got, previous)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("background stamp refresh did not start")
	}
	Reload()
	cur.Store(reloaded)
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("background stamp refresh did not finish")
	}
	deadline := time.Now().Add(time.Second)
	for refreshing.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if refreshing.Load() {
		t.Fatal("background stamp refresh did not finish")
	}
	if got := cur.Load(); got != reloaded {
		t.Fatalf("stale refresh replaced reloaded set %p with %p", reloaded, got)
	}
}
