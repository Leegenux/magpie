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
	stampFunc = func() string {
		close(started)
		<-release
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
}
