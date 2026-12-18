package provider

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/filememo"
)

// A cold read during a filememo hold still sees a different process's
// completed write. That process cannot invalidate this one's cache.
func TestCatalogLoginsSeeExternalChange(t *testing.T) {
	claudeHome(t)
	saveLogins(t, savedLogin{Agent: "codex", User: "old@x.com"})
	release := filememo.Hold()
	defer release()
	if ls := catalogLogins(); len(ls) != 1 || ls[0].User != "old@x.com" {
		t.Fatal("missing original login")
	}
	if err := os.WriteFile(loginsPath(), []byte(`[{"agent":"codex","user":"updated@x.com"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if ls := catalogLogins(); len(ls) != 1 || ls[0].User != "updated@x.com" {
		t.Fatal("catalog kept the previous login after another process wrote the file")
	}
}

// One periodic scan has taken the file lock but hasn't yet updated the
// discovery timestamp. Other callers should not start a duplicate scan.
func TestOnlyOnePeriodicDiscovery(t *testing.T) {
	signIn(t)
	rememberLogins(true)
	loginsSeenAt.Store(time.Now().Add(-31 * time.Second).UnixNano())
	locked := loginsMu.Locked
	defer func() { loginsMu.Locked = locked }()
	entered, resume, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	loginsMu.Locked = func() {
		locked()
		once.Do(func() { close(entered); <-resume })
	}
	go func() { rememberLogins(false); close(finished) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(resume)
		<-finished
		t.Fatal("periodic discovery didn't run")
	}
	done := make(chan struct{})
	go func() { rememberLogins(false); close(done) }()
	select {
	case <-done:
		close(resume)
		<-finished
	case <-time.After(3 * time.Second):
		close(resume)
		<-finished
		<-done
		t.Fatal("redundant scan queued behind periodic discovery")
	}
	if loginsLookDue() {
		t.Fatal("periodic discovery was skipped")
	}
}

// A slow Claude credential read must not queue a Codex-only list behind
// it when discovery is already up to date (#5430).
func TestCodexListSkipsClaudeCredential(t *testing.T) {
	signIn(t)
	rememberLogins(true)
	claudeCacheMu.Lock()
	done := make(chan []Login, 1)
	go func() { done <- Logins("codex") }()
	select {
	case ls := <-done:
		claudeCacheMu.Unlock()
		if len(ls) != 1 || !ls[0].Active || ls[0].User != "me@example.com" {
			t.Fatalf("wrong active Codex login: %+v", ls)
		}
	case <-time.After(3 * time.Second):
		claudeCacheMu.Unlock()
		<-done
		t.Fatal("Codex-only listing waited for Claude credentials")
	}
}

// Different routing checks in one request can share one protected read.
func TestCatalogChecksShareLoginRead(t *testing.T) {
	claudeHome(t)
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	saveLogins(t,
		savedLogin{Agent: "claude", User: "a@x.com", On: true, Auth: []byte(`{"claudeAiOauth":{"accessToken":"tok-a","refreshToken":"r-a"}}`)},
		savedLogin{Agent: "codex", User: "b@x.com", Paused: true},
		savedLogin{Agent: "codex", User: "c@x.com", On: true},
	)
	p := Provider{Account: &Account{Agent: "codex", User: "b@x.com"}}
	defer func(d time.Duration) { heldFor = d }(heldFor)
	heldFor = time.Hour
	release := Hold()
	defer release()
	if len(catalogLogins()) != 3 {
		t.Fatal("missing saved accounts")
	}
	for _, check := range []struct {
		name string
		read func() bool
	}{
		{"stand-in", func() bool {
			q, ok := claudeStandInAccount()
			return ok && q.Account.User == "a@x.com"
		}},
		{"paused", p.OwnPaused},
	} {
		t.Run(check.name, func(t *testing.T) {
			loginsMu.Lock()
			done := make(chan bool, 1)
			go func() { done <- check.read() }()
			select {
			case ok := <-done:
				loginsMu.Unlock()
				if !ok {
					t.Fatal("did not see the saved account state")
				}
			case <-time.After(3 * time.Second):
				loginsMu.Unlock()
				<-done
				t.Fatal("catalog read took loginsMu a second time")
			}
		})
	}
}

// A slow read of login-returns.json must not extend the transaction
// protecting the live and saved logins.
func TestLoginReturnReadReleasesFileLock(t *testing.T) {
	signIn(t)
	rememberLogins(true)
	locked := loginsMu.Locked
	defer func() { loginsMu.Locked = locked }()
	entered := make(chan struct{})
	var once sync.Once
	loginsMu.Locked = func() { locked(); once.Do(func() { close(entered) }) }
	loginReturnsMu.Lock()
	done := make(chan []Login, 1)
	go func() { done <- Logins("codex") }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		loginReturnsMu.Unlock()
		<-done
		t.Fatal("account read did not start")
	}
	free := make(chan struct{})
	go func() { loginsMu.Lock(); loginsMu.Unlock(); close(free) }()
	select {
	case <-free:
		loginReturnsMu.Unlock()
		if ls := <-done; len(ls) != 1 || !ls[0].Active {
			t.Fatal("active account changed")
		}
	case <-time.After(3 * time.Second):
		loginReturnsMu.Unlock()
		<-done
		<-free
		t.Fatal("login return lookup held the login file lock")
	}
}

// A first read must participate in the same transaction as a switch.
func TestCatalogColdReadTakesLoginLock(t *testing.T) {
	signIn(t)
	rememberLogins(true)
	locked := loginsMu.Locked
	defer func() { loginsMu.Locked = locked }()
	var locks int
	loginsMu.Locked = func() { locks++; locked() }
	if ls := Logins("codex"); len(ls) != 1 || !ls[0].Active || locks != 1 {
		t.Fatalf("cold active login read took %d locks, want 1 and the active account", locks)
	}
	locks = 0
	release := Hold()
	defer release()
	claudeStandInAccount()
	p := Provider{Account: &Account{Agent: "codex", User: "me@example.com"}}
	if p.OwnPaused() || locks != 1 {
		t.Fatalf("catalog checks took %d locks, want one protected read", locks)
	}
}
