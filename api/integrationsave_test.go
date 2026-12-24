package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/staysup/agentbus/credentials"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/packages"
	"github.com/staysup/agentbus/store"
	"github.com/staysup/agentbus/testwait"
)

// ghPackage is a made-up package named gh, its service at base; mcp is more
// of its mcp form's fields.
func ghPackage(base, mcp string) string {
	return `package: gh
kind: integration
version: 1
title: GH
description: A made-up service.
spec:
  name: gh
  title: GH
  mcp:
    endpoint: ` + base + `/mcp
    tools: {get_me: tool:read}
    repository: "{owner}/{repo}"
` + mcp
}

// saveEnv is integrationEnv with no secret kept and the package gh, whose
// service is front, or the fake itself when front is nil.
func saveEnv(t *testing.T, front http.Handler, mcp string) (*env, *fakeService) {
	t.Helper()
	e, f := integrationEnv(t)
	if err := e.api.cfg.Secrets.Remove(mustSecretName(t, "integration/gh"), credentials.Write{Expect: credentials.Expect{Any: true}}); err != nil {
		t.Fatal(err)
	}
	base := f.srv.URL
	if front != nil {
		srv := httptest.NewServer(front)
		t.Cleanup(srv.Close)
		base = srv.URL
	}
	set, err := packages.Load(fstest.MapFS{"integrations/gh.yaml": {Data: []byte(ghPackage(base, mcp))}}, packages.SourceBuiltin)
	if err != nil {
		t.Fatal(err)
	}
	e.api.cfg.Packages = set
	return e, f
}

// saveSecret sets integration/gh to value with tok, whatever is kept.
func saveSecret(t *testing.T, e *env, tok, value string) SecretSaved {
	t.Helper()
	r := e.req(t, "PUT", "/api/v0/secrets/integration/gh", strings.NewReader(`{"value":"`+value+`"}`))
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("If-Match", "*")
	resp, raw := do(t, r)
	var out SecretSaved
	if resp.StatusCode != http.StatusOK || strings.Contains(raw, value) || json.Unmarshal([]byte(raw), &out) != nil {
		t.Fatalf("save: %d %s", resp.StatusCode, strings.ReplaceAll(raw, value, "[value]"))
	}
	if !out.Set || out.Version == "" || resp.Header.Get("ETag") != `"`+out.Version+`"` {
		t.Fatalf("the secret's status: %+v", out.SecretStatus)
	}
	return out
}

func listInts(t *testing.T, e *env, tok string) IntegrationList {
	t.Helper()
	code, raw := with(t, e, tok, "GET", "/api/v0/integrations", "")
	var l IntegrationList
	if code != 200 || json.Unmarshal([]byte(raw), &l) != nil || strings.Contains(raw, intMarked) {
		t.Fatalf("list: %d %s", code, raw)
	}
	return l
}

// Saving a package's secret makes its integration, ready, and the list moves
// it from packages to integrations. Saving again replaces the secret and
// keeps the integration. Another name is only a secret.
func TestSavingTheSecretMakesTheIntegration(t *testing.T) {
	e, f := saveEnv(t, nil, "")
	l := listInts(t, e, token)
	if len(l.Integrations) != 0 || len(l.Packages) != 1 {
		t.Fatalf("before: %+v", l)
	}
	if p := l.Packages[0]; p.Package != "gh" || p.Title != "GH" || p.Secret != "integration/gh" || p.Ready ||
		p.SecretSet == nil || *p.SecretSet || !strings.Contains(p.Why, "no secret integration/gh is set") {
		t.Fatalf("the package before: %+v", p)
	}
	s := saveSecret(t, e, token, intMarked)
	if i := s.Integration; i == nil || i.Name != "gh" || i.Title != "GH" || !i.Added || !i.Ready || i.Why != "" {
		t.Fatalf("the save: %+v", i)
	}
	l = listInts(t, e, token)
	if len(l.Integrations) != 1 || len(l.Packages) != 0 {
		t.Fatalf("after: %+v", l)
	}
	was := l.Integrations[0]
	if !was.Ready || was.SecretSet == nil || !*was.SecretSet || was.From == nil || was.From.Package != "gh" || was.SecretVersion != s.Version {
		t.Fatalf("the integration: %+v", was)
	}
	evs := intEvents(t, e, event.IntegrationAdded)
	if len(evs) != 1 || evs[0].Integration != "gh" || evs[0].Package == nil || evs[0].By == nil || evs[0].By.Kind != event.ByPerson {
		t.Fatalf("recorded %+v", evs)
	}
	s = saveSecret(t, e, token, intRotated)
	if i := s.Integration; i == nil || i.Added || !i.Ready {
		t.Fatalf("saved again: %+v", i)
	}
	now := listInts(t, e, token).Integrations[0]
	if !now.Added.Equal(was.Added) || now.SecretVersion != s.Version || len(intEvents(t, e, event.IntegrationAdded)) != 1 {
		t.Fatalf("saved again, the integration: %+v", now)
	}
	_, v := rpc(t, e, mcpWriteTok, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"gh_get_me","arguments":{"owner":"o","repo":"r"}}}`)
	if dig(v, "result", "isError") == true || f.toolCalls != 1 {
		t.Fatalf("a turn's call: %v", v)
	}
	// The call is in the record: who, the repository, the status, the size
	// and the secret's version, never its value.
	done := intEvents(t, e, event.IntegrationCompleted)
	if c := done[len(done)-1]; c.ToolName != "gh_get_me" || c.Repository != "o/r" || c.Status != 200 || c.IntegrationBytes == 0 ||
		c.SecretVersion != s.Version || c.By == nil || c.By.Turn != "t_1" {
		t.Fatalf("the call recorded: %+v by %+v", c, c.By)
	}
	r := e.req(t, "PUT", "/api/v0/secrets/integration/other", strings.NewReader(`{"value":"`+intMarked+`"}`))
	r.Header.Set("If-None-Match", "*")
	if resp, raw := do(t, r); resp.StatusCode != 200 || strings.Contains(raw, `"integration":`) {
		t.Fatalf("a secret of no package: %d %s", resp.StatusCode, raw)
	}
}

// A service that refuses the token, or that no answer comes from, keeps the
// secret, and the save and the list say why. Saving again, or an add with
// the secret kept, works later.
func TestSavedSecretStaysWhenTheServiceDoesNotTakeIt(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int // 0 drops the connection
		want   string
		later  func(*testing.T, *env)
	}{
		{"refused, then saved again", 401, "refused the token (401)", func(t *testing.T, e *env) {
			if i := saveSecret(t, e, token, intRotated).Integration; i == nil || !i.Added || !i.Ready {
				t.Fatalf("saved again: %+v", i)
			}
		}},
		{"not reached, then added", 0, "could not be reached", func(t *testing.T, e *env) {
			if code, raw := with(t, e, token, "POST", "/api/v0/integrations", `{"from":{"package":"gh"}}`); code != http.StatusCreated || !strings.Contains(raw, `"ready":true`) {
				t.Fatalf("added later: %d %s", code, raw)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var f *fakeService
			var refuse atomic.Bool
			refuse.Store(true)
			e, f := saveEnv(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case !refuse.Load():
					f.srv.Config.Handler.ServeHTTP(w, r)
				case c.status == 0:
					panic(http.ErrAbortHandler)
				default:
					w.WriteHeader(c.status)
				}
			}), "")
			s := saveSecret(t, e, token, intMarked)
			if i := s.Integration; i == nil || i.Added || i.Ready || !strings.Contains(i.Why, c.want) {
				t.Fatalf("the save: %+v", i)
			}
			if st, err := e.api.cfg.Secrets.Status(mustSecretName(t, "integration/gh")); err != nil || !st.Set || st.Version != s.Version {
				t.Fatalf("the secret: %+v %v", st, err)
			}
			l := listInts(t, e, token)
			if len(l.Integrations) != 0 || len(l.Packages) != 1 || l.Packages[0].Ready || !*l.Packages[0].SecretSet || !strings.Contains(l.Packages[0].Why, c.want) {
				t.Fatalf("the list: %+v", l)
			}
			// A Copy turn is not told whether a secret is set.
			if p := listInts(t, e, mcpWriteTok).Packages[0]; p.SecretSet != nil || p.Why != "it is not added" {
				t.Fatalf("a Copy turn reads: %+v", p)
			}
			refuse.Store(false)
			c.later(t, e)
			if l := listInts(t, e, token); len(l.Integrations) != 1 || !l.Integrations[0].Ready || len(l.Packages) != 0 {
				t.Fatalf("later: %+v", l)
			}
		})
	}
}

// An integration kept says when its service stops taking its token, from the
// record, and that it is ready again once a call is taken.
func TestIntegrationReadyFollowsTheRecord(t *testing.T) {
	var f *fakeService
	var refuse atomic.Bool
	e, f := saveEnv(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refuse.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.srv.Config.Handler.ServeHTTP(w, r)
	}), "")
	saveSecret(t, e, token, intMarked)
	call := func() {
		t.Helper()
		rpc(t, e, mcpWriteTok, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"gh_get_me","arguments":{}}}`)
	}
	refuse.Store(true)
	call()
	if i := listInts(t, e, token).Integrations[0]; i.Ready || !strings.Contains(i.Why, "refused the token (401)") {
		t.Fatalf("after a refused call: %+v", i.IntegrationState)
	}
	// Another secret the service refuses: kept, bound, and not ready.
	if i := saveSecret(t, e, token, intRotated).Integration; i == nil || i.Added || i.Ready || !strings.Contains(i.Why, "refused the token (401)") {
		t.Fatalf("another secret refused: %+v", i)
	}
	refuse.Store(false)
	call()
	if i := listInts(t, e, token).Integrations[0]; !i.Ready || i.Why != "" {
		t.Fatalf("after a call the service took: %+v", i.IntegrationState)
	}
	// Its secret removed: not ready, in the store's words.
	if err := e.api.cfg.Secrets.Remove(mustSecretName(t, "integration/gh"), credentials.Write{Expect: credentials.Expect{Any: true}}); err != nil {
		t.Fatal(err)
	}
	if i := listInts(t, e, token).Integrations[0]; i.Ready || *i.SecretSet || !strings.Contains(i.Why, "no secret integration/gh is set") {
		t.Fatalf("with no secret: %+v", i.IntegrationState)
	}
}

// Two saves at once make one integration, bound to the secret kept. Each
// one's read of the service is held until both secrets are set.
func TestTwoSavesMakeOneIntegration(t *testing.T) {
	var f *fakeService
	arrived, release := make(chan struct{}, 2), make(chan struct{})
	e, f := saveEnv(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		default:
			arrived <- struct{}{}
			<-release
		}
		f.srv.Config.Handler.ServeHTTP(w, r)
	}), "")
	saved := make([]SecretSaved, 2)
	var wg sync.WaitGroup
	for i, value := range []string{intMarked, intRotated} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := e.req(t, "PUT", "/api/v0/secrets/integration/gh", strings.NewReader(`{"value":"`+value+`"}`))
			r.Header.Set("If-Match", "*")
			resp, err := http.DefaultClient.Do(r)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&saved[i]) != nil {
				t.Errorf("save %d: %d", i, resp.StatusCode)
			}
		}()
		testwait.Recv(t, "the save's read of the service", arrived)
	}
	close(release)
	wg.Wait()
	l := listInts(t, e, token)
	if len(l.Integrations) != 1 || !l.Integrations[0].Ready || len(intEvents(t, e, event.IntegrationAdded)) != 1 {
		t.Fatalf("kept: %+v", l)
	}
	added := 0
	for _, s := range saved {
		if s.Integration == nil {
			t.Fatalf("a save says nothing of the integration: %+v", s)
		}
		if s.Integration.Added {
			added++
			if s.Version != l.Integrations[0].SecretVersion {
				t.Error("the integration is bound to the secret that was replaced")
			}
		}
	}
	if added != 1 {
		t.Errorf("%d saves say they added it", added)
	}
}

// A save takes its own secret only: one that finds another in its place, a
// turn's perhaps, sends it nowhere and adds nothing.
func TestASaveTakesItsOwnSecretOnly(t *testing.T) {
	e, f := saveEnv(t, nil, "")
	first := saveSecret(t, e, intDirectTok, intMarked).Version
	saveSecret(t, e, intDirectTok, intRotated)
	r := e.req(t, "PUT", "/api/v0/secrets/integration/gh", nil)
	p, _ := e.api.cfg.Packages.Get(packages.KindIntegration, "gh")
	rec, err := e.api.recordFrom(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.api.makeIntegration(r, rec, first); !errors.Is(err, errSecretMoved) || f.requests != 0 {
		t.Fatalf("a save whose secret was replaced: %v, %d requests", err, f.requests)
	}
}

// A secret replaced once the service has answered with its tools, so the edge
// has no more calls to refuse, is still found as the integration is kept:
// none is kept bound to a secret that is gone.
func TestASecretReplacedAtTheLastMomentAddsNothing(t *testing.T) {
	var e *env
	var f *fakeService
	e, f = saveEnv(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), `"tools/list"`) {
			setIntSecret(t, e)
		}
		r.Body = io.NopCloser(bytes.NewReader(b))
		f.srv.Config.Handler.ServeHTTP(w, r)
	}), "")
	i := saveSecret(t, e, token, intRotated).Integration
	if i == nil || i.Added || i.Ready || !strings.Contains(i.Why, "was set again or removed while it was being added") {
		t.Fatalf("the save: %+v", i)
	}
	if l := listInts(t, e, token); len(l.Integrations) != 0 {
		t.Fatalf("kept: %+v", l)
	}
}

// Only a person adds an integration: a Direct turn's save, or a turn's key's,
// keeps the secret, as before, and sends it nowhere.
func TestATurnsSaveMakesNoIntegration(t *testing.T) {
	e, f := saveEnv(t, nil, "")
	for _, tok := range []string{intDirectTok, makeKeyAs(t, e, intDirectTok, "made by a turn").Key} {
		i := saveSecret(t, e, tok, intMarked).Integration
		if i == nil || i.Added || i.Ready || i.Why != integrationTurnRefused {
			t.Fatalf("a turn's save: %+v", i)
		}
	}
	if f.requests != 0 || len(listInts(t, e, token).Integrations) != 0 {
		t.Fatalf("a turn's save reached the service %d times, or added it", f.requests)
	}
}

// pastLimit is a context whose time is up once passed is closed: a test's
// hand in place of the machine's clock.
type pastLimit struct {
	context.Context
	passed chan struct{}
}

func (p pastLimit) Done() <-chan struct{} { return p.passed }
func (p pastLimit) Err() error {
	select {
	case <-p.passed:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// A service that takes the connection and never answers holds neither a
// save nor an add once the limit has passed: the secret stays, and why says
// so. It may stop at the first request or a later one.
func TestAServiceThatNeverAnswersHoldsNoSave(t *testing.T) {
	for _, stopsAt := range []string{"initialize", "tools/list"} {
		t.Run(stopsAt, func(t *testing.T) {
			var f *fakeService
			arrived, quit := make(chan struct{}, 8), make(chan struct{})
			e, f := saveEnv(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				if strings.Contains(string(b), `"method":"`+stopsAt+`"`) {
					arrived <- struct{}{}
					<-quit
					return
				}
				w.Header().Set("Mcp-Session-Id", "s1")
				r.Body = io.NopCloser(bytes.NewReader(b))
				f.srv.Config.Handler.ServeHTTP(w, r)
			}), "")
			t.Cleanup(func() { close(quit) }) // before the service closes
			limits := make(chan chan struct{}, 2)
			e.api.limit = func(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
				if d != outsideLimit {
					t.Errorf("the limit is %s", d)
				}
				p := pastLimit{ctx, make(chan struct{})}
				limits <- p.passed
				return p, func() {}
			}
			ask := func(method, path, body string) string {
				t.Helper()
				done := make(chan string, 1)
				go func() {
					r := e.req(t, method, path, strings.NewReader(body))
					if method == "PUT" {
						r.Header.Set("If-Match", "*")
					}
					resp, err := http.DefaultClient.Do(r)
					if err != nil {
						done <- err.Error()
						return
					}
					defer resp.Body.Close()
					b, _ := io.ReadAll(resp.Body)
					done <- strconv.Itoa(resp.StatusCode) + " " + string(b)
				}()
				passed := testwait.Recv(t, "the read's limit", limits)
				testwait.Recv(t, "the request the service holds", arrived)
				close(passed)
				return testwait.Recv(t, "the reply once the limit has passed", done)
			}
			const words = "the integration's service did not answer in time"
			raw := ask("PUT", "/api/v0/secrets/integration/gh", `{"value":"`+intMarked+`"}`)
			if !strings.HasPrefix(raw, "200 ") || !strings.Contains(raw, words) || !strings.Contains(raw, `"added":false,"ready":false`) {
				t.Fatalf("the save: %s", raw)
			}
			if st, err := e.api.cfg.Secrets.Status(mustSecretName(t, "integration/gh")); err != nil || !st.Set {
				t.Fatalf("the secret: %+v %v", st, err)
			}
			if raw := ask("POST", "/api/v0/integrations", `{"from":{"package":"gh"}}`); !strings.HasPrefix(raw, "502 ") || !strings.Contains(raw, "nothing was added: "+words) {
				t.Fatalf("the add: %s", raw)
			}
			if l := listInts(t, e, token); len(l.Integrations) != 0 || l.Packages[0].Why != words {
				t.Fatalf("the list: %+v", l)
			}
		})
	}
}

// A turn's own calls get no limit: outside is asked for none.
func TestATurnsCallHasNoLimit(t *testing.T) {
	e, f := saveEnv(t, nil, "")
	saveSecret(t, e, token, intMarked)
	e.api.limit = func(ctx context.Context, _ time.Duration) (context.Context, context.CancelFunc) {
		t.Error("a turn's call was given a limit")
		return ctx, func() {}
	}
	rpc(t, e, mcpWriteTok, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"gh_get_me","arguments":{}}}`)
	if f.toolCalls != 1 {
		t.Fatalf("%d calls", f.toolCalls)
	}
}

// A package whose server takes no credential is added with no secret, and
// nothing goes with its calls.
func TestAPackageThatNeedsNoSecret(t *testing.T) {
	var f *fakeService
	var auths atomic.Int64
	e, f := saveEnv(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			auths.Add(1)
		}
		f.srv.Config.Handler.ServeHTTP(w, r)
	}), "    auth: none\n")
	if p := listInts(t, e, token).Packages[0]; p.Secret != "" || p.SecretSet != nil {
		t.Fatalf("the package: %+v", p)
	}
	code, raw := with(t, e, token, "POST", "/api/v0/integrations", `{"from":{"package":"gh"}}`)
	if code != http.StatusCreated || !strings.Contains(raw, `"ready":true`) {
		t.Fatalf("add: %d %s", code, raw)
	}
	_, v := rpc(t, e, mcpWriteTok, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"gh_get_me","arguments":{}}}`)
	if dig(v, "result", "isError") == true || f.toolCalls != 1 || auths.Load() != 0 {
		t.Fatalf("a call: %v, %d credentials", v, auths.Load())
	}
}

// The token a save sends is in no event of the record.
func TestSavedTokenIsInNoEvent(t *testing.T) {
	e, _ := saveEnv(t, nil, "")
	saveSecret(t, e, token, intMarked)
	recs, _, err := e.store.Page(0, store.Filter{}, 1000, store.PageBytes)
	if err != nil || len(recs) == 0 {
		t.Fatal("no record", err)
	}
	for _, r := range recs {
		if strings.Contains(string(r.Data), intMarked) {
			t.Fatalf("a %s holds the token", r.Kind)
		}
	}
}
