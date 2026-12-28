package esphttp

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"entmoot/pkg/entmoot"
)

// overlap is how long an operation stays open for a call that must not get in.
const overlap = 300 * time.Millisecond

// raceExecutor counts its operations and runs during inside each of them.
type raceExecutor struct {
	fakeOperationExecutor
	calls  atomic.Int32
	during func(ctx context.Context, call int32) error
}

func (e *raceExecutor) ExecuteSignRequest(ctx context.Context, _ SignRequest, _ []byte) (json.RawMessage, error) {
	call := e.calls.Add(1)
	if err := e.during(ctx, call); err != nil {
		return nil, err
	}
	return json.RawMessage(`{"call":` + strconv.Itoa(int(call)) + `}`), nil
}

// lookupStore reports every sign request lookup.
type lookupStore struct {
	StateStore
	lookups chan struct{}
}

func (s lookupStore) GetSignRequest(ctx context.Context, id string) (SignRequest, bool, error) {
	select {
	case s.lookups <- struct{}{}:
	default:
	}
	return s.StateStore.GetSignRequest(ctx, id)
}

type signRequestRace struct {
	t       *testing.T
	handler http.Handler
	store   StateStore
	lookups chan struct{}
	op      *raceExecutor
	priv    ed25519.PrivateKey
	nowMS   atomic.Int64
	nonce   int
	req     SignRequest
}

func newSignRequestRace(t *testing.T) *signRequestRace {
	t.Helper()
	gid := testGroupID(1)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := NewDeviceRegistry([]Device{{
		ID: "ios-1-device", PublicKey: pub, Groups: []entmoot.GroupID{gid}, AdminGroups: []entmoot.GroupID{gid}, ClientIDs: []string{"ios-1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLiteStateStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	f := &signRequestRace{t: t, store: store, lookups: make(chan struct{}, 16), op: &raceExecutor{}, priv: priv}
	f.nowMS.Store(time.Now().UnixMilli())
	f.handler = testMobileHandlerFull(t, gid, reg, &fakeCatalog{groups: []GroupSummary{{GroupID: gid}}},
		func() time.Time { return time.UnixMilli(f.nowMS.Load()) }, nil, lookupStore{store, f.lookups}, nil)
	f.handler.(*Handler).operations = f.op
	f.req = doSignedJSONRequest[struct {
		SignRequest SignRequest `json:"sign_request"`
	}](t, f.handler, priv, http.MethodPatch, "/v1/groups/"+gid.String(), map[string]any{"name": "ops"}, http.StatusAccepted, f.nowMS.Load(), "nonce-create").SignRequest
	return f
}

func (f *signRequestRace) call(action, idempotencyKey string) *http.Request {
	f.t.Helper()
	f.nonce++
	var body any
	if action == "complete" {
		payload, err := base64.StdEncoding.DecodeString(f.req.SigningPayload)
		if err != nil {
			f.t.Fatal(err)
		}
		body = map[string]any{
			"signature":              base64.StdEncoding.EncodeToString(ed25519.Sign(f.priv, payload)),
			"signing_payload_sha256": f.req.SigningPayloadSHA256,
		}
	}
	req := signedDeviceRequest(f.t, f.priv, http.MethodPost, "/v1/sign-requests/"+f.req.ID+"/"+action, body, f.nowMS.Load(), "nonce-"+strconv.Itoa(f.nonce))
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	return req
}

func (f *signRequestRace) serve(req *http.Request) *httptest.ResponseRecorder {
	resp := httptest.NewRecorder()
	f.handler.ServeHTTP(resp, req)
	return resp
}

// race serves second while the operation of first runs, and returns both answers.
func (f *signRequestRace) race(first, second *http.Request) (*httptest.ResponseRecorder, *httptest.ResponseRecorder) {
	answer := make(chan *httptest.ResponseRecorder, 1)
	finished := make(chan struct{})
	f.op.during = func(_ context.Context, call int32) error {
		if call > 1 {
			return nil
		}
		go func() {
			answer <- f.serve(second)
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(overlap):
		}
		return nil
	}
	return f.serve(first), <-answer
}

func (f *signRequestRace) wantStored(status, result string) {
	f.t.Helper()
	stored, ok, err := f.store.GetSignRequest(context.Background(), f.req.ID)
	if err != nil || !ok {
		f.t.Fatalf("stored request: %v, %v", ok, err)
	}
	if stored.Status != status || string(stored.OperationResult) != result {
		f.t.Errorf("stored %s with result %s, want %s with %s", stored.Status, stored.OperationResult, status, result)
	}
}

func wantAnswer(t *testing.T, name string, resp *httptest.ResponseRecorder, status int, contains string) {
	t.Helper()
	if resp.Code != status || !strings.Contains(resp.Body.String(), contains) {
		t.Errorf("%s got %d %s, want %d with %s", name, resp.Code, resp.Body, status, contains)
	}
}

// A second completion or a rejection must not get in while the operation runs:
// it would run the operation again, or overwrite its result.
func TestSignRequestEndsOnce(t *testing.T) {
	for _, second := range []string{"complete", "reject"} {
		t.Run(second, func(t *testing.T) {
			f := newSignRequestRace(t)
			first, other := f.race(f.call("complete", ""), f.call(second, ""))
			wantAnswer(t, "the first call", first, http.StatusOK, signRequestCompleted)
			wantAnswer(t, "the second call", other, http.StatusConflict, "sign_request_not_pending")
			if calls := f.op.calls.Load(); calls != 1 {
				t.Errorf("the operation ran %d times", calls)
			}
			f.wantStored(signRequestCompleted, `{"call":1}`)
		})
	}
}

// A retry that overtakes the first attempt gets the first attempt's answer.
func TestConcurrentRetryWithTheSameIdempotencyKeyIsReplayed(t *testing.T) {
	f := newSignRequestRace(t)
	first, retry := f.race(f.call("complete", "key"), f.call("complete", "key"))
	wantAnswer(t, "the first attempt", first, http.StatusOK, signRequestCompleted)
	wantAnswer(t, "the retry", retry, http.StatusOK, signRequestCompleted)
	if first.Body.String() != retry.Body.String() {
		t.Errorf("answers differ:\n%s\n%s", first.Body, retry.Body)
	}
	if calls := f.op.calls.Load(); calls != 1 {
		t.Errorf("the operation ran %d times", calls)
	}
}

// stalledWriter is a client that does not read its answer until resume closes.
type stalledWriter struct {
	*httptest.ResponseRecorder
	writing, resume chan struct{}
}

func (w stalledWriter) Write(data []byte) (int, error) {
	close(w.writing)
	<-w.resume
	return w.ResponseRecorder.Write(data)
}

// A client that stops reading its answer must not keep the next caller waiting.
func TestClientThatStopsReadingDoesNotBlockTheNextCall(t *testing.T) {
	for _, tc := range []struct {
		name, action, key string
		status            int
	}{
		{"complete", "complete", "", http.StatusConflict},
		{"complete with a key", "complete", "key", http.StatusOK},
		{"reject", "reject", "", http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSignRequestRace(t)
			f.op.during = func(context.Context, int32) error { return nil }
			first, second := f.call(tc.action, tc.key), f.call(tc.action, tc.key)
			stalled := stalledWriter{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				f.handler.ServeHTTP(stalled, first)
			}()
			<-stalled.writing
			answer := make(chan *httptest.ResponseRecorder, 1)
			go func() { answer <- f.serve(second) }()
			select {
			case resp := <-answer:
				wantAnswer(t, "the second call", resp, tc.status, "")
			case <-time.After(5 * time.Second):
				t.Error("the second call waits for the client of the first")
			}
			close(stalled.resume)
			<-finished
			wantAnswer(t, "the first call", stalled.ResponseRecorder, http.StatusOK, f.req.ID)
		})
	}
}

// A phone that loses its connection while the operation runs sends the request
// again. The operation must finish, be recorded, and not run a second time.
func TestSignRequestIsRecordedWhenTheClientHangsUp(t *testing.T) {
	f := newSignRequestRace(t)
	ctx, hangUp := context.WithCancel(context.Background())
	f.op.during = func(ctx context.Context, _ int32) error {
		hangUp()
		return ctx.Err()
	}
	f.serve(f.call("complete", "key").WithContext(ctx))
	f.wantStored(signRequestCompleted, `{"call":1}`)
	wantAnswer(t, "the retry", f.serve(f.call("complete", "key")), http.StatusOK, signRequestCompleted)
	wantAnswer(t, "a call without the key", f.serve(f.call("complete", "")), http.StatusConflict, "sign_request_not_pending")
	if calls := f.op.calls.Load(); calls != 1 {
		t.Errorf("the operation ran %d times", calls)
	}
}

// A call that waited for another one is judged by the state and the time after
// the wait, and a failed operation leaves the request open for a retry.
func TestSignRequestThatExpiresWhileACallWaits(t *testing.T) {
	f := newSignRequestRace(t)
	first, second := f.call("complete", ""), f.call("complete", "key")
	answer := make(chan *httptest.ResponseRecorder, 1)
	f.op.during = func(context.Context, int32) error {
		for len(f.lookups) > 0 {
			<-f.lookups
		}
		go func() { answer <- f.serve(second) }()
		<-f.lookups // it is past authentication, which has a time limit too
		f.nowMS.Add(time.Hour.Milliseconds())
		return errors.New("operation failed")
	}
	wantAnswer(t, "the failed call", f.serve(first), http.StatusInternalServerError, "")
	wantAnswer(t, "the call that waited", <-answer, http.StatusConflict, "sign_request_expired")
	if calls := f.op.calls.Load(); calls != 1 {
		t.Errorf("the operation ran %d times", calls)
	}
	f.wantStored(signRequestPending, "")
}

// An operation that started in time did happen, so it counts as completed.
func TestSignRequestThatExpiresDuringItsOperationIsCompleted(t *testing.T) {
	f := newSignRequestRace(t)
	f.op.during = func(context.Context, int32) error {
		f.nowMS.Add(time.Hour.Milliseconds())
		return nil
	}
	wantAnswer(t, "the call", f.serve(f.call("complete", "")), http.StatusOK, signRequestCompleted)
	f.wantStored(signRequestCompleted, `{"call":1}`)
}
