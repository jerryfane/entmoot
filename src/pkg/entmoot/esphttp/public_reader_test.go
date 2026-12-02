package esphttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/mailbox/mailboxtest"
	"entmoot/pkg/entmoot/store/storetest"
)

type fakePublicReaderRoster struct {
	founders     map[entmoot.GroupID]entmoot.NodeInfo
	founderErr   map[entmoot.GroupID]error
	founderCalls map[entmoot.GroupID]int
}

func (r *fakePublicReaderRoster) ActiveMember(context.Context, entmoot.GroupID, entmoot.MemberID) (entmoot.NodeInfo, bool, error) {
	return entmoot.NodeInfo{}, false, nil
}

func (r *fakePublicReaderRoster) GroupFounder(_ context.Context, groupID entmoot.GroupID) (entmoot.NodeInfo, bool, error) {
	if r.founderCalls != nil {
		r.founderCalls[groupID]++
	}
	if err, ok := r.founderErr[groupID]; ok {
		return entmoot.NodeInfo{}, false, err
	}
	info, ok := r.founders[groupID]
	return info, ok, nil
}

func nodeInfoForIdentity(t *testing.T, id *keystore.Identity) entmoot.NodeInfo {
	t.Helper()
	memberID, err := entmoot.MemberIDFromPublicKey(id.PublicKey)
	if err != nil {
		t.Fatalf("MemberIDFromPublicKey: %v", err)
	}
	peerID, err := entmoot.PeerIDFromPublicKey(id.PublicKey)
	if err != nil {
		t.Fatalf("PeerIDFromPublicKey: %v", err)
	}
	return entmoot.NodeInfo{
		MemberID:      &memberID,
		PeerID:        peerID,
		EntmootPubKey: append([]byte(nil), id.PublicKey...),
	}
}

type publicReaderFixture struct {
	handler       *Handler
	state         *MemoryStateStore
	roster        *fakePublicReaderRoster
	founderID     *keystore.Identity
	privFounderID *keystore.Identity
	pubGID        entmoot.GroupID
	privGID       entmoot.GroupID
	unknownGID    entmoot.GroupID
	pubMsgID      entmoot.MessageID
	privMsgID     entmoot.MessageID
	now           time.Time
}

func newPublicReaderFixture(t *testing.T, authMode AuthMode, opToken, pubToken string) *publicReaderFixture {
	t.Helper()
	pubGID := testGroupID(201)
	privGID := testGroupID(202)
	unknownGID := testGroupID(203)

	msgStore := storetest.New(t)
	pubMsg := testMessage(pubGID, 1_000, "mars public message")
	pubMsg.Topics = []string{"ops"}
	pubMsg.ID = canonical.MessageID(pubMsg)
	privMsg := testMessage(privGID, 1_000, "mars private secret")
	privMsg.Topics = []string{"secret"}
	privMsg.ID = canonical.MessageID(privMsg)
	for _, msg := range []entmoot.Message{pubMsg, privMsg} {
		if _, err := msgStore.Put(context.Background(), msg.GroupID, msg); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	svc := mailboxtest.New(t, msgStore, nil)
	state := NewMemoryStateStore()
	now := time.UnixMilli(2_000)

	founderID := mustPublicMootIdentity(t)
	privFounderID := mustPublicMootIdentity(t)
	roster := &fakePublicReaderRoster{
		founders: map[entmoot.GroupID]entmoot.NodeInfo{
			pubGID:  nodeInfoForIdentity(t, founderID),
			privGID: nodeInfoForIdentity(t, privFounderID),
		},
		founderErr:   map[entmoot.GroupID]error{},
		founderCalls: map[entmoot.GroupID]int{},
	}

	f := &publicReaderFixture{
		state:         state,
		roster:        roster,
		founderID:     founderID,
		privFounderID: privFounderID,
		pubGID:        pubGID,
		privGID:       privGID,
		unknownGID:    unknownGID,
		pubMsgID:      pubMsg.ID,
		privMsgID:     privMsg.ID,
		now:           now,
	}

	catalog := &fakeCatalog{
		groups: []GroupSummary{
			{GroupID: pubGID, Name: "Public Moot"},
			{GroupID: privGID, Name: "Private Moot"},
		},
		members: []MemberSummary{
			{MemberID: entmoot.MemberID{1}, DisplayName: "Alice"},
		},
	}

	var devices *DeviceRegistry
	if authMode == AuthModeDevice || authMode == AuthModeDual {
		var err error
		devices, err = NewDeviceRegistry(nil)
		if err != nil {
			t.Fatalf("NewDeviceRegistry: %v", err)
		}
	}

	handler, err := NewHandler(Config{
		Token:             opToken,
		PublicReaderToken: pubToken,
		AuthMode:          authMode,
		Devices:           devices,
		Service:           svc,
		State:             state,
		Groups:            catalog,
		MemberRoster:      roster,
		Clock:             func() time.Time { return f.now },
		GroupExists: func(_ context.Context, gid entmoot.GroupID) (bool, error) {
			return gid == pubGID || gid == privGID, nil
		},
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	f.handler = handler

	desc := mustPublicMootDescriptor(t, pubGID, f.founderID, 1_000)
	if _, _, err := state.UpsertPublicMoot(context.Background(), PublicMootRecord{Descriptor: desc}, f.now.UnixMilli()); err != nil {
		t.Fatalf("UpsertPublicMoot: %v", err)
	}
	return f
}

func doBearerRequest(handler http.Handler, token, method, path string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	return resp
}

func TestPublicReaderReadsPublishedGroupAndFiltersGroupList(t *testing.T) {
	const opToken = "operator-secret"
	const pubToken = "public-reader-secret"
	f := newPublicReaderFixture(t, AuthModeBearer, opToken, pubToken)

	pubPath := "/v1/groups/" + url.PathEscape(f.pubGID.String())
	privPath := "/v1/groups/" + url.PathEscape(f.privGID.String())
	unkPath := "/v1/groups/" + url.PathEscape(f.unknownGID.String())

	// 1. Allowed GET routes succeed for published group and public directory.
	allowedCases := []struct {
		name string
		path string
	}{
		{"capabilities", "/v1/capabilities"},
		{"public-moots list", "/v1/public-moots"},
		{"public-moots get", "/v1/public-moots/" + url.PathEscape(f.pubGID.String())},
		{"groups list", "/v1/groups"},
		{"groups list include_hidden ignored", "/v1/groups?include_hidden=true"},
		{"published members", pubPath + "/members"},
		{"published history", pubPath + "/history?client_id=web-entmoot-explorer"},
		{"published topics", pubPath + "/topics?client_id=web-entmoot-explorer"},
		{"published search", pubPath + "/search?client_id=web-entmoot-explorer&q=mars"},
		{"published message-context", pubPath + "/message-context?client_id=web-entmoot-explorer&message_id=" + url.QueryEscape(f.pubMsgID.String())},
	}
	for _, tc := range allowedCases {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			resp := doBearerRequest(f.handler, pubToken, http.MethodGet, tc.path, nil)
			if resp.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200\nbody=%s", tc.path, resp.Code, resp.Body.String())
			}
		})
	}

	// Verify GET /v1/groups returns ONLY the published group (never the private group).
	resp := doBearerRequest(f.handler, pubToken, http.MethodGet, "/v1/groups", nil)
	var listResp struct {
		Groups []GroupSummary `json:"groups"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("unmarshal /v1/groups: %v", err)
	}
	if len(listResp.Groups) != 1 || listResp.Groups[0].GroupID != f.pubGID {
		t.Fatalf("public reader /v1/groups = %+v, want only %s", listResp.Groups, f.pubGID)
	}

	// 2. Private and unknown group IDs return identical 404 group_not_found on every allowlisted group read route.
	groupSubroutes := []string{
		"/members",
		"/history?client_id=web-entmoot-explorer",
		"/topics?client_id=web-entmoot-explorer",
		"/search?client_id=web-entmoot-explorer&q=mars",
		"/message-context?client_id=web-entmoot-explorer&message_id=" + url.QueryEscape(f.privMsgID.String()),
	}
	for _, sub := range groupSubroutes {
		for _, target := range []struct {
			label string
			base  string
		}{
			{"private", privPath},
			{"unknown", unkPath},
		} {
			t.Run("deny_"+target.label+"_"+strings.Split(sub, "?")[0], func(t *testing.T) {
				r := doBearerRequest(f.handler, pubToken, http.MethodGet, target.base+sub, nil)
				if r.Code != http.StatusNotFound {
					t.Fatalf("GET %s status = %d, want 404\nbody=%s", target.base+sub, r.Code, r.Body.String())
				}
				var errEnv struct {
					Error struct {
						Code string `json:"code"`
					} `json:"error"`
				}
				if err := json.Unmarshal(r.Body.Bytes(), &errEnv); err != nil {
					t.Fatalf("unmarshal error: %v", err)
				}
				if errEnv.Error.Code != "group_not_found" {
					t.Fatalf("error code = %q, want group_not_found", errEnv.Error.Code)
				}
			})
		}
	}

	// 3. All non-GET methods and all non-allowlisted routes return 403 public_reader_forbidden.
	validDescBody, _ := json.Marshal(mustPublicMootDescriptor(t, testGroupID(209), nil, 1_500))
	forbiddenCases := []struct {
		name   string
		method string
		path   string
		body   []byte
	}{
		{"mailbox pull", http.MethodGet, "/v1/mailbox/pull?group_id=" + url.QueryEscape(f.pubGID.String()) + "&client_id=web", nil},
		{"mailbox ack", http.MethodPost, "/v1/mailbox/ack", []byte(`{}`)},
		{"mailbox cursor", http.MethodGet, "/v1/mailbox/cursor?group_id=" + url.QueryEscape(f.pubGID.String()) + "&client_id=web", nil},
		{"publish message", http.MethodPost, "/v1/messages", []byte(`{}`)},
		{"group publish message", http.MethodPost, pubPath + "/messages", []byte(`{}`)},
		{"group get single", http.MethodGet, pubPath, nil},
		{"group patch", http.MethodPatch, pubPath, []byte(`{}`)},
		{"group create", http.MethodPost, "/v1/groups", []byte(`{}`)},
		{"group policy get", http.MethodGet, pubPath + "/policy", nil},
		{"group policy put", http.MethodPut, pubPath + "/policy", []byte(`{}`)},
		{"group policy delete", http.MethodDelete, pubPath + "/policy", nil},
		{"group diagnostics", http.MethodGet, pubPath + "/diagnostics", nil},
		{"group open-invites list", http.MethodGet, pubPath + "/open-invites", nil},
		{"group open-invites create", http.MethodPost, pubPath + "/open-invites", []byte(`{}`)},
		{"group invites create", http.MethodPost, pubPath + "/invites", []byte(`{}`)},
		{"group messages get", http.MethodGet, pubPath + "/messages?client_id=web", nil},
		{"group mailbox get", http.MethodGet, pubPath + "/mailbox?client_id=web", nil},
		{"group public-moot publish", http.MethodPost, pubPath + "/public-moot/publish", []byte(`{}`)},
		{"post public-moots", http.MethodPost, "/v1/public-moots", validDescBody},
		{"patch public-moot index-status", http.MethodPatch, "/v1/public-moots/" + url.PathEscape(f.pubGID.String()) + "/index-status", []byte(`{"status":"delisted"}`)},
		{"open-invite redeem", http.MethodPost, "/v1/open-invites/tok/redeem", []byte(`{}`)},
		{"observers get", http.MethodGet, "/v1/observers", nil},
		{"observers post", http.MethodPost, "/v1/observers", []byte(`{}`)},
		{"member connect", http.MethodPost, MemberConnectPath, []byte(`{}`)},
		{"status", http.MethodGet, "/v1/status", nil},
		{"session", http.MethodGet, "/v1/session", nil},
		{"devices current", http.MethodGet, "/v1/devices/current", nil},
		{"sign-requests", http.MethodGet, "/v1/sign-requests", nil},
		{"unlisted v1 route", http.MethodGet, "/v1/unlisted", nil},
		{"unlisted group subroute", http.MethodGet, pubPath + "/unlisted", nil},
		{"healthz with reader token", http.MethodGet, "/healthz", nil},
		{"non-v1 path with reader token", http.MethodGet, "/metrics", nil},
		{"HEAD on allowlisted route", http.MethodHead, "/v1/groups", nil},
		{"OPTIONS on allowlisted route", http.MethodOptions, "/v1/capabilities", nil},
		{"DELETE on allowlisted route", http.MethodDelete, pubPath + "/members", nil},
	}
	for _, tc := range forbiddenCases {
		t.Run("forbid_"+tc.name, func(t *testing.T) {
			r := doBearerRequest(f.handler, pubToken, tc.method, tc.path, tc.body)
			if r.Code != http.StatusForbidden {
				t.Fatalf("%s %s status = %d, want 403\nbody=%s", tc.method, tc.path, r.Code, r.Body.String())
			}
		})
	}
	// Unauthenticated /healthz probes still succeed.
	if r := doBearerRequest(f.handler, "", http.MethodGet, "/healthz", nil); r.Code != http.StatusOK {
		t.Fatalf("unauthenticated GET /healthz status = %d, want 200", r.Code)
	}
}

func TestPublicReaderUnpublishAndExpiryRevokeImmediately(t *testing.T) {
	const opToken = "operator-secret"
	const pubToken = "public-reader-secret"
	f := newPublicReaderFixture(t, AuthModeBearer, opToken, pubToken)

	pubPath := "/v1/groups/" + url.PathEscape(f.pubGID.String())
	if r := doBearerRequest(f.handler, pubToken, http.MethodGet, pubPath+"/history?client_id=web", nil); r.Code != http.StatusOK {
		t.Fatalf("before delist: status = %d, want 200", r.Code)
	}

	// Operator delists the group.
	delist := doBearerRequest(
		f.handler,
		opToken,
		http.MethodPatch,
		"/v1/public-moots/"+url.PathEscape(f.pubGID.String())+"/index-status",
		[]byte(`{"status":"delisted"}`),
	)
	if delist.Code != http.StatusOK {
		t.Fatalf("delist status = %d, want 200\nbody=%s", delist.Code, delist.Body.String())
	}

	// Public reader immediately loses access on every group read route and /v1/groups.
	for _, sub := range []string{
		"/members",
		"/history?client_id=web",
		"/topics?client_id=web",
		"/search?client_id=web&q=mars",
		"/message-context?client_id=web&message_id=" + url.QueryEscape(f.pubMsgID.String()),
	} {
		r := doBearerRequest(f.handler, pubToken, http.MethodGet, pubPath+sub, nil)
		if r.Code != http.StatusNotFound {
			t.Fatalf("after delist GET %s status = %d, want 404\nbody=%s", pubPath+sub, r.Code, r.Body.String())
		}
	}
	listResp := doBearerRequest(f.handler, pubToken, http.MethodGet, "/v1/groups", nil)
	if listResp.Code != http.StatusOK {
		t.Fatalf("after delist /v1/groups status = %d, want 200", listResp.Code)
	}
	var groups struct {
		Groups []GroupSummary `json:"groups"`
	}
	if err := json.Unmarshal(listResp.Body.Bytes(), &groups); err != nil {
		t.Fatalf("unmarshal /v1/groups: %v", err)
	}
	if len(groups.Groups) != 0 {
		t.Fatalf("after delist /v1/groups = %+v, want empty", groups.Groups)
	}

	// Re-publish with an expiration timestamp and verify expiry revokes immediately.
	expDesc := mustPublicMootDescriptorWithExpires(t, f.pubGID, f.founderID, 2_500, 3_000)
	if _, _, err := f.state.UpsertPublicMoot(context.Background(), PublicMootRecord{Descriptor: expDesc, Status: PublicMootStatusListed}, f.now.UnixMilli()); err != nil {
		t.Fatalf("UpsertPublicMoot expiring: %v", err)
	}
	if _, _, err := f.state.UpdatePublicMootIndexStatus(context.Background(), f.pubGID, PublicMootStatusListed, f.now.UnixMilli()); err != nil {
		t.Fatalf("relist: %v", err)
	}
	if r := doBearerRequest(f.handler, pubToken, http.MethodGet, pubPath+"/history?client_id=web", nil); r.Code != http.StatusOK {
		t.Fatalf("before expiry status = %d, want 200", r.Code)
	}
	f.now = time.UnixMilli(3_000)
	if r := doBearerRequest(f.handler, pubToken, http.MethodGet, pubPath+"/history?client_id=web", nil); r.Code != http.StatusNotFound {
		t.Fatalf("after expiry status = %d, want 404", r.Code)
	}
}

func TestPublicReaderUnconfiguredOperatorAndAuthModes(t *testing.T) {
	// 1. Unconfigured: public-reader token is rejected with 401; operator unchanged.
	fOff := newPublicReaderFixture(t, AuthModeBearer, "operator-secret", "")
	if r := doBearerRequest(fOff.handler, "public-reader-secret", http.MethodGet, "/v1/groups", nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("unconfigured public reader /v1/groups status = %d, want 401", r.Code)
	}
	opList := doBearerRequest(fOff.handler, "operator-secret", http.MethodGet, "/v1/groups", nil)
	if opList.Code != http.StatusOK {
		t.Fatalf("operator /v1/groups status = %d, want 200", opList.Code)
	}
	var groups struct {
		Groups []GroupSummary `json:"groups"`
	}
	if err := json.Unmarshal(opList.Body.Bytes(), &groups); err != nil {
		t.Fatalf("unmarshal operator /v1/groups: %v", err)
	}
	if len(groups.Groups) != 2 {
		t.Fatalf("operator /v1/groups len = %d, want 2 (both public and private)", len(groups.Groups))
	}

	// 2. Token equal to operator token is rejected at startup in bearer and dual modes.
	svc := mailboxtest.New(t, storetest.New(t), nil)
	roster := &fakePublicReaderRoster{}
	for _, mode := range []AuthMode{AuthModeBearer, AuthModeDual} {
		var devices *DeviceRegistry
		if mode == AuthModeDual {
			var err error
			devices, err = NewDeviceRegistry(nil)
			if err != nil {
				t.Fatalf("NewDeviceRegistry: %v", err)
			}
		}
		if _, err := NewHandler(Config{
			Token:             "shared-secret",
			PublicReaderToken: "shared-secret",
			AuthMode:          mode,
			Devices:           devices,
			Service:           svc,
			MemberRoster:      roster,
		}); err == nil {
			t.Fatalf("NewHandler(%s) succeeded when PublicReaderToken == Token", mode)
		}
	}

	// 3. Works in device auth mode too (operator bearer disabled, public reader still scoped).
	fDev := newPublicReaderFixture(t, AuthModeDevice, "", "public-reader-secret")
	pubHist := "/v1/groups/" + url.PathEscape(fDev.pubGID.String()) + "/history?client_id=web"
	if r := doBearerRequest(fDev.handler, "public-reader-secret", http.MethodGet, pubHist, nil); r.Code != http.StatusOK {
		t.Fatalf("device-mode public reader history status = %d, want 200\nbody=%s", r.Code, r.Body.String())
	}
	if r := doBearerRequest(fDev.handler, "public-reader-secret", http.MethodGet, "/v1/status", nil); r.Code != http.StatusForbidden {
		t.Fatalf("device-mode public reader /v1/status status = %d, want 403", r.Code)
	}
}

func TestPublicReaderSeededRouteMatrixFuzz(t *testing.T) {
	const opToken = "operator-secret"
	const pubToken = "public-reader-secret"
	f := newPublicReaderFixture(t, AuthModeBearer, opToken, pubToken)

	pubID := url.PathEscape(f.pubGID.String())
	privID := url.PathEscape(f.privGID.String())
	unkID := url.PathEscape(f.unknownGID.String())
	pubMsgQ := url.QueryEscape(f.pubMsgID.String())
	privMsgQ := url.QueryEscape(f.privMsgID.String())

	methods := []string{
		http.MethodGet,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodHead,
		http.MethodOptions,
	}
	paths := []string{
		"/v1/capabilities",
		"/v1/public-moots",
		"/v1/public-moots/" + pubID,
		"/v1/public-moots/" + privID,
		"/v1/public-moots/" + pubID + "/index-status",
		"/v1/groups",
		"/v1/groups?include_hidden=true",
		"/v1/groups/" + pubID,
		"/v1/groups/" + privID,
		"/v1/groups/" + pubID + "/members",
		"/v1/groups/" + privID + "/members",
		"/v1/groups/" + unkID + "/members",
		"/v1/groups/" + pubID + "/history?client_id=web",
		"/v1/groups/" + privID + "/history?client_id=web",
		"/v1/groups/" + unkID + "/history?client_id=web",
		"/v1/groups/" + pubID + "/topics?client_id=web",
		"/v1/groups/" + privID + "/topics?client_id=web",
		"/v1/groups/" + pubID + "/search?client_id=web&q=mars",
		"/v1/groups/" + privID + "/search?client_id=web&q=mars",
		"/v1/groups/" + pubID + "/message-context?client_id=web&message_id=" + pubMsgQ,
		"/v1/groups/" + privID + "/message-context?client_id=web&message_id=" + privMsgQ,
		"/v1/groups/" + pubID + "/messages?client_id=web",
		"/v1/groups/" + pubID + "/mailbox?client_id=web",
		"/v1/groups/" + pubID + "/policy",
		"/v1/groups/" + pubID + "/diagnostics",
		"/v1/groups/" + pubID + "/open-invites",
		"/v1/groups/" + pubID + "/invites",
		"/v1/groups/" + pubID + "/public-moot/publish",
		"/v1/groups/" + pubID + "/members/extra",
		"/v1/groups/" + pubID + "/history/extra",
		"/v1/mailbox/pull?group_id=" + pubID + "&client_id=web",
		"/v1/mailbox/ack",
		"/v1/mailbox/cursor?group_id=" + pubID + "&client_id=web",
		"/v1/messages",
		"/v1/session",
		"/v1/status",
		"/v1/observers",
		"/v1/devices/current",
		"/v1/devices/current/push-token",
		"/v1/devices/connect",
		"/v1/sign-requests",
		"/v1/invites/accept",
		"/v1/open-invites/accept",
		"/v1/open-invites/tok/redeem",
		"/v1/notifications/preferences",
		"/v1/notifications/test",
		"/v1/unlisted",
		"/v1/groups/..%2Fstatus",
		"/healthz",
		"/non-v1",
	}

	isExpectedAllowed2xx := func(method, rawPath string) bool {
		if method != http.MethodGet {
			return false
		}
		pathOnly, _, _ := strings.Cut(rawPath, "?")
		switch pathOnly {
		case "/v1/capabilities", "/v1/public-moots", "/v1/public-moots/" + pubID, "/v1/groups":
			return true
		case "/v1/groups/" + pubID + "/members",
			"/v1/groups/" + pubID + "/history",
			"/v1/groups/" + pubID + "/topics",
			"/v1/groups/" + pubID + "/search",
			"/v1/groups/" + pubID + "/message-context":
			return true
		default:
			return false
		}
	}

	validDescBody, _ := json.Marshal(mustPublicMootDescriptor(t, testGroupID(210), nil, 1_500))
	rng := rand.New(rand.NewSource(20261129))
	for i := 0; i < 300; i++ {
		method := methods[rng.Intn(len(methods))]
		path := paths[rng.Intn(len(paths))]
		var body []byte
		if method != http.MethodGet && method != http.MethodHead {
			if path == "/v1/public-moots" {
				body = validDescBody
			} else {
				body = []byte(`{}`)
			}
		}
		resp := doBearerRequest(f.handler, pubToken, method, path, body)
		is2xx := resp.Code >= 200 && resp.Code < 300
		if is2xx && !isExpectedAllowed2xx(method, path) {
			t.Fatalf("iter %d: public reader got unexpected 2xx (%d) for %s %s\nbody=%s", i, resp.Code, method, path, resp.Body.String())
		}
	}
}

func TestPublicReaderRequiresFounderSignedListing(t *testing.T) {
	const opToken = "operator-secret"
	const pubToken = "public-reader-secret"
	f := newPublicReaderFixture(t, AuthModeBearer, opToken, pubToken)

	// Unauthenticated attacker submits a self-signed directory listing for the
	// locally joined private group using a non-founder key. The public directory
	// accepts it, but the public reader must reject it because it is not signed
	// by the local roster founder.
	attackerID := mustPublicMootIdentity(t)
	spoofDesc := mustPublicMootDescriptor(t, f.privGID, attackerID, 1_500)
	spoofBody, err := json.Marshal(spoofDesc)
	if err != nil {
		t.Fatalf("marshal spoof descriptor: %v", err)
	}
	postResp := doBearerRequest(f.handler, "", http.MethodPost, "/v1/public-moots", spoofBody)
	if postResp.Code != http.StatusAccepted {
		t.Fatalf("POST /v1/public-moots spoof status = %d, want 202\nbody=%s", postResp.Code, postResp.Body.String())
	}

	// GET /v1/groups lists ONLY the founder-signed public group, never the
	// non-founder-listed private group.
	listResp := doBearerRequest(f.handler, pubToken, http.MethodGet, "/v1/groups", nil)
	if listResp.Code != http.StatusOK {
		t.Fatalf("GET /v1/groups status = %d, want 200\nbody=%s", listResp.Code, listResp.Body.String())
	}
	var groups struct {
		Groups []GroupSummary `json:"groups"`
	}
	if err := json.Unmarshal(listResp.Body.Bytes(), &groups); err != nil {
		t.Fatalf("unmarshal /v1/groups: %v", err)
	}
	if len(groups.Groups) != 1 || groups.Groups[0].GroupID != f.pubGID {
		t.Fatalf("GET /v1/groups = %+v, want only founder-signed %s", groups.Groups, f.pubGID)
	}

	// Every allowlisted group read subroute on the spoofed private group returns
	// the same 404 group_not_found as an unknown group.
	privPath := "/v1/groups/" + url.PathEscape(f.privGID.String())
	for _, sub := range []string{
		"/members",
		"/history?client_id=web",
		"/topics?client_id=web",
		"/search?client_id=web&q=mars",
		"/message-context?client_id=web&message_id=" + url.QueryEscape(f.privMsgID.String()),
	} {
		r := doBearerRequest(f.handler, pubToken, http.MethodGet, privPath+sub, nil)
		if r.Code != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404\nbody=%s", privPath+sub, r.Code, r.Body.String())
		}
		var errEnv struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(r.Body.Bytes(), &errEnv); err != nil {
			t.Fatalf("unmarshal error: %v", err)
		}
		if errEnv.Error.Code != "group_not_found" {
			t.Fatalf("GET %s error code = %q, want group_not_found", privPath+sub, errEnv.Error.Code)
		}
	}

	// The genuinely founder-signed public group remains readable.
	pubPath := "/v1/groups/" + url.PathEscape(f.pubGID.String())
	if r := doBearerRequest(f.handler, pubToken, http.MethodGet, pubPath+"/history?client_id=web", nil); r.Code != http.StatusOK {
		t.Fatalf("founder-signed GET %s/history status = %d, want 200\nbody=%s", pubPath, r.Code, r.Body.String())
	}
}

func TestPublicReaderChecksPublicationOncePerGroupRead(t *testing.T) {
	const opToken = "operator-secret"
	const pubToken = "public-reader-secret"
	f := newPublicReaderFixture(t, AuthModeBearer, opToken, pubToken)

	pubPath := "/v1/groups/" + url.PathEscape(f.pubGID.String())
	for _, sub := range []string{
		"/members",
		"/history?client_id=web",
		"/topics?client_id=web",
		"/search?client_id=web&q=mars",
		"/message-context?client_id=web&message_id=" + url.QueryEscape(f.pubMsgID.String()),
	} {
		f.roster.founderCalls[f.pubGID] = 0
		r := doBearerRequest(f.handler, pubToken, http.MethodGet, pubPath+sub, nil)
		if r.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200\nbody=%s", pubPath+sub, r.Code, r.Body.String())
		}
		if got := f.roster.founderCalls[f.pubGID]; got != 1 {
			t.Fatalf("GET %s checked publication %d times, want 1", pubPath+sub, got)
		}
	}
}

type failingListCatalog struct {
	byID      map[entmoot.GroupID]GroupSummary
	listCalls int
}

func (c *failingListCatalog) ListGroups(context.Context) ([]GroupSummary, error) {
	c.listCalls++
	return nil, errors.New("broken private roster")
}

func (c *failingListCatalog) GetGroup(_ context.Context, gid entmoot.GroupID) (GroupSummary, bool, error) {
	g, ok := c.byID[gid]
	return g, ok, nil
}

func (c *failingListCatalog) ListMembers(context.Context, entmoot.GroupID) ([]MemberSummary, error) {
	return nil, nil
}

func TestPublicReaderGroupListIsolatesBrokenPrivateRosterAndRespectsVisibility(t *testing.T) {
	const opToken = "operator-secret"
	const pubToken = "public-reader-secret"

	visibleGID := testGroupID(221)
	hiddenGID := testGroupID(222)
	controlGID := testGroupID(223)
	brokenGID := testGroupID(224)

	visibleFounder := mustPublicMootIdentity(t)
	hiddenFounder := mustPublicMootIdentity(t)
	controlFounder := mustPublicMootIdentity(t)
	brokenAttacker := mustPublicMootIdentity(t)

	roster := &fakePublicReaderRoster{
		founders: map[entmoot.GroupID]entmoot.NodeInfo{
			visibleGID: nodeInfoForIdentity(t, visibleFounder),
			hiddenGID:  nodeInfoForIdentity(t, hiddenFounder),
			controlGID: nodeInfoForIdentity(t, controlFounder),
		},
		founderErr: map[entmoot.GroupID]error{
			brokenGID: errors.New("corrupt private roster"),
		},
	}

	catalog := &failingListCatalog{
		byID: map[entmoot.GroupID]GroupSummary{
			visibleGID: {GroupID: visibleGID, Name: "Visible Public"},
			hiddenGID:  {GroupID: hiddenGID, Name: "Hidden Public", Metadata: map[string]interface{}{"hidden": true}},
			controlGID: {GroupID: controlGID, Name: "Legacy Control", Metadata: map[string]interface{}{"fleet_control": true}},
		},
	}

	state := NewMemoryStateStore()
	now := time.UnixMilli(2_000)
	for _, entry := range []struct {
		gid entmoot.GroupID
		id  *keystore.Identity
	}{
		{visibleGID, visibleFounder},
		{hiddenGID, hiddenFounder},
		{controlGID, controlFounder},
		{brokenGID, brokenAttacker},
	} {
		desc := mustPublicMootDescriptor(t, entry.gid, entry.id, 1_000)
		if _, _, err := state.UpsertPublicMoot(context.Background(), PublicMootRecord{Descriptor: desc}, now.UnixMilli()); err != nil {
			t.Fatalf("UpsertPublicMoot: %v", err)
		}
	}

	svc := mailboxtest.New(t, storetest.New(t), nil)
	handler, err := NewHandler(Config{
		Token:             opToken,
		PublicReaderToken: pubToken,
		AuthMode:          AuthModeBearer,
		Service:           svc,
		State:             state,
		Groups:            catalog,
		MemberRoster:      roster,
		Clock:             func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	resp := doBearerRequest(handler, pubToken, http.MethodGet, "/v1/groups?include_hidden=true", nil)
	if resp.Code != http.StatusOK {
		t.Fatalf("GET /v1/groups status = %d, want 200\nbody=%s", resp.Code, resp.Body.String())
	}
	if catalog.listCalls != 0 {
		t.Fatalf("public reader called ListGroups %d times, want 0", catalog.listCalls)
	}
	var out struct {
		Groups []GroupSummary `json:"groups"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal /v1/groups: %v", err)
	}
	if len(out.Groups) != 1 || out.Groups[0].GroupID != visibleGID {
		t.Fatalf("GET /v1/groups = %+v, want only %s", out.Groups, visibleGID)
	}
}

// An unreadable roster for one published group leaves its eligibility
// unproven: a direct public-reader read answers the same 404 as an unpublished
// group, as discovery already omits it, rather than a 500.
func TestPublicReaderDirectReadOfGroupWithUnreadableRosterIsNotFound(t *testing.T) {
	const opToken = "operator-secret"
	const pubToken = "public-reader-secret"
	f := newPublicReaderFixture(t, AuthModeBearer, opToken, pubToken)
	f.roster.founderErr[f.pubGID] = errors.New("corrupt roster")

	path := "/v1/groups/" + url.PathEscape(f.pubGID.String()) + "/history?client_id=web"
	r := doBearerRequest(f.handler, pubToken, http.MethodGet, path, nil)
	if r.Code != http.StatusNotFound {
		t.Fatalf("GET %s status = %d, want 404\nbody=%s", path, r.Code, r.Body.String())
	}
	var errEnv struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(r.Body.Bytes(), &errEnv); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if errEnv.Error.Code != "group_not_found" {
		t.Fatalf("GET %s error code = %q, want group_not_found", path, errEnv.Error.Code)
	}
}

// GroupFounder reports a group with no membership store as not found, but a
// store it cannot read as an error, so a read failure is never taken for a
// group this node does not serve.
func TestMembershipRosterGroupFounderTellsMissingStoreFromUnreadableStore(t *testing.T) {
	root := t.TempDir()
	roster := &MembershipRoster{Root: root}

	if _, ok, err := roster.GroupFounder(context.Background(), testGroupID(231)); ok || err != nil {
		t.Fatalf("GroupFounder(missing store) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	// The store path the membership package uses: <root>/groups/<dir>/membership.sqlite.
	broken := testGroupID(232)
	dir := filepath.Join(root, "groups", broken.DirName())
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "membership.sqlite"), bytes.Repeat([]byte("not a database "), 512), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, ok, err := roster.GroupFounder(context.Background(), broken); ok || err == nil {
		t.Fatalf("GroupFounder(unreadable store) = (ok=%v, err=%v), want an error", ok, err)
	}
}
