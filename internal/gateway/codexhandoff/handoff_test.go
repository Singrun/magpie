package codexhandoff

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/yetone/magpie/internal/catalog"
	"github.com/yetone/magpie/internal/codexsummary"
	"github.com/yetone/magpie/internal/gateway"
	"github.com/yetone/magpie/internal/plugin"
	"github.com/yetone/magpie/internal/provider"
	"github.com/yetone/magpie/internal/testenv"
)

const (
	checkpoint = "gAAAAA-test-failover-checkpoint"
	handoff    = "A previous decision carried over as text."
	marker     = "magpie_internal_codex_handoff"
)

func TestMain(m *testing.M) { testenv.Main(m) }

func TestCodexHandoffAfter503(t *testing.T) {
	t.Run("NativeToThirdParty", func(t *testing.T) { checkFailover(t, true) })
	t.Run("ThirdPartyToNative", func(t *testing.T) { checkFailover(t, false) })
}

func checkFailover(t *testing.T, nativeFirst bool) {
	t.Helper()
	t.Setenv("MAGPIE_BUN", testenv.Bun(t))
	installCheckpoint(t)
	installHook(t)

	type attempt struct {
		native bool
		body   string
	}
	attempts := make(chan attempt, 8)
	upstream := func(path string, native bool) *httptest.Server {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != path || r.Method != http.MethodPost {
				http.NotFound(w, r)
				return
			}
			var body io.Reader = r.Body
			if r.Header.Get("Content-Encoding") == "zstd" {
				decoded, err := zstd.NewReader(body)
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				defer decoded.Close()
				body = decoded
			}
			b, err := io.ReadAll(body)
			if err != nil {
				t.Error(err)
			}
			select {
			case attempts <- attempt{native, string(b)}:
			default:
				t.Error("too many upstream attempts")
			}
			if native == nativeFirst {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				io.WriteString(w, `{"error":{"message":"upstream unavailable"}}`)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"continued\"}\n\n"+
				"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fallback\",\"status\":\"completed\",\"output\":[]}}\n\n")
		}))
		t.Cleanup(server.Close)
		return server
	}
	native := upstream("/backend-api/codex/responses", true)
	relay := upstream("/v1/responses", false)
	previousBase := provider.CodexBase
	provider.CodexBase = native.URL + "/backend-api/codex"
	t.Cleanup(func() { provider.CodexBase = previousBase })
	if err := catalog.SaveLive("codex@"+provider.KeyID("test@example.com"), provider.CodexBase, []catalog.Model{{ID: "gpt-5.5"}}); err != nil {
		t.Fatal(err)
	}
	if err := provider.Save(provider.Provider{ID: "relay", Name: "Relay", Key: "test", Responses: relay.URL + "/v1", Models: []string{"test-model"}}); err != nil {
		t.Fatal(err)
	}
	members := []string{"relay/test-model", "codex/gpt-5.5"}
	if nativeFirst {
		members[0], members[1] = members[1], members[0]
	}
	if err := provider.SaveGroup(provider.Group{Name: "Mixed", Members: members, Routing: provider.Ordered}); err != nil {
		t.Fatal(err)
	}

	res := request("group/mixed", "")
	if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), "continued") {
		t.Fatalf("group response: %d %s", res.Code, res.Body.String())
	}
	list := make([]attempt, 0, len(attempts))
	for len(attempts) > 0 {
		list = append(list, <-attempts)
	}
	if len(list) < 2 {
		t.Fatalf("expected the 503 and its fallback, got %d attempts", len(list))
	}
	for i, got := range list {
		// The gateway may retry the selected provider before trying the other.
		wantNative := nativeFirst
		if i == len(list)-1 {
			wantNative = !nativeFirst
		}
		sealed := strings.Contains(got.body, checkpoint)
		portable := strings.Contains(got.body, handoff)
		internal := strings.Contains(got.body, marker)
		prompt := strings.Contains(got.body, "Continue this conversation.")
		if got.native != wantNative || internal || sealed != wantNative || portable == wantNative || !prompt {
			t.Errorf("attempt %d: expected native=%v; got native=%v seal=%v handoff=%v marker=%v prompt=%v",
				i+1, wantNative, got.native, sealed, portable, internal, prompt)
		}
	}
}

func TestCodexHandoffCompactsOnThirdParty(t *testing.T) {
	t.Setenv("MAGPIE_BUN", testenv.Bun(t))
	installCheckpoint(t)
	installHook(t)
	asked := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/responses" {
			http.NotFound(w, r)
			return
		}
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		select {
		case asked <- string(b):
		default:
			t.Error("unexpected second summary request")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"type":"response.output_item.done","output_index":0,"item":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"PORTABLE SUMMARY"}]}}`+"\n\n"+
			`data: {"type":"response.completed","response":{"id":"resp_handoff_summary","status":"completed","output":[]}}`+"\n\n")
	}))
	t.Cleanup(server.Close)
	if err := provider.Save(provider.Provider{ID: "relay", Name: "Relay", Key: "test", Responses: server.URL + "/v1", Models: []string{"test-model"}}); err != nil {
		t.Fatal(err)
	}
	res := request("relay/test-model", `,{"type":"compaction_trigger"}`)
	if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), codexsummary.Mark) {
		t.Fatalf("compaction: %d %s", res.Code, res.Body.String())
	}
	select {
	case got := <-asked:
		if strings.Contains(got, marker) || strings.Contains(got, checkpoint) ||
			!strings.Contains(got, handoff) || !strings.Contains(got, "CONTEXT CHECKPOINT COMPACTION") {
			t.Error("the summary request did not contain the readable handoff and compaction prompt")
		}
	default:
		t.Error("the selected third party did not receive the summary request")
	}
}

func request(model, extraInput string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, gateway.CodexPath+"/responses", strings.NewReader(fmt.Sprintf(
		`{"model":%q,"stream":true,"input":[{"type":"compaction","encrypted_content":%q},{"type":"message","role":"user","content":[{"type":"input_text","text":"Continue this conversation."}]}%s]}`,
		model, checkpoint, extraInput)))
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("User-Agent", "codex/0.180.0")
	req.Header.Set("originator", "codex")
	req.Header.Set("Authorization", "Bearer mock-native-access")
	req.Header.Set("chatgpt-account-id", "mock-account")
	req.Header.Set("X-Magpie-Session", "codex-handoff-test")
	res := httptest.NewRecorder()
	gateway.New().Handler().ServeHTTP(res, req)
	return res
}

func installHook(t *testing.T) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "codex-handoff.hooks.js")
	source := fmt.Sprintf(`export async function onCodexHandoff(body, ctx) {
  if (ctx.origin !== "local" || ctx.session !== "codex-handoff-test") return;
  body.input = body.input.map(item => item.type === "compaction" ? {type: %q, text: %q} : item);
  return body;
}`, marker, handoff)
	if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := plugin.Add(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(plugin.Settle)
}

func installCheckpoint(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	codexHome := filepath.Join(dir, "codex")
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "config"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))
	claims := func(value any) string {
		b, _ := json.Marshal(value)
		return "h." + base64.RawURLEncoding.EncodeToString(b) + ".s"
	}
	writeJSON(t, filepath.Join(codexHome, "auth.json"), map[string]any{
		"auth_mode": "chatgpt",
		"tokens": map[string]string{
			"id_token":      claims(map[string]string{"email": "test@example.com"}),
			"access_token":  claims(map[string]int64{"exp": time.Now().Add(time.Hour).Unix()}),
			"refresh_token": "mock-refresh-token",
			"account_id":    "mock-account",
		},
	})
	provider.ForgetAccounts()
	t.Cleanup(provider.ForgetAccounts)
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(checkpoint)))
	writeJSON(t, filepath.Join(filepath.Dir(provider.Path()), "compactions.json"), map[string]any{key: map[string]any{
		"who": "codex@test@example.com", "provider": "codex", "model": "gpt-5.5", "at": time.Now(),
	}})
}

func writeJSON(t *testing.T, path string, value any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}
