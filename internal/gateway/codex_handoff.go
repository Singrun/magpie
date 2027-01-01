package gateway

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/yetone/magpie/internal/plugin"
	"github.com/yetone/magpie/internal/provider"
)

const codexHandoffItem = "magpie_internal_codex_handoff"

// A local history hook can supply a text alternative for an OpenAI checkpoint.
// Keep the original request for a native candidate, including on a later retry.
func codexHandoff(r *http.Request, from provider.Protocol, body []byte, kind, asked string, cands []candidate, pl planned) func() ([]byte, error) {
	if from != provider.Responses || agentOf(r) != "codex" || gatewayOrigin(r) != "local" ||
		hookKind(r, "codex") != "" || compactionAside(kind, asked) || unaryCompact(r) ||
		!bodyHas(body, "gAAAAA") || bodyHas(body, codexHandoffItem) || !hasHandoffCandidate(cands, pl) {
		return nil
	}
	session := sessionOf(r.Header)
	if session == "" {
		return nil
	}
	seals := sealedCompactions(body)
	if len(seals) != 1 || !strings.HasPrefix(seals[0], "gAAAAA") {
		return nil
	}
	if cp, known := checkpointOfSealed(seals); known && cp.Provider != "codex" {
		return nil
	}
	cwd, query := hookSaid(from, body)
	waited := noteHooks(r.Context(), plugin.GatewayMost())
	run := plugin.GatewayBegin(r.Context(), body, plugin.GatewayContext{
		Valid: jsonValid(body), Origin: "local", Protocol: string(from),
		Model: modelOf(body), Stream: streamOf(body), Path: r.URL.Path, Agent: "codex",
		Session: session, Cwd: cwd, Query: query, CodexHandoff: true,
		Caller: pluginCaller(r.Context()), Key: hookKey(r),
	})
	waited()
	if run == nil {
		return nil
	}
	defer run.Finish(r.Context(), nil, false)
	return codexHandoffBody(r, run.Body)
}

func hasHandoffCandidate(cands []candidate, pl planned) bool {
	for _, list := range [][]candidate{cands, pl.held, pl.capped, pl.unlisted} {
		for i := range list {
			if !codexHandoffNative(&list[i]) {
				return true
			}
		}
	}
	return false
}

func codexHandoffNative(c *candidate) bool {
	return c.p.ID == "codex" ||
		c.p.Account != nil && c.p.Account.Agent == "codex"
}

func codexHandoffCandidates(cands []candidate, pl planned, cp checkpointWriter) ([]candidate, planned, bool) {
	now := time.Now()
	return keepCandidates(cands, pl, func(c *candidate) bool {
		return !codexHandoffNative(c) || c.sameVendor(cp.Who, cp.Model) || poolReader(c, cp, now)
	})
}

func codexHandoffBody(r *http.Request, body []byte) func() ([]byte, error) {
	if !bodyHas(body, codexHandoffItem) || len(sealedCompactions(body)) != 0 {
		return nil
	}
	var root map[string]json.RawMessage
	var input []json.RawMessage
	if decodeJSONView(body, &root) != nil || json.Unmarshal(root["input"], &input) != nil {
		return nil
	}
	index := -1
	var summary string
	for i, item := range input {
		if gjsonStr(gjsonMember(item, "type")) != codexHandoffItem {
			continue
		}
		if index >= 0 {
			return nil
		}
		index, summary = i, gjsonStr(gjsonMember(item, "text"))
	}
	if index < 0 || strings.TrimSpace(summary) == "" || len(summary) > 32768 {
		return nil
	}
	// Text recovered after the request was masked must pass the same privacy
	// filter as other gateway-added context. A native try never adds this text.
	return sync.OnceValues(func() ([]byte, error) {
		text, err := lateMasked(r.Context(), summary)
		if err != nil {
			return nil, err
		}
		input[index], err = marshalJSON(userMessage(text))
		if err != nil {
			return nil, err
		}
		root["input"], err = marshalJSON(input)
		if err != nil {
			return nil, err
		}
		return marshalJSON(root)
	})
}
