package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
)

// maxListsBody and maxList are the most the platform takes in one post of object lists and in one list.
const maxListsBody, maxList = 1 << 20, 256 << 10

// The reasons the stand-in refuses a list, worded as the platform words them.
const (
	unnamedList  = "named by no report this cluster keeps"
	listOverMax  = "list over 256 KiB"
	listNotArray = "list not a JSON array"
)

type listRefusal struct {
	Digest string `json:"digest"`
	Reason string `json:"reason"`
}

// decodeReport reads a report body keeping each number as written, so a body written back keeps its values.
func decodeReport(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	err := d.Decode(&v)
	return v, err
}

// applicationsOf is each Argo CD Application a decoded report body lists.
func applicationsOf(body any) []map[string]any {
	report, _ := body.(map[string]any)
	argocd, _ := report["argocd"].(map[string]any)
	listed, _ := argocd["applications"].([]any)
	var apps []map[string]any
	for _, app := range listed {
		if m, ok := app.(map[string]any); ok {
			apps = append(apps, m)
		}
	}
	return apps
}

// joinKnownLists joins into body each list a kept report already carries for a digest body names, and returns the
// body to keep with the digests no kept report carries, in body's order. A body naming no digest is kept as sent.
func (s *standIn) joinKnownLists(raw []byte) ([]byte, []string, error) {
	body, err := decodeReport(raw)
	if err != nil {
		return nil, nil, err
	}
	known := map[string]any{}
	for _, kept := range s.reports {
		decoded, err := decodeReport(kept.Body)
		if err != nil {
			continue
		}
		for _, app := range applicationsOf(decoded) {
			if digest, ok := app["resourcesDigest"].(string); ok && app["resources"] != nil {
				known[digest] = app["resources"]
			}
		}
	}
	wanted, named := []string{}, false
	for _, app := range applicationsOf(body) {
		digest, ok := app["resourcesDigest"].(string)
		if !ok {
			continue
		}
		named = true
		if list, held := known[digest]; held {
			app["resources"] = list
		} else if !slices.Contains(wanted, digest) {
			wanted = append(wanted, digest)
		}
	}
	if !named {
		return raw, wanted, nil
	}
	joined, err := json.Marshal(body)
	return joined, wanted, err
}

// takeLists joins each list a post sends into every kept report's Application that names it by digest, answers a list
// sent twice once, and refuses a list as the platform does.
func (s *standIn) takeLists(w http.ResponseWriter, r *http.Request) {
	if !s.minted(r) {
		answer(w, http.StatusUnauthorized, map[string]string{"error": "a list needs the report token the enrolment answered"})
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxListsBody+1))
	if err != nil {
		answer(w, http.StatusBadRequest, map[string]string{"error": "the stand-in could not read the post of lists: " + err.Error()})
		return
	}
	if len(data) > maxListsBody {
		answer(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "a post of lists passes 1 MiB"})
		return
	}
	var sent struct {
		Lists []json.RawMessage `json:"lists"`
	}
	if err := json.Unmarshal(data, &sent); err != nil || sent.Lists == nil {
		refusal := "a post of lists is {\"lists\":[...]}"
		if err != nil {
			refusal += ": " + err.Error()
		}
		answer(w, http.StatusBadRequest, map[string]string{"error": refusal})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	decoded := make([]any, len(s.reports))
	for i, kept := range s.reports {
		if decoded[i], err = decodeReport(kept.Body); err != nil {
			s.logf("the kept node report %d does not decode, so no list joins it: %v", i, err)
		}
	}
	changed, answered := map[int]bool{}, map[string]bool{}
	stored, refused := []string{}, []listRefusal{}
	for _, list := range sent.Lists {
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(list))
		if answered[digest] {
			continue
		}
		answered[digest] = true
		value, err := decodeReport(list)
		reason := ""
		switch {
		case len(list) > maxList:
			reason = listOverMax
		case err != nil || list[0] != '[':
			reason = listNotArray
		}
		named := false
		for i := range decoded {
			for _, app := range applicationsOf(decoded[i]) {
				if app["resourcesDigest"] != digest {
					continue
				}
				named = true
				if reason == "" {
					app["resources"], changed[i] = value, true
				}
			}
		}
		switch {
		case !named:
			refused = append(refused, listRefusal{Digest: digest, Reason: unnamedList})
		case reason != "":
			refused = append(refused, listRefusal{Digest: digest, Reason: reason})
		default:
			stored = append(stored, digest)
		}
	}
	for i := range changed {
		joined, err := json.Marshal(decoded[i])
		if err != nil {
			s.logf("joining the lists into the kept node report %d: %v", i, err)
			answer(w, http.StatusInternalServerError, map[string]string{"error": "the stand-in cannot join the list"})
			return
		}
		s.reports[i].Body = joined
	}
	if len(changed) > 0 && s.keepReports != nil {
		if err := s.keepReports(s.reports); err != nil {
			s.logf("keeping the node reports: %v", err)
			answer(w, http.StatusServiceUnavailable, map[string]string{"error": "the stand-in cannot keep the lists"})
			return
		}
	}
	answer(w, http.StatusOK, map[string]any{"stored": stored, "refused": refused})
}
