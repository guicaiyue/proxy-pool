package httpapi

import (
	"fmt"
	"net/http"
	"testing"
)

func TestEntryCategoriesAPI(t *testing.T) {
	env := newTestEnv(t)

	resp, body := env.do(http.MethodGet, "/api/v1/entry-categories", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d, body=%s", resp.StatusCode, body)
	}
	list := decodeMap(t, body)
	items, _ := list["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("items = %v, want the single system category", items)
	}
	system, _ := items[0].(map[string]any)
	if isSystem, _ := system["system"].(bool); !isSystem {
		t.Fatalf("first category is not the system category: %v", system)
	}
	systemID := int64(system["id"].(float64))

	resp, body = env.do(http.MethodPost, "/api/v1/entry-categories", map[string]any{"name": "香港"}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, body=%s", resp.StatusCode, body)
	}
	created := decodeMap(t, body)
	if created["name"] != "香港" {
		t.Fatalf("created = %v", created)
	}
	if isSystem, _ := created["system"].(bool); isSystem {
		t.Fatal("a user-created category was marked system")
	}
	createdID := int64(created["id"].(float64))

	resp, body = env.do(http.MethodPost, "/api/v1/entry-categories", map[string]any{"name": "香港"}, nil)
	requireProblem(t, resp, body, http.StatusConflict, "conflict")

	resp, body = env.do(http.MethodDelete, pathCategories(systemID), nil, nil)
	requireProblem(t, resp, body, http.StatusConflict, "conflict")

	resp, body = env.do(http.MethodDelete, pathCategories(createdID), nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status = %d, body=%s", resp.StatusCode, body)
	}

	resp, body = env.do(http.MethodGet, "/api/v1/entry-categories", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d", resp.StatusCode)
	}
	items, _ = decodeMap(t, body)["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("items after delete = %v, want only the system category", items)
	}
}

func TestEntryCategoryRejectedWithoutToken(t *testing.T) {
	env := newTestEnv(t)
	resp, body := env.do(http.MethodGet, "/api/v1/entry-categories", nil, map[string]string{"Authorization": ""})
	requireProblem(t, resp, body, http.StatusUnauthorized, "unauthenticated")
}

// TestPatchEntryCategoryPresence pins the PATCH semantics: an omitted
// category_id keeps the current category, an explicit null clears it, and a
// system-category entry cannot be moved out.
func TestPatchEntryCategoryPresence(t *testing.T) {
	env := newTestEnv(t)

	resp, body := env.do(http.MethodPost, "/api/v1/entry-categories", map[string]any{"name": "香港"}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create category status = %d, body=%s", resp.StatusCode, body)
	}
	categoryID := int64(decodeMap(t, body)["id"].(float64))

	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":        "香港入口",
		"port":        21000,
		"mode":        "random",
		"filter":      map[string]any{"max_latency_ms": 500},
		"category_id": categoryID,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create entry status = %d, body=%s", resp.StatusCode, body)
	}
	entry := decodeMap(t, body)
	entryID := int64(entry["id"].(float64))
	if got, _ := entry["category_id"].(float64); int64(got) != categoryID {
		t.Fatalf("entry category_id = %v, want %d", entry["category_id"], categoryID)
	}
	filter, _ := entry["filter"].(map[string]any)
	if got, _ := filter["max_latency_ms"].(float64); int64(got) != 500 {
		t.Fatalf("entry filter.max_latency_ms = %v, want 500", filter["max_latency_ms"])
	}
	rev := entry["revision"].(string)

	patched, body := env.patchEntry(entryID, rev, map[string]any{"enabled": false})
	if patched.StatusCode != http.StatusOK {
		t.Fatalf("patch enabled status = %d, body=%s", patched.StatusCode, body)
	}
	entry = decodeMap(t, body)
	if got, _ := entry["category_id"].(float64); int64(got) != categoryID {
		t.Fatalf("omitted category_id cleared the category: %v", entry["category_id"])
	}

	patched, body = env.patchEntry(entryID, entry["revision"].(string), map[string]any{"category_id": nil})
	if patched.StatusCode != http.StatusOK {
		t.Fatalf("patch null category status = %d, body=%s", patched.StatusCode, body)
	}
	if got := decodeMap(t, body)["category_id"]; got != nil {
		t.Fatalf("explicit null category_id did not clear the category: %v", got)
	}
}

func TestPatchEntryCannotLeaveSystemCategory(t *testing.T) {
	env := newTestEnv(t)

	resp, body := env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":        "系统端口",
		"port":        21001,
		"mode":        "random",
		"category_id": 1,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create system entry status = %d, body=%s", resp.StatusCode, body)
	}
	entry := decodeMap(t, body)

	resp, body = env.patchEntry(int64(entry["id"].(float64)), entry["revision"].(string), map[string]any{"category_id": nil})
	requireProblem(t, resp, body, http.StatusConflict, "conflict")
}

func pathCategories(id int64) string {
	return fmt.Sprintf("/api/v1/entry-categories/%d", id)
}

func (e *testEnv) patchEntry(id int64, revision string, body any) (*http.Response, []byte) {
	e.t.Helper()
	return e.do(http.MethodPatch, fmt.Sprintf("/api/v1/entries/%d", id), body, map[string]string{
		"If-Match": `"` + revision + `"`,
	})
}
