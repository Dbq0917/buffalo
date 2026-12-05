package buffalo

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/gobuffalo/buffalo/formdraft"
	"github.com/gobuffalo/buffalo/render"
	"github.com/gobuffalo/httptest"
	"github.com/stretchr/testify/require"
)

type formDraftRequestHarness struct {
	app    *App
	store  *formdraft.Store
	schema formdraft.Schema
}

func newFormDraftRequestHarness(t *testing.T, path string, schema formdraft.Schema) *formDraftRequestHarness {
	t.Helper()
	store, err := formdraft.Open(path, formdraft.Options{Sync: true})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	h := &formDraftRequestHarness{
		app:    New(Options{Env: "test"}),
		store:  store,
		schema: schema,
	}
	h.app.GET("/{form}", h.get)
	h.app.POST("/{form}", h.save)
	return h
}

func (h *formDraftRequestHarness) key(c Context) formdraft.Key {
	return formdraft.Key{
		Session: c.Request().URL.Query().Get("session"),
		Tab:     c.Request().URL.Query().Get("tab"),
		Form:    path.Clean(c.Request().URL.Path),
	}
}

func (h *formDraftRequestHarness) get(c Context) error {
	draft, err := h.store.Load(h.key(c), h.schema)
	switch {
	case errors.Is(err, formdraft.ErrNotFound):
		draft.Revision = 0
		draft.Values = nil
	case errors.Is(err, formdraft.ErrSchemaMismatch):
		draft.Values = nil
	case err != nil:
		return c.Error(http.StatusInternalServerError, err)
	}

	values := url.Values{}
	for field, value := range draft.Values {
		values.Set(field, value)
	}
	return c.Render(http.StatusOK, render.String(
		"%d?%s",
		draft.Revision,
		values.Encode(),
	))
}

func (h *formDraftRequestHarness) save(c Context) error {
	revision, err := strconv.ParseUint(c.Request().PostForm.Get("revision"), 10, 64)
	if err != nil {
		return c.Error(http.StatusBadRequest, fmt.Errorf("invalid form draft revision: %w", err))
	}
	values := formdraft.Values{}
	for field, entries := range c.Request().PostForm {
		if field == "revision" || len(entries) == 0 {
			continue
		}
		values[field] = entries[0]
	}

	draft, err := h.store.Save(h.key(c), h.schema, values, revision)
	switch {
	case errors.Is(err, formdraft.ErrConflict):
		return c.Error(http.StatusConflict, err)
	case errors.Is(err, formdraft.ErrUnknownField):
		return c.Error(http.StatusUnprocessableEntity, err)
	case err != nil:
		return c.Error(http.StatusInternalServerError, err)
	}
	return c.Render(http.StatusOK, render.String("%d", draft.Revision))
}

func readFormDraftResponse(t *testing.T, res *httptest.Response) (uint64, url.Values) {
	t.Helper()
	body := res.Body.String()
	revisionText, encoded, found := strings.Cut(body, "?")
	if !found {
		encoded = ""
	}
	revision, err := strconv.ParseUint(revisionText, 10, 64)
	require.NoError(t, err)
	values, err := url.ParseQuery(encoded)
	require.NoError(t, err)
	return revision, values
}

func TestFormDraftRequestsRestoreAcrossReopenAndAddresses(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	schema := formdraft.NewSchema("name", "phone", "service")
	h := newFormDraftRequestHarness(t, path, schema)
	client := httptest.New(h.app)
	register := "/register?session=desk&tab=left"
	appointment := "/appointment?session=desk&tab=left"

	res := client.HTML("%s", register).Post(map[string]string{
		"name":     "Ada",
		"revision": "0",
	})
	r.Equal(http.StatusOK, res.Code)
	r.Equal("1", res.Body.String())

	res = client.HTML("%s", register).Post(map[string]string{
		"name":     "Ada",
		"phone":    "10086",
		"revision": "1",
	})
	r.Equal(http.StatusOK, res.Code)
	r.Equal("2", res.Body.String())

	res = client.HTML("%s", appointment).Post(map[string]string{
		"name":     "Grace",
		"service":  "repair",
		"revision": "0",
	})
	r.Equal(http.StatusOK, res.Code)
	r.Equal("1", res.Body.String())

	gotRegister := client.HTML("%s", register).Get()
	revision, values := readFormDraftResponse(t, gotRegister)
	r.EqualValues(2, revision)
	r.Equal("Ada", values.Get("name"))
	r.Equal("10086", values.Get("phone"))
	r.Empty(values.Get("service"))

	gotAppointment := client.HTML("%s", appointment).Get()
	revision, values = readFormDraftResponse(t, gotAppointment)
	r.EqualValues(1, revision)
	r.Equal("Grace", values.Get("name"))
	r.Equal("repair", values.Get("service"))
	r.Empty(values.Get("phone"))

	r.NoError(h.store.Close())
	restarted := newFormDraftRequestHarness(t, path, schema)
	restartedClient := httptest.New(restarted.app)

	res = restartedClient.HTML("%s", register).Get()
	revision, values = readFormDraftResponse(t, res)
	r.EqualValues(2, revision)
	r.Equal("Ada", values.Get("name"))
	r.Equal("10086", values.Get("phone"))

	res = restartedClient.HTML("%s", appointment).Get()
	revision, values = readFormDraftResponse(t, res)
	r.EqualValues(1, revision)
	r.Equal("Grace", values.Get("name"))
	r.Equal("repair", values.Get("service"))
}

func TestFormDraftRequestsKeepTwoWindowsIndependent(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	schema := formdraft.NewSchema("name")
	h := newFormDraftRequestHarness(t, path, schema)
	client := httptest.New(h.app)
	left := "/register?session=desk&tab=left"
	right := "/register?session=desk&tab=right"

	res := client.HTML("%s", left).Post(map[string]string{
		"name":     "Left window",
		"revision": "0",
	})
	r.Equal(http.StatusOK, res.Code)
	res = client.HTML("%s", right).Post(map[string]string{
		"name":     "Right window",
		"revision": "0",
	})
	r.Equal(http.StatusOK, res.Code)

	// A delayed submission from the left window must not replace its draft.
	res = client.HTML("%s", left).Post(map[string]string{
		"name":     "Stale left",
		"revision": "0",
	})
	r.Equal(http.StatusConflict, res.Code)

	gotLeft := client.HTML("%s", left).Get()
	_, values := readFormDraftResponse(t, gotLeft)
	r.Equal("Left window", values.Get("name"))

	gotRight := client.HTML("%s", right).Get()
	_, values = readFormDraftResponse(t, gotRight)
	r.Equal("Right window", values.Get("name"))
}

func TestFormDraftRequestsIgnoreOldSchema(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	oldSchema := formdraft.NewSchema("legacy_name", "legacy_phone")
	newSchema := formdraft.NewSchema("name", "phone")
	key := formdraft.Key{Session: "desk", Tab: "left", Form: "/register"}

	oldStore, err := formdraft.Open(path, formdraft.Options{Sync: true})
	r.NoError(err)
	_, err = oldStore.Save(key, oldSchema, formdraft.Values{
		"legacy_name":  "Ada",
		"legacy_phone": "10086",
	}, 0)
	r.NoError(err)
	r.NoError(oldStore.Close())

	h := newFormDraftRequestHarness(t, path, newSchema)
	client := httptest.New(h.app)
	formURL := "/register?session=desk&tab=left"

	res := client.HTML("%s", formURL).Get()
	revision, values := readFormDraftResponse(t, res)
	r.EqualValues(1, revision)
	r.Empty(values.Get("legacy_name"))
	r.Empty(values.Get("name"))
	r.Empty(values.Get("legacy_phone"))
	r.Empty(values.Get("phone"))

	res = client.HTML("%s", formURL).Post(map[string]string{
		"name":     "Ada",
		"phone":    "10086",
		"revision": "1",
	})
	r.Equal(http.StatusOK, res.Code)
	r.Equal("2", res.Body.String())

	res = client.HTML("%s", formURL).Get()
	revision, values = readFormDraftResponse(t, res)
	r.EqualValues(2, revision)
	r.Equal("Ada", values.Get("name"))
	r.Equal("10086", values.Get("phone"))
}

func TestFormDraftRequestsRejectUnknownFields(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	schema := formdraft.NewSchema("name", "phone")
	h := newFormDraftRequestHarness(t, path, schema)
	client := httptest.New(h.app)
	formURL := "/register?session=desk&tab=left"

	res := client.HTML("%s", formURL).Post(map[string]string{
		"name":         "Ada",
		"legacy_phone": "10086",
		"revision":     "0",
	})
	r.Equal(http.StatusUnprocessableEntity, res.Code)

	res = client.HTML("%s", formURL).Get()
	revision, values := readFormDraftResponse(t, res)
	r.EqualValues(0, revision)
	r.Empty(values.Get("name"))
	r.Empty(values.Get("legacy_phone"))
}
