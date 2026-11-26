package api_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RomanAgaltsev/flowhand/internal/api"
	"github.com/RomanAgaltsev/flowhand/internal/api/oas"
	domaintasks "github.com/RomanAgaltsev/flowhand/internal/domain/tasks"
	"github.com/RomanAgaltsev/flowhand/internal/service/task"
)

// These tests pin how a task id looks on the wire. They are written against
// Google's UUID type and must pass unchanged, apart from the import line,
// after the switch to the standard library's uuid: a client cannot tell
// which package produced the id it receives.

const wireID = "0198f0ec-0000-7000-8000-000000000001"

func TestTaskID_JSONIsCanonicalLowercase(t *testing.T) {
	in := oas.Task{
		ID:        uuid.MustParse("0198F0EC-0000-7000-8000-000000000001"), // uppercase on the way in
		Status:    oas.TaskStatusPending,
		CreatedAt: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC),
	}

	b, err := in.MarshalJSON()
	require.NoError(t, err)
	assert.Contains(t, string(b), `"id":"`+wireID+`"`)

	var out oas.Task
	require.NoError(t, out.UnmarshalJSON(b))
	assert.Equal(t, in.ID, out.ID)
}

// capturingQuerier records the id the generated router decoded from the path.
type capturingQuerier struct{ got uuid.UUID }

func (q *capturingQuerier) Get(_ context.Context, id uuid.UUID) (task.TaskView, error) {
	q.got = id
	return task.TaskView{}, domaintasks.ErrNotFound
}

func TestGetTask_PathAcceptsEveryRFC9562TextForm(t *testing.T) {
	forms := []string{
		wireID,
		"0198F0EC-0000-7000-8000-000000000001",
		"{" + wireID + "}",
		"urn:uuid:" + wireID,
		"0198f0ec000070008000000000000001",
	}
	for _, form := range forms {
		t.Run(form, func(t *testing.T) {
			q := &capturingQuerier{}
			srv, err := oas.NewServer(api.NewHandler(&fakeCommander{}, q, discardLogger()),
				oas.WithErrorHandler(api.ErrorHandler))
			require.NoError(t, err)
			ts := httptest.NewServer(srv)
			t.Cleanup(ts.Close)

			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet,
				ts.URL+"/v1/tasks/"+form, http.NoBody)
			require.NoError(t, err)
			resp, err := ts.Client().Do(req)
			require.NoError(t, err)
			_, err = io.Copy(io.Discard, resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			// 404 means the id decoded and reached the querier; a 400 would
			// mean the router rejected the form before the handler ran.
			assert.Equal(t, http.StatusNotFound, resp.StatusCode)
			assert.Equal(t, wireID, q.got.String())
		})
	}
}
