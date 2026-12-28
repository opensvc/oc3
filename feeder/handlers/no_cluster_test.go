package feederhandlers

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
)

// TestNoClusterProblem checks the refusal of a node without cluster asks to
// retry only when the node claims one.
func TestNoClusterProblem(t *testing.T) {
	for name, tc := range map[string]struct {
		pending    bool
		err        error
		retryAfter string
		text       string
	}{
		"claim pending": {pending: true, retryAfter: "5", text: "retry later"},
		"no claim":      {text: "doesn't define cluster id"},
		"lookup error":  {err: errors.New("no database"), text: "doesn't define cluster id"},
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c := echo.New().NewContext(httptest.NewRequest(http.MethodPost, "/api/node/disk", nil), rec)
			err := noClusterProblem(c, slog.New(slog.DiscardHandler), "id1", func(_ context.Context, nodeID string) (bool, error) {
				if nodeID != "id1" {
					t.Errorf("looked up %q", nodeID)
				}
				return tc.pending, tc.err
			})
			if err != nil {
				t.Fatal(err)
			}
			if rec.Code != http.StatusConflict {
				t.Errorf("got status code %d", rec.Code)
			}
			if got := rec.Header().Get("Retry-After"); got != tc.retryAfter {
				t.Errorf("got Retry-After %q, want %q", got, tc.retryAfter)
			}
			if !strings.Contains(rec.Body.String(), tc.text) {
				t.Errorf("got body %s, want %q in it", rec.Body, tc.text)
			}
		})
	}
}
