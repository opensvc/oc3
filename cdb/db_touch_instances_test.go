package cdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// touchRecorder is a DBOperater recording the statements executed, failing
// those on the table fail, and moving rows rows of the others.
type touchRecorder struct {
	DBOperater
	queries []string
	args    [][]any
	fail    string
	rows    map[string]int64
}

func (r *touchRecorder) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	r.queries = append(r.queries, query)
	r.args = append(r.args, args)
	if r.fail != "" && strings.HasPrefix(query, "UPDATE `"+r.fail+"` ") {
		return nil, context.DeadlineExceeded
	}
	for table, n := range r.rows {
		if strings.HasPrefix(query, "UPDATE `"+table+"` ") {
			return affectedResult(n), nil
		}
	}
	return affectedResult(0), nil
}

// TestTouchQuery checks the statement of each table: the date of the node,
// never in the future, at the second, written only to the rows of the nodes
// given, NULL or maxAge behind it, so that a date never goes back; the
// current status logs only of the instances and resources still there.
func TestTouchQuery(t *testing.T) {
	const value = "CAST(LEAST(n.`last_comm`, NOW()) AS DATETIME)"
	for _, tt := range touchTables {
		q := touchQuery(tt, 2)
		col := "t.`" + tt.column + "`"
		for _, want := range []string{
			"UPDATE `" + tt.table + "` t",
			" JOIN `nodes` n ON n.`node_id` = t.`node_id`",
			" SET " + col + " = " + value,
			" WHERE t.`node_id` IN (?,?)",
			" AND n.`last_comm` IS NOT NULL",
			" AND (" + col + " IS NULL OR " + value + " >= " + col + " + INTERVAL ? SECOND)",
		} {
			if !strings.Contains(q, want) {
				t.Errorf("%s: %q\nmisses %q", tt.table, q, want)
			}
		}
	}
	if q := touchQuery(touchTables[1], 1); !strings.Contains(q, " JOIN `svcmon` m ON m.`svc_id` = t.`svc_id` AND m.`node_id` = t.`node_id`") {
		t.Errorf("svcmon_log_last: %q does not keep to the instances still there", q)
	}
	if q := touchQuery(touchTables[3], 1); !strings.Contains(q, " JOIN `resmon` r ON r.`svc_id` = t.`svc_id` AND r.`node_id` = t.`node_id` AND r.`rid` = t.`rid`") {
		t.Errorf("resmon_log_last: %q does not keep to the resources still there", q)
	}
	var got []string
	for _, tt := range touchTables {
		got = append(got, tt.table+"."+tt.column)
	}
	want := []string{"svcmon.mon_updated", "svcmon_log_last.mon_end", "resmon.updated", "resmon_log_last.res_end"}
	if !slices.Equal(got, want) {
		t.Errorf("tables %v, want %v", got, want)
	}
}

// TestTouchInstances checks a statement by table, with the nodes then the
// max_age in seconds; a table failing is reported, the next ones still
// moved; the counts by table; only the tables moved are changed.
func TestTouchInstances(t *testing.T) {
	rec := &touchRecorder{fail: "svcmon_log_last", rows: map[string]int64{"resmon": 3}}
	odb := &DB{DB: rec, HasTx: true, Metrics: testMetrics(), Session: NewSession(rec, nil)}

	counts, err := odb.TouchInstances(context.Background(), []string{"n1", "n2"}, 5*time.Minute)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "svcmon_log_last") {
		t.Errorf("got %v, want the svcmon_log_last error", err)
	}
	if len(rec.queries) != len(touchTables) {
		t.Fatalf("%d statements, want one by table: %d", len(rec.queries), len(touchTables))
	}
	for i := range rec.queries {
		if want := []any{"n1", "n2", int64(300)}; !slices.Equal(rec.args[i], want) {
			t.Errorf("statement %d args %v, want %v", i, rec.args[i], want)
		}
	}
	if counts["resmon"] != 3 || counts["svcmon"] != 0 {
		t.Errorf("counts %v, want resmon 3, svcmon 0", counts)
	}
	var changed []string
	for table := range odb.Session.tables {
		changed = append(changed, table)
	}
	if !slices.Equal(changed, []string{"resmon"}) {
		t.Errorf("changed %v, want [resmon]", changed)
	}
}

// TestTouchInstancesNoNode checks nothing runs without a node.
func TestTouchInstancesNoNode(t *testing.T) {
	rec := &touchRecorder{}
	odb := &DB{DB: rec, HasTx: true, Metrics: testMetrics(), Session: NewSession(rec, nil)}
	if _, err := odb.TouchInstances(context.Background(), nil, time.Minute); err != nil || len(rec.queries) != 0 {
		t.Errorf("err %v, %d statements, want none", err, len(rec.queries))
	}
}

// TestParseFeedTouchMaxAge checks 0 and empty disable the touch of the feeds,
// a duration of a second or more is taken, a shorter one or a word refused.
func TestParseFeedTouchMaxAge(t *testing.T) {
	cases := []struct {
		value   string
		want    time.Duration
		wantErr bool
	}{
		{"", 0, false},
		{"0", 0, false},
		{" 0 ", 0, false},
		{"30s", 30 * time.Second, false},
		{"1s", time.Second, false},
		{"5m", 5 * time.Minute, false},
		{"500ms", 0, true},
		{"often", 0, true},
	}
	for _, c := range cases {
		got, err := ParseFeedTouchMaxAge(c.value)
		if (err != nil) != c.wantErr {
			t.Errorf("%q: err = %v, wantErr %v", c.value, err, c.wantErr)
			continue
		}
		if got != c.want {
			t.Errorf("%q: got %s, want %s", c.value, got, c.want)
		}
	}
}

// TestTouchNodesInstances checks the nodes are moved in their order, once,
// by batches of TouchBatch, the counts summed and the errors of a batch not
// stopping the next ones.
func TestTouchNodesInstances(t *testing.T) {
	rec := &touchRecorder{fail: "resmon_log_last", rows: map[string]int64{"svcmon": 2}}
	odb := &DB{DB: rec, HasTx: true, Metrics: testMetrics(), Session: NewSession(rec, nil)}

	ids := make([]string, 0, TouchBatch+2)
	for i := TouchBatch; i >= 0; i-- {
		ids = append(ids, fmt.Sprintf("n%04d", i))
	}
	ids = append(ids, "n0000")
	counts, err := odb.TouchNodesInstances(context.Background(), ids, 30*time.Second)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, want the resmon_log_last errors", err)
	}
	if want := 2 * len(touchTables); len(rec.queries) != want {
		t.Fatalf("%d statements, want %d: two batches of a statement by table", len(rec.queries), want)
	}
	first, second := rec.args[0], rec.args[len(touchTables)]
	if len(first) != TouchBatch+1 || first[0] != "n0000" || first[TouchBatch-1] != fmt.Sprintf("n%04d", TouchBatch-1) || first[TouchBatch] != int64(30) {
		t.Errorf("first batch args %v..., want n0000..n%04d sorted, once, then 30", first[:2], TouchBatch-1)
	}
	if want := []any{fmt.Sprintf("n%04d", TouchBatch), int64(30)}; !slices.Equal(second, want) {
		t.Errorf("second batch args %v, want %v", second, want)
	}
	if counts["svcmon"] != 4 {
		t.Errorf("counts %v, want svcmon 4", counts)
	}
}
