package store

import (
	"regexp"
	"strings"
	"testing"
)

// planOf is SQLite's plan for q, one line per step.
func planOf(t *testing.T, s *Store, q string, args ...any) []string {
	t.Helper()
	rows, err := s.r.Query("EXPLAIN QUERY PLAN "+q, args...)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		out = append(out, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// tableScan matches a step that reads the events table, or one of its
// aliases in these queries, from end to end: by its rows, or by an index it
// cannot search.
var tableScan = regexp.MustCompile(`^SCAN (events|e|e2|c|ts|p|q|r|s|n|d)( |$)`)

// The reads the 2026-11-28 audit found slow each go through an index, so
// none of them reads every event, or every event of a session, again. Each
// case is the SQL the store runs. SQLite's plan does not depend on the data
// here (the store runs no ANALYZE), so an empty store shows the plan a large
// one gets.
func TestHotReadsUseTheirIndexes(t *testing.T) {
	s := newStore(t)
	session := `e.kind = 'turn.started' AND e.turn <> '' AND e.seq <= ? AND e.session = ?`
	for _, c := range []struct {
		name string
		q    string
		args []any
		want []string // each must appear in the plan
		scan string   // the one whole-index read allowed, if any
	}{
		// 74 ms for an event of no session, under the write lock, before.
		// A runner's call event or body, refused when another turn names
		// the call (0.6.11 slice 5).
		{"ExchangeElsewhere", exchangeElsewhereSQL, []any{"x", "s", "t"}, []string{"call_turns USING INDEX sqlite_autoindex_call_turns_1 (exchange=?)"}, ""},
		{"AppendOnce", countByIDSQL, []any{"", "", "x"}, []string{"COVERING INDEX events_id"}, ""},
		// restarts' one run.ended per hold, under the write lock.
		{"run.ended of a hold", runEndedOfHoldSQL, []any{"s", "h"}, []string{"INDEX events_session_kind (session=? AND kind=?)"}, ""},
		{"EventByID", eventByIDSQL, []any{"", "", "x"}, []string{"INDEX events_id (session=? AND turn=? AND <expr>=?)"}, ""},
		{"WorkspaceOutcome", workspaceOutcomeSQL, []any{"ws", "x"}, []string{"INDEX events_workspace"}, ""},
		{"copyEnds", copyEndsSQL, []any{"s"},
			[]string{"INDEX events_session_kind (session=? AND kind=?)", "INDEX events_workspace (<expr>=? AND kind=? AND rowid>?)"}, ""},
		{"Continuation's told", lastToldSQL, []any{"s"},
			[]string{"INDEX events_session_kind (session=? AND kind=?)", "INDEX events_turn_kind (session=? AND turn=? AND kind=?)"}, ""},
		{"lastAction", lastActionSQL, []any{"ws"}, []string{"INDEX events_workspace"}, ""},
		{"Applied", appliedSQL, []any{"ws"}, []string{"INDEX events_turn_workspace", "INDEX events_turn_kind", "INDEX events_workspace", "INDEX events_session_kind"}, ""},
		// The page of a session's turns: its calls by events_turn_kind, its
		// number by events_turn_started, each covering, not row by row.
		{"Turns", turnsSQL(session), []any{9, 9, 9, 9, "s", 101, 9},
			[]string{"COVERING INDEX events_turn_started (session=?)", "COVERING INDEX events_turn_kind (session=? AND turn=? AND kind=? AND rowid<?)"}, ""},
		// A page's totals: each turn's own events of four kinds, never its
		// session's (2026-12-08).
		{"Turns' totals", turnTotalsSQL(2), []any{"s", "t1", "s", "t2", 9, 9},
			[]string{"INDEX events_turn_kind (session=? AND turn=? AND kind=? AND rowid<?)"}, ""},
		// A fold from the start reads one index end to end, never the rows;
		// a fold of new events reads their seqs only.
		{"fold from the start", strings.Replace(activitySQL, inRange, wholeRange, 1), []any{0, 9},
			[]string{"COVERING INDEX events_activity"}, "SCAN events USING COVERING INDEX events_activity"},
		{"fold of a range", activitySQL, []any{5, 9}, []string{"INTEGER PRIMARY KEY (rowid>? AND rowid<?)"}, ""},
		// Every stored event's identity, under the write lock: the turn's
		// start and end rows only, never each event of the turn.
		{"LastIntegrationCall", lastIntegrationCallSQL, []any{"gh", "v"}, []string{"INDEX events_integration (<expr>=?)"}, ""},
		{"identitySeed", identitySeedSQL, []any{"s", "t", "s"}, []string{"INDEX events_turn_kind (session=? AND turn=? AND kind=?)"}, ""},
		{"usage of a range", usageSQL, []any{5, 9}, []string{"INDEX events_kind (kind=? AND seq>? AND seq<?)"}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := planOf(t, s, c.q, c.args...)
			all := strings.Join(plan, " | ")
			for _, w := range c.want {
				if !strings.Contains(all, w) {
					t.Errorf("plan lacks %q:\n%s", w, all)
				}
			}
			for _, step := range plan {
				if tableScan.MatchString(step) && step != c.scan {
					t.Errorf("plan reads the table end to end (%q):\n%s", step, all)
				}
			}
		})
	}
}

// A page's totals sort the few small fields each event adds, never the
// events' whole bodies: the fields are taken out first, materialized, and
// the grouping reads them (2026-12-08: grouping the events copied every
// reply's JSON into the sort, 0.54 s of a 0.65 s page of 200 turns).
func TestTurnTotalsSortNoBodies(t *testing.T) {
	s := newStore(t)
	plan := strings.Join(planOf(t, s, turnTotalsSQL(2), "s", "t1", "s", "t2", 9, 9), " | ")
	m, sc, g := strings.Index(plan, "MATERIALIZE fields"), strings.Index(plan, "SCAN fields"), strings.Index(plan, "USE TEMP B-TREE FOR GROUP BY")
	if m < 0 || sc < 0 || g < sc {
		t.Fatalf("plan %q: want the fields materialized, then grouped from them", plan)
	}
}

// The lost-runner sweep reads, every second, the turns that had a run
// started since its last look. It searches events_kind for those runs only,
// never every run.started stored.
func TestRunsStartedBetweenUsesItsIndex(t *testing.T) {
	s := newStore(t)
	all := strings.Join(planOf(t, s, runsStartedSQL, 5, 9), " | ")
	if !strings.HasPrefix(all, "SEARCH events USING INDEX events_kind (kind=? AND seq>? AND seq<?)") {
		t.Fatalf("plan %q, want a search of events_kind between the two seqs", all)
	}
}
