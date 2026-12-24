package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/staysup/agentbus/event"
)

// lastIntegrationCallSQL is LastIntegrationCall's read. The kind is written
// out, as the partial index events_integration spells it: a parameter would
// not match it.
const lastIntegrationCallSQL = `SELECT data FROM events WHERE kind = 'integration.completed'
	AND json_extract(data, '$.integration') = ? AND COALESCE(json_extract(data, '$.secret_version'), '') = ?
	AND (json_extract(data, '$.tool_name') = 'tools/list' OR json_extract(data, '$.status') = 401
		OR json_extract(data, '$.status') BETWEEN 200 AND 299)
	ORDER BY seq DESC LIMIT 1`

// LastIntegrationCall is the newest integration.completed of the integration
// name, with version of its secret ("" for one that takes none), that says
// whether the service takes it: the read of the service's tools (tools/list),
// a call answered 2xx, or one the service refused the token of (401). Any
// other call, such as one for a repository that is not there, says nothing
// of that and is passed over. found is false when there is none.
func (s *Store) LastIntegrationCall(name, version string) (e event.Event, found bool, err error) {
	var data string
	err = s.r.QueryRow(lastIntegrationCallSQL, name, version).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return e, false, nil
	}
	if err != nil {
		return e, false, fmt.Errorf("store: read an integration's call: %w", err)
	}
	if err := json.Unmarshal([]byte(data), &e); err != nil {
		return e, false, fmt.Errorf("store: read an integration's call: %w", err)
	}
	return e, true, nil
}
