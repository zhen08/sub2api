package adminaccess

import (
	"strings"
	"testing"
)

func TestBudgetScopes(t *testing.T) {
	for scope, route := range map[string]string{"keys": "POST /relay-keys", "read": "GET /usage-rollups", "write": "PUT /users/:uid/daily-budget", "fx": "PUT /budget-fx", "events": "POST /budget-events/ack", "identity": "PUT /users/:uid/identity"} {
		verb, path, _ := strings.Cut(route, " ")
		for _, grant := range []string{"keys", "read", "write", "fx", "events", "identity", "other"} {
			if RouteAllowed(Policy{GlobalPermissions: []string{"yunmostar." + grant}}, verb, "/api/v1/admin/integrations/yunmostar"+path) != (grant == scope) {
				t.Errorf("%s under %s", route, grant)
			}
		}
	}
}

func TestBudgetEventClaimScope(t *testing.T) {
	for _, grant := range []string{"keys", "read", "write", "fx", "events", "identity", "other"} {
		if RouteAllowed(Policy{GlobalPermissions: []string{"yunmostar." + grant}}, "POST", "/api/v1/admin/integrations/yunmostar/budget-events/claim") != (grant == "events") {
			t.Errorf("claim under %s", grant)
		}
	}
}
