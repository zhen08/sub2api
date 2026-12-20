package repository

import (
	"context"
	"database/sql"
	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"sort"
)

// Lock all budget subjects before users/api_keys, including duplicate cleanup.
func postDaily(ctx context.Context, tx *sql.Tx, cmds []*service.UsageBillingCommand, applied []bool, outcomes []service.UsageBillingBatchOutcome) error {
	var items []*aibudget.Charge
	duplicate := map[*aibudget.Charge]bool{}
	for i, c := range cmds {
		if c.Daily != nil && (outcomes == nil || outcomes[i].Err == nil) {
			duplicate[c.Daily] = !applied[i]
			items = append(items, c.Daily)
		}
	}
	if len(items) == 0 {
		return nil
	}
	sort.SliceStable(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a.UID != b.UID {
			return a.UID < b.UID
		}
		return a.Day < b.Day
	})
	for i, c := range items {
		if i == 0 || items[i-1].UID != c.UID || items[i-1].Day != c.Day {
			if err := aibudget.Prepare(ctx, tx, c); err != nil {
				return err
			}
		}
	}
	for _, c := range items {
		post := aibudget.Settle
		if duplicate[c] {
			post = aibudget.DiscardDuplicate
		}
		if err := post(ctx, tx, c); err != nil {
			return err
		}
	}
	return nil
}
