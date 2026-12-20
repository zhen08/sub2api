package aibudget

import (
	"context"
	"database/sql"
	"errors"
	"github.com/lib/pq"
	"strconv"
	"strings"
)

// Directory data is accepted only by the scoped identity route. A policy may
// predate its first relay key, so the absence of a gateway user is valid.
func syncIdentity(ctx context.Context, tx *sql.Tx, c Change) error {
	var id int64
	var email string
	err := tx.QueryRowContext(ctx, "SELECT id,email FROM users WHERE source='yunmostar' AND source_id=$1 AND deleted_at IS NULL FOR UPDATE", strconv.FormatInt(c.UID, 10)).Scan(&id, &email)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if *c.Disabled {
		// Invalidation survives a later reactivation of the same directory ID.
		_, err = tx.ExecContext(ctx, "UPDATE api_keys SET status='disabled',updated_at=now() WHERE user_id=$1 AND deleted_at IS NULL AND status='active'", id)
		return err
	}
	if c.Name == "" {
		return nil
	}
	next := strings.ToLower(strings.TrimSpace(c.Email))
	if next == "" {
		next = email
	}
	if !strings.Contains(next, "@") {
		return ErrInvalid
	}
	if !strings.EqualFold(next, email) {
		var taken bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE id<>$1 AND deleted_at IS NULL AND lower(email)=$2) OR EXISTS(SELECT 1 FROM auth_identities WHERE user_id<>$1 AND provider_type='email' AND lower(provider_subject)=$2)`, id, next).Scan(&taken)
		if err != nil {
			return err
		}
		if taken {
			return ErrConflict
		}
		if _, err = tx.ExecContext(ctx, `UPDATE auth_identities SET provider_subject=$2,updated_at=now() WHERE user_id=$1 AND provider_type='email' AND provider_key='email' AND lower(provider_subject)=lower($3)`, id, next, email); err != nil {
			return identityErr(err)
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE users SET email=$2,username=$3,source_metadata=source_metadata || jsonb_build_object('department',$4::text),updated_at=now() WHERE id=$1`, id, next, c.Name, c.Department)
	return identityErr(err)
}
func identityErr(err error) error {
	var pg *pq.Error
	if errors.As(err, &pg) && pg.Code == "23505" {
		return ErrConflict
	}
	return err
}
