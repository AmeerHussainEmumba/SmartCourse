package course_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
)

// IsUnique and IsForeignKey recognise Postgres's SQLSTATE, also when wrapped,
// and nothing else.
func TestConstraintErrors(t *testing.T) {
	unique := fmt.Errorf("insert: %w", &pgconn.PgError{Code: "23505"})
	fk := fmt.Errorf("insert: %w", &pgconn.PgError{Code: "23503"})
	other := &pgconn.PgError{Code: "40001"}

	require.True(t, courserepo.IsUnique(unique))
	require.False(t, courserepo.IsUnique(fk))
	require.False(t, courserepo.IsUnique(other))
	require.False(t, courserepo.IsUnique(errors.New("23505")), "the code must come from Postgres, not the text")
	require.False(t, courserepo.IsUnique(nil))

	require.True(t, courserepo.IsForeignKey(fk))
	require.False(t, courserepo.IsForeignKey(unique))
	require.False(t, courserepo.IsForeignKey(nil))
}
