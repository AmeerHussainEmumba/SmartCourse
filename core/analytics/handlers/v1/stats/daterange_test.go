package stats

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func rangeOf(t *testing.T, query string) (time.Time, time.Time, bool) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/x?"+query, nil)
	return dateRange(c)
}

// With only `to`, `from` is the 30 days before it, not 30 days before today.
func TestDateRange_FromDefaultsToThirtyDaysBeforeTo(t *testing.T) {
	from, to, ok := rangeOf(t, "to=2026-10-01")
	require.True(t, ok)
	require.Equal(t, "2026-10-02", to.Format("2006-01-02"), "to is inclusive")
	require.Equal(t, "2026-09-02", from.Format("2006-01-02"))

	from, to, ok = rangeOf(t, "from=2026-09-20&to=2026-10-01")
	require.True(t, ok)
	require.Equal(t, "2026-09-20", from.Format("2006-01-02"))
	require.Equal(t, 12*24*time.Hour, to.Sub(from))

	from, to, ok = rangeOf(t, "")
	require.True(t, ok)
	require.Equal(t, 30*24*time.Hour, to.Sub(from))

	_, _, ok = rangeOf(t, "to=yesterday")
	require.False(t, ok)
}
