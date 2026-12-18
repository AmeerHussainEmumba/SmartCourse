// Package internalapi is notification's internal API: the step of the 07:00
// stats check that counts the recipients copy (ADR-0039), behind the service
// token on an internal listener never published to the host.
package internalapi

import (
	"context"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/plain"
)

// Register mounts the step.
func Register(r gin.IRoutes, db *gorm.DB) {
	r.POST(statsflow.PathRecipients, plain.Handle(func(ctx context.Context, _ struct{}) (statsflow.Total, error) {
		var n int64
		err := db.WithContext(ctx).Raw(`SELECT count(*) FROM recipients`).Scan(&n).Error
		return statsflow.Total{Total: n}, err
	}))
}
