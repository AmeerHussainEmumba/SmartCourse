// Package internalapi is course's internal API: the steps the orchestrator
// calls to run the course workflows (ADR-0039), on an internal listener that is
// never published, behind the service token. Each POST runs one step in one
// transaction under the identity of the calling activity, so a retried call
// returns the first answer.
//
// Redesign PR 3 rebuilt the course schema; the steps come back with their
// workflows: publish (PR 4), enrollment (PR 5), archive, unarchive and delete
// (PR 6).
package internalapi

import "github.com/gin-gonic/gin"

// Register mounts every internal route on r, which already has the token check.
func Register(_ gin.IRoutes) {}
