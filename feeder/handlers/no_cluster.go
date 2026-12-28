package feederhandlers

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/labstack/echo/v4"

	"github.com/opensvc/oc3/util/logkey"
)

// clusterClaimRetryAfter is the delay a node claiming a cluster is told to
// wait for before it sends its request again: the daemon status of the member
// confirming it comes 10s apart at most while the cluster changes.
const clusterClaimRetryAfter = 5 * time.Second

// noClusterProblem refuses the request of the node nodeID, authenticated with
// no cluster.
//
// The refusal of a node whose cluster claim waits for a member to confirm it,
// as the ones of a new cluster registering one after the other, ends by
// itself: its answer has a Retry-After header, which an agent takes for a
// request to send again. The one of a node without cluster has none.
func (a *Api) noClusterProblem(c echo.Context, log *slog.Logger, nodeID string) error {
	return noClusterProblem(c, log, nodeID, a.ODB.NodeClusterClaimPending)
}

func noClusterProblem(c echo.Context, log *slog.Logger, nodeID string, claimPending func(context.Context, string) (bool, error)) error {
	pending, err := claimPending(c.Request().Context(), nodeID)
	if err != nil {
		// Refused all the same: only the hint is lost.
		log.Error("can't say if the node claims a cluster", logkey.Error, err)
	}
	if pending {
		log.Info("conflict: the node claims a cluster no member confirmed yet")
		c.Response().Header().Set(echo.HeaderRetryAfter, strconv.Itoa(int(clusterClaimRetryAfter.Seconds())))
		return JSONProblem(c, http.StatusConflict, "refused: no member confirmed yet the cluster the authenticated node claims, retry later")
	}
	log.Warn("conflict: empty cluster id")
	return JSONProblem(c, http.StatusConflict, "refused: authenticated node doesn't define cluster id")
}
