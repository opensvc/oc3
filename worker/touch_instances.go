package worker

import (
	"context"
	"fmt"

	"github.com/spf13/viper"

	"github.com/opensvc/oc3/cdb"
)

// touchInstances moves the dates of the instances and resources of the nodes
// a daemon ping or status confirmed, and of their current status logs, to the
// last_comm of their node, the rows cdb.FeedTouchMaxAgeKey (30s by default)
// or more behind it, as the old collector did at each ping: for the readers of
// the columns themselves. oc3 reads the latest of a date and of last_comm
// (see cdb.lastSeen). 0 disables it.
func touchInstances(ctx context.Context, oDb *cdb.DB, byNodeID map[string]*cdb.DBNode) error {
	maxAge, err := cdb.ParseFeedTouchMaxAge(viper.GetString(cdb.FeedTouchMaxAgeKey))
	if err != nil || maxAge == 0 || len(byNodeID) == 0 {
		return err
	}
	nodeIDs := make([]string, 0, len(byNodeID))
	for nodeID := range byNodeID {
		nodeIDs = append(nodeIDs, nodeID)
	}
	if _, err := oDb.TouchNodesInstances(ctx, nodeIDs, maxAge); err != nil {
		return fmt.Errorf("touchInstances: %w", err)
	}
	return nil
}
