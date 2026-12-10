package worker

import (
	"context"
	"testing"

	"github.com/spf13/viper"

	"github.com/opensvc/oc3/cdb"
)

// TestTouchInstancesSetting checks 0 disables the touch, no statement run, and an invalid setting is an error of the feed, not ignored.
func TestTouchInstancesSetting(t *testing.T) {
	defer viper.Set(cdb.FeedTouchMaxAgeKey, nil)
	nodes := map[string]*cdb.DBNode{"n1": {NodeID: "n1"}}

	viper.Set(cdb.FeedTouchMaxAgeKey, "0")
	if err := touchInstances(context.Background(), nil, nodes); err != nil {
		t.Errorf("0: %v, want nothing done", err)
	}
	viper.Set(cdb.FeedTouchMaxAgeKey, "often")
	if err := touchInstances(context.Background(), nil, nodes); err == nil {
		t.Errorf("often: no error")
	}
	viper.Set(cdb.FeedTouchMaxAgeKey, "30s")
	if err := touchInstances(context.Background(), nil, nil); err != nil {
		t.Errorf("no node: %v, want nothing done", err)
	}
}
