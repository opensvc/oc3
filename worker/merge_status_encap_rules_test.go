package worker

import "testing"

// Test_hypervisorContainerMergeMap_standby checks "standby", the word om3 has
// from 3.0.4 for the former "stdby up", merges as it, alone or with the former
// words: a hypervisor and its guest may run different versions.
func Test_hypervisorContainerMergeMap_standby(t *testing.T) {
	same := func(s string) string {
		if s == "stdby up" {
			return "standby"
		}
		return s
	}
	for _, s := range []string{"up", "down", "warn", "n/a", "", "stdby up", "stdby down"} {
		for _, pair := range []struct{ now, former string }{
			{"standby," + s, "stdby up," + s},
			{s + ",standby", s + ",stdby up"},
		} {
			got, ok := hypervisorContainerMergeMap[pair.now]
			if !ok {
				t.Errorf("%q has no rule", pair.now)
				continue
			}
			if want := same(hypervisorContainerMergeMap[pair.former]); got != want {
				t.Errorf("%q: got %q, want %q", pair.now, got, want)
			}
		}
	}
	if got := hypervisorContainerMergeMap["standby,standby"]; got != "standby" {
		t.Errorf(`"standby,standby": got %q`, got)
	}
}
