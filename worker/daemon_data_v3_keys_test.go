package worker

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"
)

// daemonDataV3Keys returns the cluster data of a v3 daemon status naming its
// maps with resKey ("resource" at data level 2, "resources" before) and
// peerKey ("peer" or "peers").
func daemonDataV3Keys(t *testing.T, resKey, peerKey string) *daemonDataV3 {
	t.Helper()
	s := `{
	  "node": {
	    "n1": {
	      "daemon": {"heartbeat": {"streams": [
	        {"id": "hb#1.rx", "type": "unicast", "state": "running",
	         "PEER": {"n2": {"is_beating": true, "last_at": "2026-12-07T10:00:00Z"}}}
	      ]}},
	      "instance": {
	        "svc1": {
	          "status": {"avail": "up", "overall": "up", "frozen_at": "0001-01-01T00:00:00Z",
	            "RES": {"fs#1": {"status": "up", "type": "fs.flag"}, "container#1": {"status": "up", "type": "container.kvm"}},
	            "encap": {"container#1": {"hostname": "vm1",
	              "RES": {"app#1": {"status": "up", "type": "app.simple"}}}}},
	          "monitor": {"state": "idle"},
	          "config": {"RES": {"fs#1": {"is_monitored": true}}}
	        }
	      }
	    }
	  }
	}`
	s = strings.ReplaceAll(s, `"PEER"`, `"`+peerKey+`"`)
	s = strings.ReplaceAll(s, `"RES"`, `"`+resKey+`"`)
	var cluster map[string]any
	if err := json.Unmarshal([]byte(s), &cluster); err != nil {
		t.Fatal(err)
	}
	return &daemonDataV3{cluster: cluster}
}

// TestDaemonDataV3SingularAndPluralKeys checks the collector reads the
// resources and the heartbeat peers of an agent at data level 2, which
// names them in the singular, as those of an older agent.
func TestDaemonDataV3SingularAndPluralKeys(t *testing.T) {
	for _, tc := range []struct{ res, peer string }{
		{"resources", "peers"},
		{"resource", "peer"},
	} {
		t.Run(tc.res, func(t *testing.T) {
			d := daemonDataV3Keys(t, tc.res, tc.peer)

			i := d.InstanceStatus("svc1", "n1")
			if i == nil {
				t.Fatal("no instance status")
			}
			var rids []string
			for _, r := range i.InstanceResources() {
				rids = append(rids, r.RID)
			}
			sort.Strings(rids)
			if got, want := strings.Join(rids, ","), "app#1,container#1,fs#1"; got != want {
				t.Errorf("resources: got %s, want %s", got, want)
			}
			if !i.resourceMonitored["fs#1"] {
				t.Errorf("fs#1 is_monitored from the config is lost")
			}
			if got := i.MonFsStatus; got != "up" {
				t.Errorf("fs status group: got %q, want up", got)
			}

			hbs, err := d.nodeHeartbeat("n1")
			if err != nil {
				t.Fatal(err)
			}
			if len(hbs) != 2 {
				t.Fatalf("heartbeats: got %d entries, want the stream and its peer: %v", len(hbs), hbs)
			}
			if hbs[1].peerNodename != "n2" || hbs[1].Beating != 1 {
				t.Errorf("peer: got %v", hbs[1])
			}
		})
	}
}
