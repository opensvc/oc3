package scheduler

import (
	"testing"

	"github.com/spf13/viper"
)

// TestValidateMaxAgesObsolete checks the scheduler still starts with the
// setting of the touch_instances task removed, whatever its value, the task
// gone with it.
func TestValidateMaxAgesObsolete(t *testing.T) {
	const key = "scheduler.task.touch_instances.max_age"
	defer viper.Set(key, nil)
	for _, value := range []string{"0", "5m", "30s", "soon"} {
		viper.Set(key, value)
		if err := ValidateMaxAges(); err != nil {
			t.Errorf("touch_instances max_age %q: %v, want ignored", value, err)
		}
	}
	for _, task := range Tasks {
		if task.name == "touch_instances" {
			t.Errorf("the touch_instances task is still declared")
		}
	}
}
