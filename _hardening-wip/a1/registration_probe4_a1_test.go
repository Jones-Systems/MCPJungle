package mcp

import (
	"fmt"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
)

func TestStressTombstones(t *testing.T) {
	for _, n := range []int{0, 1000, 5000} {
		d := probeProdDB(t)
		rows := make([]model.RegistrationLifecycle, 0, n)
		for i := 0; i < n; i++ {
			rows = append(rows, model.RegistrationLifecycle{Name: fmt.Sprintf("t-%06d", i), Definition: "{}", State: "retired", Fenced: true})
		}
		if n > 0 {
			if err := d.CreateInBatches(&rows, 200).Error; err != nil {
				t.Fatal(err)
			}
		}
		best := time.Hour
		for i := 0; i < 3; i++ {
			st := time.Now()
			registrationServiceForDB(t, d)
			if e := time.Since(st); e < best {
				best = e
			}
		}
		t.Logf("%d tombstones: NewMCPService %v", n, best)
	}
}
