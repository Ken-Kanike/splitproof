package metrics

import (
	"strings"
	"testing"
	"time"
)

func TestPage(t *testing.T) {
	var (
		w Writer
		c Counter
		h Histogram
	)
	c.Inc()
	c.Add(2)
	h.Observe(100 * time.Microsecond) // exactly on a limit, which includes it
	h.Observe(3 * time.Millisecond)
	h.Observe(time.Minute)

	w.Counter("things_total", `Things, with a \ and`+"\na second line.").
		Value(c.Value(), "peer", `a"b\c`+"\n", "kind", "x").
		Value(7)
	w.Gauge("age_seconds", "Age.").Seconds(1500 * time.Millisecond)
	w.Histogram("took_seconds", "Time.").Durations(&h, "op", "put")

	got := w.String()
	for _, want := range []string{
		"# HELP things_total Things, with a \\\\ and\\na second line.\n# TYPE things_total counter\n",
		`things_total{peer="a\"b\\c\n",kind="x"} 3` + "\nthings_total 7\n",
		"# TYPE age_seconds gauge\nage_seconds 1.5\n",
		"# TYPE took_seconds histogram\n" + `took_seconds_bucket{op="put",le="0.0001"} 1` + "\n",
		`took_seconds_bucket{op="put",le="0.0025"} 1` + "\n" + `took_seconds_bucket{op="put",le="0.005"} 2` + "\n",
		`took_seconds_bucket{op="put",le="10"} 2` + "\n" + `took_seconds_bucket{op="put",le="+Inf"} 3` + "\n",
		`took_seconds_sum{op="put"} 60.0031` + "\n" + `took_seconds_count{op="put"} 3` + "\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if h.Count() != 3 {
		t.Errorf("count = %d", h.Count())
	}
}
