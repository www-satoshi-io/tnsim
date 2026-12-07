package main

import "testing"

// TestGolden runs the checks of `tnsim golden` against the captures from a real Teranode v0.16.1 in
// testdata/golden: the file readers and writers must reproduce the node's files byte for byte.
func TestGolden(t *testing.T) {
	if rc := goldenMain([]string{"testdata/golden"}); rc != 0 {
		t.Fatalf("golden checks failed (exit code %d)", rc)
	}
}

func TestParseRamp(t *testing.T) {
	steps, err := parseRamp("100000:240, 150000:240,200000:60")
	if err != nil || len(steps) != 3 || steps[1].tps != 150000 || steps[2].secs != 60 {
		t.Fatalf("good ramp: %v %v", steps, err)
	}
	for _, bad := range []string{"", "100000", "x:10", "100:0", "-5:10"} {
		if _, err := parseRamp(bad); err == nil {
			t.Errorf("ramp %q was accepted", bad)
		}
	}
}
