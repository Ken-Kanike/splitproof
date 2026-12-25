package main

import (
	"bytes"
	"strings"
	"testing"
)

func output(t *testing.T, wantCode int, args ...string) string {
	t.Helper()
	var out, errs bytes.Buffer
	if code := run(args, &out, &errs); code != wantCode {
		t.Fatalf("splitsim %v exited with %d, want %d\n%s%s", args, code, wantCode, out.String(), errs.String())
	}
	return out.String() + errs.String()
}

func TestOneSeed(t *testing.T) {
	short := output(t, 0, "-seed", "7")
	if !strings.Contains(short, "no violations") || !strings.Contains(short, "trace hash") {
		t.Errorf("summary is incomplete:\n%s", short)
	}
	if long := output(t, 0, "-seed", "7", "-v"); !strings.Contains(long, "BECAME LEADER") || !strings.HasSuffix(long, short) {
		t.Error("the timeline is missing, or it changed the result")
	}
}

func TestSweepOutputDoesNotDependOnWorkers(t *testing.T) {
	one := output(t, 0, "-from", "5", "-count", "12", "-hashes", "-workers", "1")
	four := output(t, 0, "-from", "5", "-count", "12", "-hashes", "-workers", "4")
	if one != four || strings.Count(one, "\n") != 12 {
		t.Errorf("one worker printed:\n%s\nfour workers printed:\n%s", one, four)
	}
}

func TestBadArguments(t *testing.T) {
	output(t, 2, "-nonsense")
	output(t, 2, "42")
}
