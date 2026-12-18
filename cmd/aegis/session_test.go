package main

import (
	"reflect"
	"testing"
	"time"
)

func TestParseSessionExec(t *testing.T) {
	actor, argv, timeout, err := parseSessionExec([]string{"actor-id", "--timeout", "1500ms", "--", "python3", "-m", "pytest"})
	if err != nil {
		t.Fatal(err)
	}
	if actor != "actor-id" || timeout != 1500*time.Millisecond || !reflect.DeepEqual(argv, []string{"python3", "-m", "pytest"}) {
		t.Fatalf("got actor=%q argv=%v timeout=%s", actor, argv, timeout)
	}
	if _, _, _, err := parseSessionExec([]string{"actor-id", "--unknown", "--", "true"}); err == nil {
		t.Fatal("unknown option accepted")
	}
	if _, _, _, err := parseSessionExec([]string{"actor-id", "--timeout", "61s", "--", "true"}); err == nil {
		t.Fatal("excessive timeout accepted")
	}
}
