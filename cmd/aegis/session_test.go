package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSessionExecRejectsInvalidEncodedOutput(t *testing.T) {
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	for _, field := range []string{"Stdout", "Stderr"} {
		http.DefaultTransport = roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(fmt.Sprintf(`{%q:"invalid%%base64"}`, field)))}, nil
		})
		err := runSession(context.Background(), []string{"exec", "actor", "--", "true"})
		if err == nil || !strings.Contains(err.Error(), "decode guest "+strings.ToLower(field)) {
			t.Fatalf("%s: %v", field, err)
		}
	}
}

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
