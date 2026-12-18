package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"aegisplane/internal/repoarchive"
)

func runSession(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("session requires create, list, status, exec, suspend, resume, diff, or destroy")
	}
	client := newAPIClient()
	switch args[0] {
	case "create":
		fs := flag.NewFlagSet("session create", flag.ContinueOnError)
		repo := fs.String("repo", "", "local repository path")
		asJSON := fs.Bool("json", false, "print JSON")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *repo == "" || fs.NArg() != 0 {
			return errors.New("session create requires --repo <path>")
		}
		archive, skipped, err := repoarchive.Pack(*repo)
		if err != nil {
			return err
		}
		actor, err := client.createActor(ctx)
		if err != nil {
			return err
		}
		uid, ok := actor["actor_uid"].(string)
		if !ok || uid == "" {
			return errors.New("control response omitted actor_uid")
		}
		manifest, err := client.uploadRepository(ctx, uid, archive)
		if err != nil {
			return fmt.Errorf("repository upload failed, session %s remains available: %w", uid, err)
		}
		result := map[string]any{"actor": actor, "manifest": manifest, "skipped": skipped}
		if *asJSON {
			return printJSON(result)
		}
		fmt.Println(uid)
		if len(skipped) != 0 {
			fmt.Fprintf(os.Stderr, "skipped files: %v\n", skipped)
		}
		return nil
	case "list":
		fs := flag.NewFlagSet("session list", flag.ContinueOnError)
		asJSON := fs.Bool("json", false, "print JSON")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return errors.New("session list takes no positional arguments")
		}
		actors, err := client.listActors(ctx)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(actors)
		}
		for _, actor := range actors {
			fmt.Printf("%v\t%v\t%v\n", actor["actor_uid"], actor["state"], actor["updated_at"])
		}
		return nil
	case "status":
		remaining, asJSON := removeFlag(args[1:], "--json")
		fs := flag.NewFlagSet("session status", flag.ContinueOnError)
		if err := fs.Parse(remaining); err != nil {
			return err
		}
		if fs.NArg() != 1 {
			return errors.New("session status requires an actor UID")
		}
		actor, err := client.actor(ctx, fs.Arg(0))
		if err != nil {
			return err
		}
		if asJSON {
			return printJSON(actor)
		}
		fmt.Printf("%v\t%v\n", actor["actor_uid"], actor["state"])
		return nil
	case "exec":
		actor, argv, timeout, err := parseSessionExec(args[1:])
		if err != nil {
			return err
		}
		result, err := client.exec(ctx, actor, argv, timeout)
		if err != nil {
			return err
		}
		stdout, err := decodeExecBytes(result["Stdout"])
		if err != nil {
			return fmt.Errorf("decode guest stdout: %w", err)
		}
		stderr, err := decodeExecBytes(result["Stderr"])
		if err != nil {
			return fmt.Errorf("decode guest stderr: %w", err)
		}
		_, _ = os.Stdout.Write(stdout)
		_, _ = os.Stderr.Write(stderr)
		if truncated, _ := result["Truncated"].(bool); truncated {
			fmt.Fprintln(os.Stderr, "guest command output was truncated")
		}
		if timedOut, _ := result["TimedOut"].(bool); timedOut {
			return errors.New("guest command timed out")
		}
		if value, ok := result["ExitCode"].(float64); ok && value != 0 {
			return fmt.Errorf("guest command exited with status %.0f", value)
		}
		return nil
	case "suspend", "resume":
		fs := flag.NewFlagSet("session "+args[0], flag.ContinueOnError)
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 1 {
			return fmt.Errorf("session %s requires an actor UID", args[0])
		}
		method := http.MethodPost
		path := "/suspend"
		if args[0] == "resume" {
			path = "/restore"
		}
		var result any
		err := client.jsonRequest(ctx, method, "/v1/actors/"+fs.Arg(0)+path, nil, &result)
		if err != nil {
			return err
		}
		return printJSON(result)
	case "diff":
		fs := flag.NewFlagSet("session diff", flag.ContinueOnError)
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 1 {
			return errors.New("session diff requires an actor UID")
		}
		patch, err := client.patch(ctx, fs.Arg(0))
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(patch)
		return err
	case "destroy":
		remaining, wait := removeFlag(args[1:], "--wait")
		fs := flag.NewFlagSet("session destroy", flag.ContinueOnError)
		if err := fs.Parse(remaining); err != nil {
			return err
		}
		if fs.NArg() != 1 {
			return errors.New("session destroy requires an actor UID")
		}
		if err := client.jsonRequest(ctx, http.MethodDelete, "/v1/actors/"+fs.Arg(0), nil, nil); err != nil {
			return err
		}
		if !wait {
			return nil
		}
		deadline := time.NewTimer(2 * time.Minute)
		defer deadline.Stop()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			actor, err := client.actor(ctx, fs.Arg(0))
			if err != nil {
				return err
			}
			if actor["state"] == "TERMINATED" {
				complete, err := client.cleanup(ctx, fs.Arg(0))
				if err != nil {
					return err
				}
				if complete {
					return nil
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-deadline.C:
				return errors.New("timed out waiting for actor termination")
			case <-tick.C:
			}
		}
	default:
		return fmt.Errorf("unknown session command %q", args[0])
	}
}

func removeFlag(args []string, flagName string) ([]string, bool) {
	filtered := make([]string, 0, len(args))
	found := false
	for _, arg := range args {
		if arg == flagName {
			found = true
			continue
		}
		filtered = append(filtered, arg)
	}
	return filtered, found
}

func printJSON(value any) error { return json.NewEncoder(os.Stdout).Encode(value) }

func decodeExecBytes(value any) ([]byte, error) {
	if value == nil {
		return nil, nil
	}
	text, ok := value.(string)
	if !ok {
		return nil, fmt.Errorf("invalid encoded command output")
	}
	return base64.StdEncoding.DecodeString(text)
}

func parseSessionExec(args []string) (string, []string, time.Duration, error) {
	var actor string
	timeout := 10 * time.Second
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			argv := args[i+1:]
			if actor == "" || len(argv) == 0 {
				return "", nil, 0, errors.New("session exec requires <actor_uid> -- <argv...>")
			}
			if timeout < time.Millisecond || timeout > 60*time.Second {
				return "", nil, 0, errors.New("timeout must be between 1ms and 60s")
			}
			return actor, argv, timeout, nil
		}
		if args[i] == "--timeout" {
			if i+1 >= len(args) {
				return "", nil, 0, errors.New("--timeout requires a duration")
			}
			i++
			var err error
			timeout, err = time.ParseDuration(args[i])
			if err != nil {
				return "", nil, 0, err
			}
			continue
		}
		if strings.HasPrefix(args[i], "--timeout=") {
			parsed, err := time.ParseDuration(strings.TrimPrefix(args[i], "--timeout="))
			if err != nil {
				return "", nil, 0, err
			}
			timeout = parsed
			continue
		}
		if strings.HasPrefix(args[i], "-") {
			return "", nil, 0, fmt.Errorf("unknown session exec option %q", args[i])
		}
		if actor != "" {
			return "", nil, 0, errors.New("session exec accepts one actor UID before --")
		}
		actor = args[i]
	}
	return "", nil, 0, errors.New("session exec requires <actor_uid> -- <argv...>")
}
