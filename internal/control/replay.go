package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"

	"aegisplane/internal/core"
	"aegisplane/internal/store"
)

// JSONB normalizes object ordering and whitespace before returning the payload.
func payloadDigest(payload []byte) (string, error) {
	var v any
	d := json.NewDecoder(bytes.NewReader(payload))
	d.UseNumber()
	if err := d.Decode(&v); err != nil {
		return "", err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}

type transition struct {
	From core.ActorState `json:"from"`
	To   core.ActorState `json:"to"`
}

func RunReplay(ctx context.Context, st *store.Store, tenant core.TenantID, actor core.ActorUID, out io.Writer) error {
	// The sequence cursor cannot advance across pages consisting entirely of seq=0 audit rows.
	events, err := st.ListEvents(ctx, tenant, actor, 0, math.MaxInt)
	if err != nil {
		return err
	}
	var state core.ActorState
	enc := json.NewEncoder(out)
	for _, ev := range events {
		digest, err := payloadDigest(ev.Payload)
		if err != nil {
			return err
		}
		if ev.Digest != digest {
			return fmt.Errorf("event %d: payload digest mismatch", ev.EventID)
		}
		if ev.EventKind == "STATE_CHANGE" {
			var tr transition
			if err := json.Unmarshal(ev.Payload, &tr); err != nil {
				return err
			}
			if (state != "" && tr.From != state) || !core.ValidActorTransition(tr.From, tr.To) {
				return fmt.Errorf("event %d: invalid transition %s -> %s after %s", ev.EventID, tr.From, tr.To, state)
			}
			state = tr.To
		}
		if err := enc.Encode(ev); err != nil {
			return err
		}
	}
	return nil
}
