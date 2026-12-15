package core

type ActorState string

const (
	StateCreated       ActorState = "CREATED"
	StateWaking        ActorState = "WAKING"
	StateHotActive     ActorState = "HOT_ACTIVE"
	StateSnapPreparing ActorState = "SNAP_PREPARING"
	StateWarmLocal     ActorState = "WARM_LOCAL"
	StateColdRemote    ActorState = "COLD_REMOTE"
	StateDraining      ActorState = "DRAINING"
	StateRecovering    ActorState = "RECOVERING"
	StateTerminated    ActorState = "TERMINATED"
)

func ValidActorTransition(from, to ActorState) bool {
	switch from {
	case StateCreated:
		return to == StateWaking || to == StateDraining
	case StateWaking:
		return to == StateHotActive || to == StateRecovering || to == StateDraining
	case StateHotActive:
		return to == StateSnapPreparing || to == StateDraining || to == StateRecovering
	case StateSnapPreparing:
		return to == StateWarmLocal || to == StateColdRemote || to == StateHotActive || to == StateDraining
	case StateWarmLocal:
		return to == StateWaking || to == StateColdRemote || to == StateDraining
	case StateColdRemote:
		return to == StateWaking || to == StateDraining
	case StateRecovering:
		return to == StateWaking || to == StateDraining
	case StateDraining:
		return to == StateTerminated || to == StateWarmLocal
	}
	return false
}
