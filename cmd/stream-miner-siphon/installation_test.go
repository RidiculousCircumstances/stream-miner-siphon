package main

import (
	"testing"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

func TestRestoredSourceChangesRuntimeStateEvenWhenConfigVersionIsUnchanged(t *testing.T) {
	runtime := api.NodeRuntimeConfigResponse{SourceIdentity: api.SourceIdentity{
		InstallationID: "11111111-1111-4111-8111-111111111111", ProtocolVersion: api.ConsumerProtocolVersion,
	}, ConfigVersion: 3}
	previous := stateFromRuntime(runtime, "runtime-token")
	runtime.InstallationID = "22222222-2222-4222-8222-222222222222"
	restored := stateFromRuntime(runtime, "runtime-token")
	if !nodeStateChanged(previous, restored) || previous.ConfigVersion != restored.ConfigVersion {
		t.Fatal("source change lost behind same config version")
	}
	if nodeStateChanged(restored, stateFromRuntime(runtime, "runtime-token")) {
		t.Fatal("unchanged source triggers state replacement")
	}
}
