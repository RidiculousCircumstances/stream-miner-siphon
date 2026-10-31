package api

import "testing"

func TestSourceIdentityRejectsUnqualifiedAndUnsupportedResponses(t *testing.T) {
	valid := SourceIdentity{InstallationID: "11111111-1111-4111-8111-111111111111", ProtocolVersion: ConsumerProtocolVersion}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, source := range []SourceIdentity{
		{}, {InstallationID: valid.InstallationID, ProtocolVersion: 1},
		{InstallationID: "00000000-0000-0000-0000-000000000000", ProtocolVersion: ConsumerProtocolVersion},
		{InstallationID: "../other-source", ProtocolVersion: ConsumerProtocolVersion},
	} {
		if err := source.Validate(); err == nil {
			t.Fatalf("invalid source accepted: %+v", source)
		}
	}
	if err := valid.Require("22222222-2222-4222-8222-222222222222"); err == nil {
		t.Fatal("source mismatch accepted")
	}
}
