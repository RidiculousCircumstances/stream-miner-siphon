package api

import (
	"fmt"

	"github.com/google/uuid"
)

const ConsumerProtocolVersion = 2
const InstallationHeader = "X-Stream-Miner-Installation-ID"

type InstallationID string

func (id InstallationID) Validate() error {
	parsed, err := uuid.Parse(string(id))
	if err != nil || parsed == uuid.Nil || parsed.String() != string(id) {
		return ProtocolError{Message: "export source requires a canonical nonzero installation UUID"}
	}
	return nil
}

type SourceIdentity struct {
	InstallationID  InstallationID `json:"installation_id"`
	ProtocolVersion int            `json:"protocol_version"`
}

func (source SourceIdentity) Validate() error {
	if source.ProtocolVersion != ConsumerProtocolVersion {
		return ProtocolError{Message: fmt.Sprintf("unsupported export consumer protocol version %d", source.ProtocolVersion)}
	}
	return source.InstallationID.Validate()
}

func (source SourceIdentity) Require(installationID InstallationID) error {
	if err := source.Validate(); err != nil {
		return err
	}
	if source.InstallationID != installationID {
		return ProtocolError{Message: "export response belongs to another installation"}
	}
	return nil
}

type ProtocolError struct{ Message string }

func (err ProtocolError) Error() string { return err.Message }
