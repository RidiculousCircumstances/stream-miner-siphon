package pendingack

import "github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"

const testInstallation api.InstallationID = "11111111-1111-4111-8111-111111111111"

var testSource = api.SourceIdentity{InstallationID: testInstallation, ProtocolVersion: api.ConsumerProtocolVersion}
