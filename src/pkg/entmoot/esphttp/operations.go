package esphttp

import (
	"context"
	"encoding/json"

	"entmoot/pkg/entmoot"
)

// OperationExecutor runs phone-approved ESP operations after the sign request
// signature has been verified by the HTTP layer. ExecuteSignRequest must limit
// its own time: its context does not end with the client, and the sign request
// stays locked until it returns.
type OperationExecutor interface {
	ExecuteSignRequest(context.Context, SignRequest, []byte) (json.RawMessage, error)
}

type GroupPolicyReporter interface {
	GroupPolicyReport(context.Context, entmoot.GroupID) (json.RawMessage, error)
}

type OpenInviteRedeemer interface {
	RedeemOpenInvite(context.Context, string, json.RawMessage) (json.RawMessage, error)
}

// OperationError maps executor failures to stable ESP HTTP errors.
type OperationError struct {
	HTTPStatus int
	Code       string
	Message    string
}

func (e *OperationError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

func executableOperationKind(kind string) bool {
	switch kind {
	case signRequestKindGroupCreate,
		signRequestKindGroupUpdate,
		signRequestKindGroupPolicyUpdate,
		signRequestKindGroupPolicyClear,
		signRequestKindGroupPublicPublish,
		signRequestKindInviteCreate,
		signRequestKindInviteAccept,
		signRequestKindOpenInviteCreate,
		signRequestKindOpenInviteAccept,
		signRequestKindMemberRemove:
		return true
	default:
		return false
	}
}

func requiresGroupAdmin(kind string) bool {
	switch kind {
	case signRequestKindGroupUpdate,
		signRequestKindGroupPolicyUpdate,
		signRequestKindGroupPolicyClear,
		signRequestKindGroupPublicPublish,
		signRequestKindInviteCreate,
		signRequestKindOpenInviteCreate,
		signRequestKindMemberRemove:
		return true
	default:
		return false
	}
}
