package handlers

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/kandev/kandev/internal/auth/authn"
	mcporigin "github.com/kandev/kandev/internal/mcp/origin"
	mcpscope "github.com/kandev/kandev/internal/mcp/scope"
	"github.com/kandev/kandev/internal/task/models"
	"github.com/kandev/kandev/internal/task/repository/repoerrors"
	"github.com/kandev/kandev/internal/task/service"
	v1 "github.com/kandev/kandev/pkg/api/v1"
	ws "github.com/kandev/kandev/pkg/websocket"
)

var externalClientMessageIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type wsMCPSendTaskMessageRequest struct {
	TaskID          string `json:"task_id"`
	SessionID       string `json:"session_id"`
	Content         string `json:"content"`
	ClientMessageID string `json:"client_message_id"`
}

type wsMCPSendTaskMessageResponse struct {
	TaskID          string `json:"task_id"`
	SessionID       string `json:"session_id"`
	MessageID       string `json:"message_id"`
	ClientMessageID string `json:"client_message_id"`
	AuthorType      string `json:"author_type"`
	AuthorID        string `json:"author_id,omitempty"`
	Status          string `json:"status"`
	Replayed        bool   `json:"replayed"`
	CreatedAt       string `json:"created_at,omitempty"`
}

type wsMCPGetTaskMessageStatusRequest struct {
	TaskID          string `json:"task_id"`
	SessionID       string `json:"session_id"`
	ClientMessageID string `json:"client_message_id"`
}

type wsMCPGetTaskMessageStatusResponse struct {
	Found           bool   `json:"found"`
	Status          string `json:"status"`
	TaskID          string `json:"task_id"`
	SessionID       string `json:"session_id"`
	ClientMessageID string `json:"client_message_id"`
	MessageID       string `json:"message_id,omitempty"`
	TurnID          string `json:"turn_id,omitempty"`
	PromptIndex     int    `json:"prompt_index,omitempty"`
	SessionState    string `json:"session_state,omitempty"`
	CreatedAt       string `json:"created_at,omitempty"`
	RetrySafe       bool   `json:"retry_safe"`
	Instruction     string `json:"instruction"`
}

// wsMCPSendTaskMessage handles External MCP operator follow-up messages to an
// existing WAITING_FOR_INPUT task session. It reuses wsAddMessage's durable
// persistence, idempotency, fingerprint conflict detection, and prompt
// dispatch while enforcing the external transport boundary, server-derived
// sender identity, ACL, task/session ownership, and strict session state.
func (h *MessageHandlers) wsMCPSendTaskMessage(ctx context.Context, msg *ws.Message) (*ws.Message, error) {
	if errResp := requireExternalOperatorMCPContext(ctx, msg); errResp != nil {
		return errResp, nil
	}

	var req wsMCPSendTaskMessageRequest
	if err := msg.ParsePayload(&req); err != nil {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeBadRequest, "Invalid payload: "+err.Error(), nil)
	}
	req.TaskID = strings.TrimSpace(req.TaskID)
	req.SessionID = strings.TrimSpace(req.SessionID)
	req.Content = strings.TrimSpace(req.Content)
	req.ClientMessageID = strings.TrimSpace(req.ClientMessageID)

	if errMsg := validateExternalSendTaskMessageRequest(req); errMsg != "" {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeValidation, errMsg, nil)
	}

	// Enforce ACL and task/session ownership before checking idempotent replay
	// so an unauthorized caller can never probe another session's message IDs.
	if errResp := h.authorizeExternalTaskSessionPrompt(ctx, msg, req.TaskID, req.SessionID); errResp != nil {
		return errResp, nil
	}

	addReq := wsAddMessageRequest{
		TaskID:                req.TaskID,
		TaskSessionID:         req.SessionID,
		ClientMessageID:       req.ClientMessageID,
		Content:               req.Content,
		AuthorID:              externalOperatorAuthorID(ctx),
		disallowSessionSwitch: true,
	}
	requestFingerprint, err := addMessageRequestFingerprint(addReq)
	if err != nil {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeInternalError, "Failed to identify message request", nil)
	}

	unlockMessageID := h.lockMessageID(req.ClientMessageID)
	defer unlockMessageID()

	admissionCtx, releaseAdmission, err := h.service.AcquireMessageAdmission(ctx, req.ClientMessageID)
	if err != nil {
		h.logger.Error("failed to acquire external message admission", zap.Error(err))
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeInternalError, "Failed to validate message", nil)
	}
	defer releaseAdmission()

	// Resolve replay/conflict under the serialization gate before inspecting
	// mutable session state, so an exact retry after the first send transitions
	// the session to RUNNING replays cleanly without starting a second turn.
	if existing, lookupErr := h.service.GetMessageWithPromptIndex(admissionCtx, req.ClientMessageID); lookupErr == nil && existing != nil {
		if externalMessageReplayConflicts(existing, addReq, requestFingerprint) {
			return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeConflict,
				"client_message_id was already used with a different payload; nothing was delivered", nil)
		}
		return ws.NewResponse(msg.ID, msg.Action, externalSendReceiptFromModel(existing, req.ClientMessageID, true))
	} else if lookupErr != nil && !errors.Is(lookupErr, sql.ErrNoRows) {
		if service.IsForbidden(lookupErr) || errors.Is(lookupErr, repoerrors.ErrTaskNotFound) {
			return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeConflict,
				"client_message_id is already used; nothing was delivered", nil)
		}
		h.logger.Error("failed to check external idempotent message",
			zap.String("client_message_id", req.ClientMessageID), zap.Error(lookupErr))
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeInternalError, "Failed to check message", nil)
	}

	// Fresh sends require an existing session in WAITING_FOR_INPUT state and
	// never create or redirect to another session.
	session, err := h.service.GetTaskSession(admissionCtx, req.SessionID)
	if err != nil {
		if service.IsForbidden(err) {
			return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeForbidden, "Cannot send messages to this session", nil)
		}
		if errors.Is(err, models.ErrTaskSessionNotFound) || errors.Is(err, repoerrors.ErrTaskNotFound) || errors.Is(err, sql.ErrNoRows) {
			return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeNotFound, "Target session not found", nil)
		}
		h.logger.Error("failed to get task session for external send",
			zap.String("session_id", req.SessionID), zap.Error(err))
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeInternalError, "Failed to get task session", nil)
	}
	if session == nil || session.TaskID != req.TaskID {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeValidation, "Task and session do not match", nil)
	}
	if session.State != models.TaskSessionStateWaitingForInput {
		return ws.NewError(
			msg.ID,
			msg.Action,
			ws.ErrorCodeConflict,
			fmt.Sprintf("session %s is in state %s; external messages require WAITING_FOR_INPUT", session.ID, session.State),
			map[string]interface{}{
				messageFieldSessionID: session.ID,
				"session_state":       string(session.State),
			},
		)
	}

	resp, err := h.wsAddMessageAdmitted(ctx, admissionCtx, msg, addReq, requestFingerprint)
	if err != nil || resp == nil {
		return resp, err
	}
	if resp.Type == ws.MessageTypeError {
		var errPayload ws.ErrorPayload
		if json.Unmarshal(resp.Payload, &errPayload) == nil &&
			errPayload.Code == ws.ErrorCodeValidation &&
			strings.Contains(errPayload.Message, "client_message_id is already used") {
			return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeConflict,
				"client_message_id was already used with a different payload; nothing was delivered", errPayload.Details)
		}
		return resp, nil
	}

	var apiMsg v1.Message
	if err := json.Unmarshal(resp.Payload, &apiMsg); err != nil {
		h.logger.Error("failed to decode created message response for external send", zap.Error(err))
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeInternalError, "Failed to encode send receipt", nil)
	}
	return ws.NewResponse(msg.ID, msg.Action, wsMCPSendTaskMessageResponse{
		TaskID:          apiMsg.TaskID,
		SessionID:       apiMsg.TaskSessionID,
		MessageID:       apiMsg.ID,
		ClientMessageID: req.ClientMessageID,
		AuthorType:      string(apiMsg.AuthorType),
		AuthorID:        apiMsg.AuthorID,
		Status:          "accepted",
		Replayed:        false,
		CreatedAt:       formatOptionalTimestamp(apiMsg.CreatedAt),
	})
}

// wsMCPGetTaskMessageStatus provides a pure read-only lookup for an external
// operator send by (task_id, session_id, client_message_id). It never
// dispatches a turn and never echoes prompt content.
func (h *MessageHandlers) wsMCPGetTaskMessageStatus(ctx context.Context, msg *ws.Message) (*ws.Message, error) {
	if errResp := requireExternalOperatorMCPContext(ctx, msg); errResp != nil {
		return errResp, nil
	}

	var req wsMCPGetTaskMessageStatusRequest
	if err := msg.ParsePayload(&req); err != nil {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeBadRequest, "Invalid payload: "+err.Error(), nil)
	}
	req.TaskID = strings.TrimSpace(req.TaskID)
	req.SessionID = strings.TrimSpace(req.SessionID)
	req.ClientMessageID = strings.TrimSpace(req.ClientMessageID)

	if req.TaskID == "" {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeValidation, "task_id is required", nil)
	}
	if req.SessionID == "" {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeValidation, "session_id is required", nil)
	}
	if errMsg := validateExternalClientMessageID(req.ClientMessageID); errMsg != "" {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeValidation, errMsg, nil)
	}

	if errResp := h.authorizeExternalTaskSessionPrompt(ctx, msg, req.TaskID, req.SessionID); errResp != nil {
		return errResp, nil
	}

	session, err := h.service.GetTaskSession(ctx, req.SessionID)
	if err != nil {
		if service.IsForbidden(err) {
			return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeForbidden, "Cannot access this session", nil)
		}
		if errors.Is(err, models.ErrTaskSessionNotFound) || errors.Is(err, repoerrors.ErrTaskNotFound) || errors.Is(err, sql.ErrNoRows) {
			return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeNotFound, "Target session not found", nil)
		}
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeInternalError, "Failed to get task session", nil)
	}
	if session == nil || session.TaskID != req.TaskID {
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeValidation, "Task and session do not match", nil)
	}

	existing, err := h.service.GetMessageWithPromptIndex(ctx, req.ClientMessageID)
	if err == nil && existing != nil {
		if existing.TaskID == req.TaskID && existing.TaskSessionID == req.SessionID && existing.AuthorType == models.MessageAuthorUser {
			return ws.NewResponse(msg.ID, msg.Action, wsMCPGetTaskMessageStatusResponse{
				Found:           true,
				Status:          "committed",
				TaskID:          existing.TaskID,
				SessionID:       existing.TaskSessionID,
				ClientMessageID: req.ClientMessageID,
				MessageID:       existing.ID,
				TurnID:          existing.TurnID,
				PromptIndex:     existing.PromptIndex,
				SessionState:    string(session.State),
				CreatedAt:       formatOptionalTimestamp(existing.CreatedAt),
				RetrySafe:       false,
				Instruction:     "message was committed; do not resend. Read get_task_conversation_kandev with after=<message_id> to inspect the agent reply.",
			})
		}
		return ws.NewResponse(msg.ID, msg.Action, wsMCPGetTaskMessageStatusResponse{
			Found:           false,
			Status:          "conflict",
			TaskID:          req.TaskID,
			SessionID:       req.SessionID,
			ClientMessageID: req.ClientMessageID,
			SessionState:    string(session.State),
			RetrySafe:       false,
			Instruction:     "client_message_id is already used on a different task or session; do not reuse this ID.",
		})
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) && !service.IsForbidden(err) && !errors.Is(err, repoerrors.ErrTaskNotFound) {
		h.logger.Error("failed to look up external message status",
			zap.String("client_message_id", req.ClientMessageID), zap.Error(err))
		return ws.NewError(msg.ID, msg.Action, ws.ErrorCodeInternalError, "Failed to look up message status", nil)
	}

	retrySafe := session.State == models.TaskSessionStateWaitingForInput
	instruction := "no committed message found and session is not WAITING_FOR_INPUT; check get_task_conversation_kandev before retrying."
	if retrySafe {
		instruction = "no committed message found for this client_message_id on this session; check get_task_conversation_kandev and retry with the same client_message_id if absent."
	}
	return ws.NewResponse(msg.ID, msg.Action, wsMCPGetTaskMessageStatusResponse{
		Found:           false,
		Status:          "not_found",
		TaskID:          req.TaskID,
		SessionID:       req.SessionID,
		ClientMessageID: req.ClientMessageID,
		SessionState:    string(session.State),
		RetrySafe:       retrySafe,
		Instruction:     instruction,
	})
}

func requireExternalOperatorMCPContext(ctx context.Context, msg *ws.Message) *ws.Message {
	if !mcporigin.IsTrustedExternalTransport(ctx) {
		resp, _ := ws.NewError(msg.ID, msg.Action, ws.ErrorCodeForbidden,
			"external operator messaging requires the external MCP endpoint", nil)
		return resp
	}
	if _, hasSessionPrincipal := mcpscope.PrincipalFromContext(ctx); hasSessionPrincipal {
		resp, _ := ws.NewError(msg.ID, msg.Action, ws.ErrorCodeForbidden,
			"external operator messaging is not available to in-session agents", nil)
		return resp
	}
	return nil
}

func (h *MessageHandlers) authorizeExternalTaskSessionPrompt(ctx context.Context, msg *ws.Message, taskID, sessionID string) *ws.Message {
	if err := h.service.AuthorizeTaskSessionPromptAccess(ctx, taskID, sessionID); err != nil {
		if service.IsForbidden(err) {
			resp, _ := ws.NewError(msg.ID, msg.Action, ws.ErrorCodeForbidden, "Cannot send messages to this session", nil)
			return resp
		}
		if errors.Is(err, repoerrors.ErrTaskNotFound) || errors.Is(err, models.ErrTaskSessionNotFound) || errors.Is(err, sql.ErrNoRows) {
			resp, _ := ws.NewError(msg.ID, msg.Action, ws.ErrorCodeValidation, "Task and session do not match", nil)
			return resp
		}
		h.logger.Error("failed to authorize external task session prompt", zap.Error(err))
		resp, _ := ws.NewError(msg.ID, msg.Action, ws.ErrorCodeInternalError, "Failed to authorize message", nil)
		return resp
	}
	return nil
}

func validateExternalSendTaskMessageRequest(req wsMCPSendTaskMessageRequest) string {
	if req.TaskID == "" {
		return "task_id is required"
	}
	if req.SessionID == "" {
		return "session_id is required"
	}
	if req.Content == "" {
		return "content is required"
	}
	if len(req.Content) > maxMessageContentBytes {
		return "content is too long"
	}
	return validateExternalClientMessageID(req.ClientMessageID)
}

func validateExternalClientMessageID(id string) string {
	if id == "" {
		return "client_message_id is required"
	}
	if !externalClientMessageIDPattern.MatchString(id) {
		return "client_message_id must be 1-128 characters of letters, digits, '.', '_', ':' or '-' and start with a letter or digit"
	}
	return ""
}

func externalOperatorAuthorID(ctx context.Context) string {
	identity, ok := authn.IdentityFromContext(ctx)
	if !ok || identity.Synthetic {
		return ""
	}
	return identity.UserID
}

func externalMessageReplayConflicts(existing *models.Message, req wsAddMessageRequest, requestFingerprint string) bool {
	if existing.TaskSessionID != req.TaskSessionID {
		return true
	}
	return addMessageReplayConflicts(existing, req, requestFingerprint)
}

func externalSendReceiptFromModel(existing *models.Message, clientMessageID string, replayed bool) wsMCPSendTaskMessageResponse {
	status := "accepted"
	if replayed {
		status = "replayed"
	}
	return wsMCPSendTaskMessageResponse{
		TaskID:          existing.TaskID,
		SessionID:       existing.TaskSessionID,
		MessageID:       existing.ID,
		ClientMessageID: clientMessageID,
		AuthorType:      string(existing.AuthorType),
		AuthorID:        existing.AuthorID,
		Status:          status,
		Replayed:        replayed,
		CreatedAt:       formatOptionalTimestamp(existing.CreatedAt),
	}
}

func formatOptionalTimestamp(ts time.Time) string {
	if ts.IsZero() {
		return ""
	}
	return ts.UTC().Format(time.RFC3339)
}
