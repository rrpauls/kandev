package handlers

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/kandev/kandev/internal/auth/authn"
	"github.com/kandev/kandev/internal/common/logger"
	mcporigin "github.com/kandev/kandev/internal/mcp/origin"
	mcpprofile "github.com/kandev/kandev/internal/mcp/profile"
	mcpscope "github.com/kandev/kandev/internal/mcp/scope"
	"github.com/kandev/kandev/internal/orchestrator"
	"github.com/kandev/kandev/internal/task/models"
	"github.com/kandev/kandev/internal/task/service"
	v1 "github.com/kandev/kandev/pkg/api/v1"
	ws "github.com/kandev/kandev/pkg/websocket"
	"github.com/stretchr/testify/require"
)

type externalMCPTestRepo struct {
	messageAddSwitchRepo
	workspaces map[string]*models.Workspace
	byID       map[string]*models.Message
}

func (r *externalMCPTestRepo) GetWorkspace(_ context.Context, id string) (*models.Workspace, error) {
	r.messagesMu.Lock()
	defer r.messagesMu.Unlock()
	if wsModel, ok := r.workspaces[id]; ok {
		cp := *wsModel
		return &cp, nil
	}
	return nil, sql.ErrNoRows
}

func (r *externalMCPTestRepo) GetMessage(_ context.Context, id string) (*models.Message, error) {
	r.messagesMu.Lock()
	defer r.messagesMu.Unlock()
	if m, ok := r.byID[id]; ok {
		cp := *m
		return &cp, nil
	}
	return nil, sql.ErrNoRows
}

func (r *externalMCPTestRepo) GetMessageWithPromptIndex(_ context.Context, id string) (*models.Message, error) {
	r.messagesMu.Lock()
	defer r.messagesMu.Unlock()
	r.messageLookupCalls++
	if m, ok := r.byID[id]; ok {
		cp := *m
		return &cp, nil
	}
	return nil, sql.ErrNoRows
}

func (r *externalMCPTestRepo) CreateMessage(_ context.Context, msg *models.Message) error {
	r.messagesMu.Lock()
	defer r.messagesMu.Unlock()
	if r.byID == nil {
		r.byID = make(map[string]*models.Message)
	}
	if _, exists := r.byID[msg.ID]; exists {
		return fmt.Errorf("duplicate message id %s", msg.ID)
	}
	cp := *msg
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	cp.PromptIndex = len(r.messages) + 1
	r.byID[cp.ID] = &cp
	r.messages = append(r.messages, &cp)
	*msg = cp
	return nil
}

func (r *externalMCPTestRepo) setSessionState(sessionID string, state models.TaskSessionState) {
	r.messagesMu.Lock()
	defer r.messagesMu.Unlock()
	if s, ok := r.sessions[sessionID]; ok {
		s.State = state
	}
}

type externalMCPPromptCall struct {
	taskID    string
	sessionID string
	prompt    string
}

type externalMCPCaptureOrchestrator struct {
	firstTurnCaptureOrchestrator
	repo        *externalMCPTestRepo
	promptCalls chan externalMCPPromptCall
	markRunning bool
}

func (o *externalMCPCaptureOrchestrator) PromptTask(
	_ context.Context,
	taskID, sessionID, prompt, _ string,
	_ bool,
	_ []v1.MessageAttachment,
	_ bool,
) (*orchestrator.PromptResult, error) {
	if o.markRunning && o.repo != nil {
		o.repo.setSessionState(sessionID, models.TaskSessionStateRunning)
	}
	if o.promptCalls != nil {
		o.promptCalls <- externalMCPPromptCall{taskID: taskID, sessionID: sessionID, prompt: prompt}
	}
	return &orchestrator.PromptResult{}, nil
}

func newExternalMCPTestHarness(t *testing.T, markRunning bool) (*MessageHandlers, *externalMCPTestRepo, *externalMCPCaptureOrchestrator) {
	t.Helper()
	now := time.Now().UTC()
	repo := &externalMCPTestRepo{
		messageAddSwitchRepo: messageAddSwitchRepo{
			tasks: map[string]*models.Task{
				"task-a": {ID: "task-a", WorkspaceID: "ws-a", State: v1.TaskStateReview, UpdatedAt: now},
				"task-b": {ID: "task-b", WorkspaceID: "ws-a", State: v1.TaskStateReview, UpdatedAt: now},
			},
			sessions: map[string]*models.TaskSession{
				"sess-a1": {ID: "sess-a1", TaskID: "task-a", State: models.TaskSessionStateWaitingForInput, UpdatedAt: now},
				"sess-a2": {ID: "sess-a2", TaskID: "task-a", State: models.TaskSessionStateWaitingForInput, UpdatedAt: now},
				"sess-b1": {ID: "sess-b1", TaskID: "task-b", State: models.TaskSessionStateWaitingForInput, UpdatedAt: now},
			},
			primaryID: "sess-a1",
		},
		workspaces: map[string]*models.Workspace{
			"ws-a": {ID: "ws-a", Name: "Owner Workspace", OwnerID: "user-owner"},
		},
		byID: make(map[string]*models.Message),
	}
	log, err := logger.NewLogger(logger.LoggingConfig{Level: "error", Format: "json"})
	require.NoError(t, err)
	svc := service.NewService(service.Repos{
		Workspaces: repo, Tasks: repo, TaskRepos: repo,
		Workflows: repo, Messages: repo, Turns: repo,
		Sessions: repo, GitSnapshots: repo, RepoEntities: repo,
		Executors: repo, Environments: repo, TaskEnvironments: repo,
		Reviews: repo,
	}, nil, log, service.RepositoryDiscoveryConfig{})
	orch := &externalMCPCaptureOrchestrator{
		repo:        repo,
		promptCalls: make(chan externalMCPPromptCall, 16),
		markRunning: markRunning,
	}
	h := NewMessageHandlers(svc, orch, log)
	return h, repo, orch
}

func externalUserContext(userID string) context.Context {
	ctx := mcporigin.WithTrustedExternalTransport(context.Background())
	return authn.WithIdentity(ctx, authn.Identity{UserID: userID, Role: authn.RoleMember})
}

func makeExternalSendMsg(t *testing.T, taskID, sessionID, content, clientMessageID string) *ws.Message {
	t.Helper()
	msg, err := ws.NewRequest("req-ext-send", ws.ActionMCPSendTaskMessage, map[string]any{
		"task_id":           taskID,
		"session_id":        sessionID,
		"content":           content,
		"client_message_id": clientMessageID,
	})
	require.NoError(t, err)
	return msg
}

func makeExternalStatusMsg(t *testing.T, taskID, sessionID, clientMessageID string) *ws.Message {
	t.Helper()
	msg, err := ws.NewRequest("req-ext-status", ws.ActionMCPGetTaskMessageStatus, map[string]any{
		"task_id":           taskID,
		"session_id":        sessionID,
		"client_message_id": clientMessageID,
	})
	require.NoError(t, err)
	return msg
}

func decodeWSError(t *testing.T, msg *ws.Message) ws.ErrorPayload {
	t.Helper()
	require.Equal(t, ws.MessageTypeError, msg.Type, "expected error response, got: %s", string(msg.Payload))
	var ep ws.ErrorPayload
	require.NoError(t, json.Unmarshal(msg.Payload, &ep))
	return ep
}

func TestExternalMCPSendTaskMessage_AuthorizedSendAndExactReplayAfterRunning(t *testing.T) {
	h, repo, orch := newExternalMCPTestHarness(t, true)
	ctx := externalUserContext("user-owner")
	clientID := "11111111-2222-4333-8444-555555555555"

	resp, err := h.wsMCPSendTaskMessage(ctx, makeExternalSendMsg(t, "task-a", "sess-a1", "Reply exactly AE03_RESUME_OK.", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.MessageTypeResponse, resp.Type, string(resp.Payload))

	var first wsMCPSendTaskMessageResponse
	require.NoError(t, json.Unmarshal(resp.Payload, &first))
	require.Equal(t, "task-a", first.TaskID)
	require.Equal(t, "sess-a1", first.SessionID)
	require.Equal(t, clientID, first.MessageID)
	require.Equal(t, clientID, first.ClientMessageID)
	require.Equal(t, string(models.MessageAuthorUser), first.AuthorType)
	require.Equal(t, "user-owner", first.AuthorID)
	require.Equal(t, "accepted", first.Status)
	require.False(t, first.Replayed)

	select {
	case call := <-orch.promptCalls:
		require.Equal(t, "task-a", call.taskID)
		require.Equal(t, "sess-a1", call.sessionID)
		require.Equal(t, "Reply exactly AE03_RESUME_OK.", call.prompt)
	case <-time.After(time.Second):
		t.Fatal("expected async prompt dispatch")
	}

	// Session is now RUNNING; exact replay must still return the committed
	// receipt without dispatching a second prompt.
	resp2, err := h.wsMCPSendTaskMessage(ctx, makeExternalSendMsg(t, "task-a", "sess-a1", "Reply exactly AE03_RESUME_OK.", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.MessageTypeResponse, resp2.Type, string(resp2.Payload))

	var replay wsMCPSendTaskMessageResponse
	require.NoError(t, json.Unmarshal(resp2.Payload, &replay))
	require.Equal(t, "replayed", replay.Status)
	require.True(t, replay.Replayed)
	require.Equal(t, clientID, replay.MessageID)
	require.Equal(t, "task-a", replay.TaskID)
	require.Equal(t, "sess-a1", replay.SessionID)
	require.Equal(t, 1, repo.messageCount())
	require.Empty(t, orch.promptCalls)
}

func TestExternalMCPSendTaskMessage_RejectsNonExternalAndInSessionPrincipals(t *testing.T) {
	h, repo, orch := newExternalMCPTestHarness(t, false)
	msg := makeExternalSendMsg(t, "task-a", "sess-a1", "hello", "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")

	// Missing external MCP transport marker.
	noTransportCtx := authn.WithIdentity(context.Background(), authn.Identity{UserID: "user-owner", Role: authn.RoleMember})
	resp, err := h.wsMCPSendTaskMessage(noTransportCtx, msg)
	require.NoError(t, err)
	require.Equal(t, ws.ErrorCodeForbidden, decodeWSError(t, resp).Code)

	// In-session agent principal must never be allowed to call external operator send.
	inSessionCtx := mcpscope.WithPrincipal(externalUserContext("user-owner"), mcpscope.Principal{
		WorkspaceID:     "ws-a",
		CallerTaskID:    "task-a",
		CallerSessionID: "sess-a1",
		Surface:         mcpprofile.SurfaceKanbanTask,
	})
	resp, err = h.wsMCPSendTaskMessage(inSessionCtx, msg)
	require.NoError(t, err)
	require.Equal(t, ws.ErrorCodeForbidden, decodeWSError(t, resp).Code)

	require.Zero(t, repo.messageCount())
	require.Empty(t, orch.promptCalls)
}

func TestExternalMCPSendTaskMessage_EnforcesACLAndTaskSessionMatch(t *testing.T) {
	h, repo, orch := newExternalMCPTestHarness(t, false)

	// Unauthorized foreign user (ACL violation).
	foreignCtx := externalUserContext("user-attacker")
	resp, err := h.wsMCPSendTaskMessage(foreignCtx, makeExternalSendMsg(t, "task-a", "sess-a1", "hijack", "22222222-3333-4444-8555-666666666666"))
	require.NoError(t, err)
	ep := decodeWSError(t, resp)
	require.Contains(t, []string{ws.ErrorCodeForbidden, ws.ErrorCodeValidation}, ep.Code)

	// Authorized owner, but session_id belongs to task-b, not task-a.
	ownerCtx := externalUserContext("user-owner")
	resp, err = h.wsMCPSendTaskMessage(ownerCtx, makeExternalSendMsg(t, "task-a", "sess-b1", "mismatch", "33333333-4444-4555-8666-777777777777"))
	require.NoError(t, err)
	ep = decodeWSError(t, resp)
	require.Equal(t, ws.ErrorCodeValidation, ep.Code)
	require.Contains(t, ep.Message, "do not match")

	require.Zero(t, repo.messageCount())
	require.Empty(t, orch.promptCalls)
}

func TestExternalMCPSendTaskMessage_RejectsNonWaitingSessionStates(t *testing.T) {
	ownerCtx := externalUserContext("user-owner")
	for _, state := range []models.TaskSessionState{
		models.TaskSessionStateCreated,
		models.TaskSessionStateRunning,
		models.TaskSessionStateCompleted,
		models.TaskSessionStateFailed,
		models.TaskSessionStateCancelled,
	} {
		t.Run(string(state), func(t *testing.T) {
			h, repo, orch := newExternalMCPTestHarness(t, false)
			repo.setSessionState("sess-a1", state)

			resp, err := h.wsMCPSendTaskMessage(ownerCtx, makeExternalSendMsg(t, "task-a", "sess-a1", "follow up", "state-check-"+string(state)))
			require.NoError(t, err)
			ep := decodeWSError(t, resp)
			require.Equal(t, ws.ErrorCodeConflict, ep.Code)
			require.Contains(t, ep.Message, string(state))
			require.Zero(t, repo.messageCount())
			require.Empty(t, orch.promptCalls)
		})
	}
}

func TestExternalMCPSendTaskMessage_RejectsPayloadConflict(t *testing.T) {
	h, repo, orch := newExternalMCPTestHarness(t, false)
	ctx := externalUserContext("user-owner")
	clientID := "44444444-5555-4666-8777-888888888888"

	resp, err := h.wsMCPSendTaskMessage(ctx, makeExternalSendMsg(t, "task-a", "sess-a1", "first content", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.MessageTypeResponse, resp.Type, string(resp.Payload))
	<-orch.promptCalls

	// Same client_message_id with modified content -> CONFLICT.
	conflictContent, err := h.wsMCPSendTaskMessage(ctx, makeExternalSendMsg(t, "task-a", "sess-a1", "modified content", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.ErrorCodeConflict, decodeWSError(t, conflictContent).Code)

	// Same client_message_id on sibling session of same task -> CONFLICT.
	conflictSession, err := h.wsMCPSendTaskMessage(ctx, makeExternalSendMsg(t, "task-a", "sess-a2", "first content", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.ErrorCodeConflict, decodeWSError(t, conflictSession).Code)

	// Same client_message_id on different task -> CONFLICT.
	conflictTask, err := h.wsMCPSendTaskMessage(ctx, makeExternalSendMsg(t, "task-b", "sess-b1", "first content", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.ErrorCodeConflict, decodeWSError(t, conflictTask).Code)

	require.Equal(t, 1, repo.messageCount())
	require.Empty(t, orch.promptCalls)
}

func TestExternalMCPSendTaskMessage_ConcurrentDuplicateDeduplicates(t *testing.T) {
	h, repo, orch := newExternalMCPTestHarness(t, true)
	ctx := externalUserContext("user-owner")
	clientID := "55555555-6666-4777-8888-999999999999"

	const workers = 8
	start := make(chan struct{})
	results := make(chan wsMCPSendTaskMessageResponse, workers)
	errs := make(chan error, workers)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := h.wsMCPSendTaskMessage(ctx, makeExternalSendMsg(t, "task-a", "sess-a1", "concurrent test", clientID))
			if err != nil {
				errs <- err
				return
			}
			if resp.Type != ws.MessageTypeResponse {
				errs <- fmt.Errorf("unexpected error payload: %s", string(resp.Payload))
				return
			}
			var decoded wsMCPSendTaskMessageResponse
			if err := json.Unmarshal(resp.Payload, &decoded); err != nil {
				errs <- err
				return
			}
			results <- decoded
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	accepted, replayed := 0, 0
	for r := range results {
		require.Equal(t, clientID, r.MessageID)
		if r.Replayed {
			replayed++
		} else {
			accepted++
		}
	}
	require.Equal(t, 1, accepted)
	require.Equal(t, workers-1, replayed)
	require.Equal(t, 1, repo.messageCount())

	select {
	case <-orch.promptCalls:
	case <-time.After(time.Second):
		t.Fatal("expected single prompt dispatch")
	}
	time.Sleep(30 * time.Millisecond)
	require.Empty(t, orch.promptCalls, "duplicate concurrent requests must not dispatch a second prompt")
}

func TestExternalMCPGetTaskMessageStatus_TimeoutRecoveryReadback(t *testing.T) {
	h, repo, orch := newExternalMCPTestHarness(t, true)
	ctx := externalUserContext("user-owner")
	clientID := "66666666-7777-4888-8999-aaaaaaaaaaaa"

	// Before send: not_found + retry_safe=true when WAITING_FOR_INPUT.
	resp, err := h.wsMCPGetTaskMessageStatus(ctx, makeExternalStatusMsg(t, "task-a", "sess-a1", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.MessageTypeResponse, resp.Type, string(resp.Payload))
	var before wsMCPGetTaskMessageStatusResponse
	require.NoError(t, json.Unmarshal(resp.Payload, &before))
	require.False(t, before.Found)
	require.Equal(t, "not_found", before.Status)
	require.True(t, before.RetrySafe)
	require.Equal(t, string(models.TaskSessionStateWaitingForInput), before.SessionState)

	// Commit message (simulating caller losing HTTP response after timeout).
	sendResp, err := h.wsMCPSendTaskMessage(ctx, makeExternalSendMsg(t, "task-a", "sess-a1", "secret prompt text", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.MessageTypeResponse, sendResp.Type)
	<-orch.promptCalls

	// Readback confirms commit without echoing prompt content or dispatching again.
	afterResp, err := h.wsMCPGetTaskMessageStatus(ctx, makeExternalStatusMsg(t, "task-a", "sess-a1", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.MessageTypeResponse, afterResp.Type, string(afterResp.Payload))
	require.NotContains(t, string(afterResp.Payload), "secret prompt text")
	var after wsMCPGetTaskMessageStatusResponse
	require.NoError(t, json.Unmarshal(afterResp.Payload, &after))
	require.True(t, after.Found)
	require.Equal(t, "committed", after.Status)
	require.Equal(t, clientID, after.MessageID)
	require.Equal(t, 1, after.PromptIndex)
	require.False(t, after.RetrySafe)
	require.Equal(t, string(models.TaskSessionStateRunning), after.SessionState)

	// Checking the same client_message_id against a different session reports conflict.
	otherResp, err := h.wsMCPGetTaskMessageStatus(ctx, makeExternalStatusMsg(t, "task-a", "sess-a2", clientID))
	require.NoError(t, err)
	var other wsMCPGetTaskMessageStatusResponse
	require.NoError(t, json.Unmarshal(otherResp.Payload, &other))
	require.False(t, other.Found)
	require.Equal(t, "conflict", other.Status)
	require.False(t, other.RetrySafe)

	// Unauthorized caller cannot read status.
	deniedResp, err := h.wsMCPGetTaskMessageStatus(externalUserContext("user-attacker"), makeExternalStatusMsg(t, "task-a", "sess-a1", clientID))
	require.NoError(t, err)
	require.Equal(t, ws.MessageTypeError, deniedResp.Type)

	require.Equal(t, 1, repo.messageCount())
	require.Empty(t, orch.promptCalls)
}
