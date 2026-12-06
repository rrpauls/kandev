package mcp

import (
	"context"
	"encoding/json"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"

	ws "github.com/kandev/kandev/pkg/websocket"
)

// registerExternalTaskMessageTools registers operator-facing same-session
// follow-up messaging and read-only status lookup exclusively on the external
// MCP surface. Peer task-to-task messaging (message_task_kandev) stays on
// SurfaceKanbanTask so sender identity and privilege boundaries never mix.
func (s *Server) registerExternalTaskMessageTools() {
	s.mcpServer.AddTool(
		mcp.NewTool("send_task_message_kandev",
			mcp.WithDescription(`Send a follow-up operator message to an existing WAITING_FOR_INPUT task session without creating a new session.

Preserves task_id, session_id, and conversation history. Requires a caller-generated client_message_id (UUID recommended) for idempotency: retrying with the exact same (task_id, session_id, content, client_message_id) replays the recorded receipt without starting a second turn; reusing client_message_id with a different payload is rejected with CONFLICT. After a timeout or uncertain outcome, call get_task_message_status_kandev and inspect get_task_conversation_kandev before deciding whether to retry with the same client_message_id.`),
			mcp.WithReadOnlyHintAnnotation(false),
			mcp.WithDestructiveHintAnnotation(false),
			mcp.WithIdempotentHintAnnotation(true),
			mcp.WithOpenWorldHintAnnotation(false),
			mcp.WithString(mcpKeyTaskID, mcp.Required(), mcp.Description("Target task UUID.")),
			mcp.WithString("session_id", mcp.Required(), mcp.Description("Existing session UUID belonging to task_id and currently in WAITING_FOR_INPUT state.")),
			mcp.WithString("content", mcp.Required(), mcp.Description("Follow-up message content to deliver to the session.")),
			mcp.WithString("client_message_id", mcp.Required(), mcp.Description("Caller-generated idempotency key (1-128 chars: letters, digits, '.', '_', ':', '-'; UUID v4 recommended).")),
		),
		s.wrapHandler("send_task_message_kandev", s.externalSendTaskMessageHandler()),
	)
	s.mcpServer.AddTool(
		mcp.NewTool("get_task_message_status_kandev",
			mcp.WithDescription(`Read-only status lookup for a send_task_message_kandev operation by (task_id, session_id, client_message_id).

Performs no dispatch and never echoes message content. Use after a timeout or uncertain outcome (alongside get_task_conversation_kandev) to check whether client_message_id committed before retrying.`),
			mcp.WithReadOnlyHintAnnotation(true),
			mcp.WithDestructiveHintAnnotation(false),
			mcp.WithIdempotentHintAnnotation(true),
			mcp.WithOpenWorldHintAnnotation(false),
			mcp.WithString(mcpKeyTaskID, mcp.Required(), mcp.Description("Target task UUID.")),
			mcp.WithString("session_id", mcp.Required(), mcp.Description("Target session UUID belonging to task_id.")),
			mcp.WithString("client_message_id", mcp.Required(), mcp.Description("The same client_message_id supplied to send_task_message_kandev.")),
		),
		s.wrapHandler("get_task_message_status_kandev", s.externalGetTaskMessageStatusHandler()),
	)
}

func (s *Server) externalSendTaskMessageHandler() server.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		taskID, err := req.RequireString(mcpKeyTaskID)
		if err != nil {
			return mcp.NewToolResultError("task_id is required"), nil
		}
		sessionID, err := req.RequireString("session_id")
		if err != nil {
			return mcp.NewToolResultError("session_id is required"), nil
		}
		content, err := req.RequireString("content")
		if err != nil {
			return mcp.NewToolResultError("content is required"), nil
		}
		clientMessageID, err := req.RequireString("client_message_id")
		if err != nil {
			return mcp.NewToolResultError("client_message_id is required"), nil
		}
		payload := map[string]interface{}{
			mcpKeyTaskID:        taskID,
			"session_id":        sessionID,
			"content":           content,
			"client_message_id": clientMessageID,
		}
		var result map[string]interface{}
		if err := s.backend.RequestPayload(ctx, ws.ActionMCPSendTaskMessage, payload, &result); err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		data, _ := json.MarshalIndent(result, "", "  ")
		return mcp.NewToolResultText(string(data)), nil
	}
}

func (s *Server) externalGetTaskMessageStatusHandler() server.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		taskID, err := req.RequireString(mcpKeyTaskID)
		if err != nil {
			return mcp.NewToolResultError("task_id is required"), nil
		}
		sessionID, err := req.RequireString("session_id")
		if err != nil {
			return mcp.NewToolResultError("session_id is required"), nil
		}
		clientMessageID, err := req.RequireString("client_message_id")
		if err != nil {
			return mcp.NewToolResultError("client_message_id is required"), nil
		}
		payload := map[string]interface{}{
			mcpKeyTaskID:        taskID,
			"session_id":        sessionID,
			"client_message_id": clientMessageID,
		}
		var result map[string]interface{}
		if err := s.backend.RequestPayload(ctx, ws.ActionMCPGetTaskMessageStatus, payload, &result); err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		data, _ := json.MarshalIndent(result, "", "  ")
		return mcp.NewToolResultText(string(data)), nil
	}
}
