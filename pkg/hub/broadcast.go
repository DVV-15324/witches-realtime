package hub

import (
	"fmt"
	"github.com/DVV-15324/witches-realtime/pkg/model"
	"github.com/DVV-15324/witches-realtime/pkg/types"
)

func (h *Hub) handleBroadcast(data []byte) {
	h.logger.Info(fmt.Sprintf(
		"[BROADCAST] PROCESSING | payload=%s",
		string(data),
	))
	msg, err := model.FromJSON(data)
	if err != nil {
		h.logger.Error(fmt.Sprintf("parse broadcast: %v", err))
		return
	}
	h.logger.Info(fmt.Sprintf(
		"[BROADCAST] ROUTING | target=%s room=%s except=%s",
		msg.TargetID,
		msg.RoomID,
		msg.Except,
	))
	if msg.TargetID != "" {
		h.broadcastToConnectionID(msg.TargetID, data)
		return
	}
	if msg.RoomID != "" {
		if msg.Except != "" {
			h.broadcastRoomExcept(msg.RoomID, msg.Except, data)
		} else {
			h.broadcastRoom(msg.RoomID, data)
		}
		return
	}
	if msg.Except != "" {
		h.broadcastAllExcept(msg.Except, data)
	} else {
		h.broadcastAll(data)
	}
}

func (h *Hub) broadcastToConnectionID(connectionID string, data []byte) {
	h.mu.RLock()
	clients := h.byConnectionID[connectionID]
	targets := make([]types.IClient, 0, len(clients))
	for _, c := range clients {
		targets = append(targets, c)
	}
	h.mu.RUnlock()
	for _, c := range targets {
		_ = c.Send(data)
	}
}

func (h *Hub) broadcastAll(data []byte) {
	h.mu.RLock()
	clients := make([]types.IClient, 0, len(h.clients))
	for _, c := range h.clients {
		clients = append(clients, c)
	}
	h.mu.RUnlock()
	for _, c := range clients {
		_ = c.Send(data)
	}
}

func (h *Hub) broadcastAllExcept(exceptConnectionID string, data []byte) {
	h.mu.RLock()
	clients := make([]types.IClient, 0, len(h.clients))
	for _, c := range h.clients {
		if c.ConnectionID() != exceptConnectionID {
			clients = append(clients, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range clients {
		_ = c.Send(data)
	}
}

func (h *Hub) broadcastRoom(roomID string, data []byte) {
	h.mu.RLock()
	set := h.rooms[roomID]
	clients := make([]types.IClient, 0, len(set))
	for _, c := range set {
		clients = append(clients, c)
	}
	h.mu.RUnlock()
	for _, c := range clients {
		_ = c.Send(data)
	}
}

func (h *Hub) broadcastRoomExcept(roomID, exceptConnectionID string, data []byte) {
	h.mu.RLock()
	set := h.rooms[roomID]
	clients := make([]types.IClient, 0, len(set))
	for _, c := range set {
		if c.ConnectionID() != exceptConnectionID {
			clients = append(clients, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range clients {
		_ = c.Send(data)
	}
}
