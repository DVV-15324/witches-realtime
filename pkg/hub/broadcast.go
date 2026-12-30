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
		"[BROADCAST] ROUTING | target=%s channel=%s except=%s",
		msg.Target,
		msg.Channel,
		msg.Except,
	))
	if msg.Target != "" {
		if msg.Channel != "" {
			h.broadcastToConnectionChannel(
				msg.Target,
				msg.Channel,
				data,
			)
		} else {
			h.broadcastToConnectionID(msg.Target, data)
		}
		return
	}
	if msg.Channel != "" {
		if msg.Except != "" {
			h.broadcastChannelExcept(msg.Channel, msg.Except, data)
		} else {
			h.broadcastChannel(msg.Channel, data)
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

func (h *Hub) broadcastChannel(channel string, data []byte) {
	h.mu.RLock()
	set := h.channels[channel]
	clients := make([]types.IClient, 0, len(set))
	for _, c := range set {
		clients = append(clients, c)
	}
	h.mu.RUnlock()
	for _, c := range clients {
		_ = c.Send(data)
	}
}

func (h *Hub) broadcastChannelExcept(channel, exceptConnectionID string, data []byte) {
	h.mu.RLock()
	set := h.channels[channel]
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
func (h *Hub) broadcastToConnectionChannel(
	connectionID string,
	channel string,
	data []byte,
) {
	h.mu.RLock()

	connectionClients := h.byConnectionID[connectionID]
	channelClients := h.channels[channel]

	targets := make([]types.IClient, 0)

	for clientID, c := range connectionClients {
		if _, subscribed := channelClients[clientID]; subscribed {
			targets = append(targets, c)
		}
	}

	h.mu.RUnlock()

	for _, c := range targets {
		_ = c.Send(data)
	}
}
