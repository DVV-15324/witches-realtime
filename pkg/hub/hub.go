package hub

import (
	"fmt"
	"sync"
	"time"

	"github.com/DVV-15324/witches-realtime/pkg/types"
)

type registerReq struct {
	client   types.IClient
	channels []string
}

type Options struct {
	EnableQueue      bool
	BroadcastWorkers int
}

type Hub struct {
	mu sync.RWMutex

	clients        map[string]types.IClient
	byConnectionID map[string]map[string]types.IClient
	channels       map[string]map[string]types.IClient

	logger types.ILogger

	register   chan registerReq
	unregister chan types.IClient
	broadcast  chan []byte

	stop     chan struct{}
	stopOnce sync.Once

	// Broadcast worker pool
	enableQueue      bool
	broadcastWorkers int
	workerWG         sync.WaitGroup

	pushMu  sync.RWMutex
	stopped bool
}

func New(logger types.ILogger) *Hub {
	return NewWithOptions(logger, Options{})
}

func NewWithOptions(logger types.ILogger, opts Options) *Hub {
	workers := opts.BroadcastWorkers
	if workers <= 0 {
		workers = 4
	}

	return &Hub{
		clients:        make(map[string]types.IClient),
		byConnectionID: make(map[string]map[string]types.IClient),
		channels:       make(map[string]map[string]types.IClient),

		logger: logger,

		register:   make(chan registerReq, 256),
		unregister: make(chan types.IClient, 256),
		broadcast:  make(chan []byte, 4096),

		stop: make(chan struct{}),

		enableQueue:      opts.EnableQueue,
		broadcastWorkers: workers,
	}
}
func (h *Hub) registerClient(c types.IClient, channels []string) {
	clientID := c.ID()
	connectionID := c.ConnectionID()

	h.clients[clientID] = c

	if h.byConnectionID[connectionID] == nil {
		h.byConnectionID[connectionID] = make(map[string]types.IClient)
	}

	h.byConnectionID[connectionID][clientID] = c

	for _, channel := range channels {
		if h.channels[channel] == nil {
			h.channels[channel] = make(map[string]types.IClient)
		}

		h.channels[channel][clientID] = c
	}

	h.logger.Info(fmt.Sprintf(
		"client registered: connectionID=%s client=%s channel=%v",
		connectionID,
		clientID,
		channels,
	))
}

func (h *Hub) unregisterClient(c types.IClient) {
	clientID := c.ID()
	connectionID := c.ConnectionID()

	delete(h.clients, clientID)

	if connectionClients := h.byConnectionID[connectionID]; connectionClients != nil {
		delete(connectionClients, clientID)

		if len(connectionClients) == 0 {
			delete(h.byConnectionID, connectionID)
		}
	}

	for channel, channelClients := range h.channels {
		delete(channelClients, clientID)

		if len(channelClients) == 0 {
			delete(h.channels, channel)
		}
	}

	h.logger.Info(fmt.Sprintf(
		"client unregistered: connectionID=%s client=%s",
		connectionID,
		clientID,
	))
}
func (h *Hub) Register(c types.IClient, channels []string) {
	h.register <- registerReq{client: c, channels: channels}
}

func (h *Hub) Unregister(c types.IClient) { h.unregister <- c }

func (h *Hub) PushBroadcast(data []byte) {
	payload := append([]byte(nil), data...)

	h.pushMu.RLock()
	defer h.pushMu.RUnlock()

	if h.stopped {
		h.logger.Warn("broadcast rejected: hub stopped")
		return
	}

	select {
	case h.broadcast <- payload:
		h.logger.Info(fmt.Sprintf(
			"[QUEUE] ENQUEUED | queue=%d/%d | payload=%s",
			len(h.broadcast),
			cap(h.broadcast),
			string(payload),
		))

	default:
		h.logger.Warn(fmt.Sprintf(
			"[QUEUE] FULL | queue=%d/%d | message dropped",
			len(h.broadcast),
			cap(h.broadcast),
		))
	}
}

func (h *Hub) Stop() {
	h.stopOnce.Do(func() {
		h.pushMu.Lock()
		h.stopped = true
		close(h.stop)
		h.pushMu.Unlock()
	})
}

func (h *Hub) Run() {
	h.logger.Info("hub started")

	broadcastCh := h.broadcast

	if h.enableQueue {
		broadcastCh = nil
		h.startBroadcastWorkers()
	}

	defer func() {
		if h.enableQueue {
			h.workerWG.Wait()
		}

		h.cleanup()
		h.logger.Info("hub stopped")
	}()

	for {
		select {
		case <-h.stop:
			return

		case req := <-h.register:
			h.mu.Lock()
			h.registerClient(req.client, req.channels)
			h.mu.Unlock()

		case c := <-h.unregister:
			h.mu.Lock()
			h.unregisterClient(c)
			h.mu.Unlock()

		case data := <-broadcastCh:
			h.handleBroadcast(data)
		}
	}
}

func (h *Hub) cleanup() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range h.clients {
		_ = c.Close()
	}
	h.clients = make(map[string]types.IClient)
	h.byConnectionID = make(map[string]map[string]types.IClient)
	h.channels = make(map[string]map[string]types.IClient)
}

func (h *Hub) JoinChannel(connectionID, channel string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.channels[channel] == nil {
		h.channels[channel] = make(map[string]types.IClient)
	}
	for _, c := range h.byConnectionID[connectionID] {
		h.channels[channel][c.ID()] = c
	}
}

func (h *Hub) LeaveRoom(connectionID, channel string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if set := h.channels[channel]; set != nil {
		for _, c := range h.byConnectionID[connectionID] {
			delete(set, c.ID())
		}
		if len(set) == 0 {
			delete(h.channels, channel)
		}
	}
}
func (h *Hub) startBroadcastWorkers() {
	for i := 0; i < h.broadcastWorkers; i++ {
		h.workerWG.Add(1)

		go func(workerID int) {
			defer h.workerWG.Done()

			h.logger.Info(fmt.Sprintf(
				"[WORKER %d] STARTED",
				workerID,
			))

			process := func(data []byte) {
				h.logger.Info(fmt.Sprintf(
					"[WORKER %d] RECEIVED | payload=%s",
					workerID,
					string(data),
				))

				h.handleBroadcast(data)
				time.Sleep(500 * time.Millisecond)
				h.logger.Info(fmt.Sprintf(
					"[WORKER %d] COMPLETED",
					workerID,
				))
			}

			for {
				select {
				case data := <-h.broadcast:
					process(data)

				case <-h.stop:
					for {
						select {
						case data := <-h.broadcast:
							process(data)

						default:
							h.logger.Info(fmt.Sprintf(
								"[WORKER %d] STOPPED",
								workerID,
							))
							return
						}
					}
				}
			}
		}(i)
	}
}
