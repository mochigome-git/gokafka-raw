package realtime

import (
	"context"
	"encoding/json"
	"fmt"
	"gokafka-raw/internal/db"
	"time"

	"github.com/gorilla/websocket"
)

// Keepalive: the server pings every pingPeriod; a client that sends
// nothing (not even the automatic pong browsers/libraries reply with)
// for pongWait is considered dead and its connection is closed, so
// half-open connections don't pile up.
const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 50 * time.Second // must be < pongWait
)

type Client struct {
	conn     *websocket.Conn
	send     chan []byte
	userID   string
	tenantID string
	hub      *Hub
	DBMgr    *db.DBManager
}

func NewClient(conn *websocket.Conn, hub *Hub, userID, tenantID string) *Client {
	return &Client{
		conn:     conn,
		send:     make(chan []byte, 256),
		hub:      hub,
		userID:   userID,
		tenantID: tenantID,
	}
}

type SubscribeMessage struct {
	Action     string   `json:"action"`
	DeviceIDs  []string `json:"device_ids,omitempty"`
	MachineIDs []string `json:"machine_ids,omitempty"`
}

// allowed reports whether this client's tenant owns the id. Without a
// DB manager (tests) it falls back to the hub's default.
func (c *Client) allowed(id string) bool {
	if c.DBMgr == nil {
		return c.hub.IsDeviceAllowed(c.tenantID, id)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ok, err := db.DeviceBelongsToTenant(ctx, c.DBMgr.Pool(), c.tenantID, id)
	if err != nil {
		c.hub.logger.Warnw("subscribe: ownership check failed, denying", "user_id", c.userID, "id", id, "error", err)
		return false
	}
	return ok
}

func (c *Client) ReadPump() {
	defer func() {
		fmt.Println("ReadPump exiting for user:", c.userID)
		c.hub.Unsubscribe(c)
		c.conn.Close()
	}()

	extend := func() { _ = c.conn.SetReadDeadline(time.Now().Add(pongWait)) }
	extend()
	c.conn.SetPongHandler(func(string) error { extend(); return nil })

	for {
		_, msg, err := c.conn.ReadMessage()
		if err != nil {
			c.hub.logger.Warnw("ReadMessage error", "error", err)
			break
		}
		extend()

		var req SubscribeMessage
		if err := json.Unmarshal(msg, &req); err != nil {
			c.hub.logger.Warnw("JSON unmarshal error", "error", err)
			continue
		}

		if req.Action == "subscribe" {
			// merge device_ids + machine_ids as keys
			allIDs := append([]string{}, req.DeviceIDs...)
			allIDs = append(allIDs, req.MachineIDs...)

			for _, id := range allIDs {
				// use id directly for subscription, could be device or machine
				if !c.allowed(id) {
					fmt.Println("❌ Not allowed:", "userID", c.userID, "id", id)
					continue
				}

				fmt.Println("🟢 Subscribing to:", "userID", c.userID, "id", id)
				c.hub.Subscribe(SubscriptionKey{
					TenantID: c.tenantID,
					DeviceID: id, // keep field name as "DeviceID" internally
				}, c)
			}
		} else {
			c.hub.logger.Errorw("Unknown action", "action", req.Action)
		}
	}
}

func (c *Client) WritePump() {
	fmt.Println("🟢 WritePump started for user:", c.userID)
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close() // unblocks ReadPump if the write side failed first
		c.hub.logger.Info("WritePump exiting")
	}()

	for {
		select {
		case msg, ok := <-c.send:
			if !ok {
				return // ServeWS closed the channel after disconnect
			}
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				c.hub.logger.Errorw("WriteMessage error", "error", err)
				c.drain()
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.drain()
				return
			}
		}
	}
}

// drain discards queued messages until ServeWS closes c.send, so a
// broadcaster can never block on (or race with) a dead client.
func (c *Client) drain() {
	go func() {
		for range c.send {
		}
	}()
}
