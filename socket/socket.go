package socket

import (
	"fmt"
	"log"
	"net/http"
	"openfield/db"
	"sync"

	socketio "github.com/googollee/go-socket.io"
	"github.com/googollee/go-socket.io/engineio"
	"github.com/googollee/go-socket.io/engineio/transport"
	"github.com/googollee/go-socket.io/engineio/transport/polling"
	"github.com/googollee/go-socket.io/engineio/transport/websocket"
)

func SocketServer(mongoDb *db.MongoClient) *socketio.Server {

	var (
		conns   = make(map[string]socketio.Conn)
		connsMu sync.RWMutex
	)

	// allow all origins
	var allowOriginFunc = func(r *http.Request) bool {
		return true
	}

	// server := socketio.NewServer(nil)
	server := socketio.NewServer(&engineio.Options{
		Transports: []transport.Transport{
			&polling.Transport{
				CheckOrigin: allowOriginFunc,
			},
			&websocket.Transport{
				CheckOrigin: allowOriginFunc,
			},
		},
	})

	server.OnConnect("/", func(s socketio.Conn) error {
		fmt.Println("connection")
		// connsMu.Lock()
		s.SetContext("")
		sId := s.ID()
		conns[sId] = s
		// connsMu.Unlock()
		return nil
	})

	var sendSocketToAll = func(event string, data db.SocketResMsg) error {
		connsMu.RLock()
		for _, conn := range conns {
			conn.Emit(event, data)
		}
		connsMu.RUnlock()
		return nil
	}

	// var sendSocketToAllForPrice = func(event string, data string) error {
	// 	connsMu.RLock()
	// 	for _, conn := range conns {
	// 		conn.Emit(event, data)
	// 	}
	// 	connsMu.RUnlock()
	// 	return nil
	// }

	server.OnEvent("/", "order", func(s socketio.Conn, order db.OrderEvent) {
		fmt.Println("order event receieved")

		if err := db.HandleOrder(mongoDb, order, sendSocketToAll); err != nil {
			fmt.Println(err)
		}

		// var err error
		// if order.OrderType == "BUY" {
		// 	err = db.HandleAskOrder(mongoDb, order, sendSocketToAll)
		// } else {
		// 	err = db.HandleBidOrder(mongoDb, order, sendSocketToAll)
		// }

		// if err != nil {
		// 	fmt.Println(err)
		// }
		fmt.Println("Message from saved!")
		// sendSocketToAllForPrice("response", "Message executed successfully!")
	})

	server.OnError("/", func(s socketio.Conn, e error) {
		log.Printf("Socket error: %v", e)
	})

	server.OnDisconnect("/", func(s socketio.Conn, reason string) {
		// connsMu.Lock()
		sId := s.ID()
		if _, ok := conns[sId]; !ok {
			delete(conns, sId)
		}
		log.Printf("Client disconnected: %s, reason: %s", sId, reason)
		// connsMu.Unlock()
	})

	// --------------------------
	// Mount Socket.IO handler
	// --------------------------
	go func() {
		if err := server.Serve(); err != nil {
			log.Fatalf("SocketIO listen error: %v", err)
		}
	}()
	// defer server.Close()

	// http.Handle("/socket.io/", server)

	return server
}
