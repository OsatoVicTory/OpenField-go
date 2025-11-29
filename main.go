package main

import (
	"fmt"
	"log"
	"net/http"
	"openfield/db"

	"openfield/socket"
	"openfield/utils"
)

func main() {

	// --------------------------
	// Connect to MongoDB
	// --------------------------
	uri := utils.GetEnv("MONGODB_URI", "")
	if uri == "" {
		log.Fatal("No mongodb uri")
	}

	mongoDbClient, err := db.NewMongoClient(uri)
	if err != nil {
		fmt.Println(err)
	}
	defer db.ServerDisconnect(*mongoDbClient)

	// activate and run socket server
	s := socket.SocketServer(mongoDbClient)

	defer s.Close()

	http.Handle("/socket.io/", s)

	// http.Handle("/socket.io/", server)
	http.Handle("/", http.FileServer(http.Dir("static")))
	// http.Handle("/", http.FileServer(http.Dir("./public")))

	log.Println("✅ Server started at :5000")
	log.Fatal(http.ListenAndServe(":5000", nil))
}
