package main

import (
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
)

// Message represents a single message passed between users via the server.
type Message struct {
	From    int
	ToUser  int
	Content int // sequential message number
}

// sendReq is a send request placed by a user into the server channel.
type sendReq struct {
	msg         Message
	deliveredCh chan struct{} // ACK channel — server signals delivery completion
}

var consoleMu sync.Mutex

func log(s string) {
	consoleMu.Lock()
	fmt.Println(s)
	consoleMu.Unlock()
}

func main() {
	N := 5
	M := 5

	if len(os.Args) > 1 {
		if v, err := strconv.Atoi(os.Args[1]); err == nil {
			N = v
		}
	}
	if len(os.Args) > 2 {
		if v, err := strconv.Atoi(os.Args[2]); err == nil {
			M = v
		}
	}

	serverCh := make(chan sendReq)           // unbuffered — sender blocks until server receives
	receiverChs := make([]chan Message, N+1) // per-user delivery channels, indexed 1..N
	finishChs := make([]chan struct{}, N+1)  // signals receiver goroutines to stop

	for i := 1; i <= N; i++ {
		receiverChs[i] = make(chan Message)   // unbuffered — rendezvous delivery
		finishChs[i] = make(chan struct{}, 1) // buffered 1 — main never blocks on send
	}

	var deliveredMu sync.Mutex
	delivered := 0
	incDelivered := func() int {
		deliveredMu.Lock()
		defer deliveredMu.Unlock()
		delivered++
		return delivered
	}

	var receivedMu = make([]*sync.Mutex, N+1)
	received := make([]int, N+1)
	for i := 1; i <= N; i++ {
		receivedMu[i] = &sync.Mutex{}
	}
	incReceived := func(id int) {
		receivedMu[id].Lock()
		received[id]++
		receivedMu[id].Unlock()
	}

	var allSent sync.WaitGroup
	var allReceived sync.WaitGroup
	allSent.Add(N)
	allReceived.Add(N)

	// SERVER goroutine — receives requests and delivers messages one at a time.
	go func() {
		log("[SERVER] Started.")
		for req := range serverCh {
			cur := req.msg
			log(fmt.Sprintf("[SERVER] U%d -> U%d  (msg #%d) | delivering...", cur.From, cur.ToUser, cur.Content))

			// Blocks until receiver accepts — zero-buffer rendezvous.
			receiverChs[cur.ToUser] <- cur

			d := incDelivered()
			log(fmt.Sprintf("[SERVER] ACK U%d -> U%d msg #%d | total: %d", cur.From, cur.ToUser, cur.Content, d))

			req.deliveredCh <- struct{}{} // unblock the sender
		}
	}()

	// USER goroutines — one per user.
	// Each spawns an inner goroutine for receiving so that sending and receiving
	// are independent and cannot deadlock each other.
	for i := 1; i <= N; i++ {
		id := i // capture loop variable
		go func() {
			log(fmt.Sprintf("[U%d] Started.", id))

			// Inner goroutine: handle incoming messages.
			go func() {
				for {
					select {
					case msg := <-receiverChs[id]:
						log(fmt.Sprintf("[U%d] Received from U%d  (msg #%d)", id, msg.From, msg.Content))
						incReceived(id)
					case <-finishChs[id]:
						log(fmt.Sprintf("[U%d] Receiver done.", id))
						allReceived.Done()
						return
					}
				}
			}()

			// Outer goroutine: send M messages sequentially.
			rng := rand.New(rand.NewSource(int64(id)))
			for j := 1; j <= M; j++ {
				target := rng.Intn(N) + 1
				deliveredCh := make(chan struct{}, 1)
				msg := Message{From: id, ToUser: target, Content: j}

				log(fmt.Sprintf("[U%d] Sending msg #%d -> U%d | waiting for ACK...", id, j, target))

				serverCh <- sendReq{msg: msg, deliveredCh: deliveredCh}
				<-deliveredCh // wait for server ACK

				log(fmt.Sprintf("[U%d] ACK (msg #%d).", id, j))
			}

			log(fmt.Sprintf("[U%d] Done sending.", id))
			allSent.Done()
		}()
	}

	// MAIN coordination
	allSent.Wait()
	log("[MAIN] All users done sending. Shutting down...")

	close(serverCh) // causes the server's range loop to exit

	for i := 1; i <= N; i++ {
		finishChs[i] <- struct{}{} // signal each receiver goroutine to stop
	}

	allReceived.Wait()

	fmt.Println()
	log("=== SUMMARY ===")
	log(fmt.Sprintf("Users             : %d", N))
	log(fmt.Sprintf("Messages per user : %d", M))
	log(fmt.Sprintf("Total sent        : %d", N*M))
	log(fmt.Sprintf("Total delivered   : %d", delivered))
	fmt.Println()
	for i := 1; i <= N; i++ {
		log(fmt.Sprintf("  U%d  received: %d", i, received[i]))
	}
}
