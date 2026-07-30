package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/oreoluwa-bs/t5/coordinator"
)

func main() {
	addr := flag.String("addr", ":8000", "port")
	peersStr := flag.String("peers", ":8001,:8002", "list of peers")
	flag.Parse()

	peersList := strings.Split(*peersStr, ",")

	l := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{}))
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		l.Info("Hello")
		w.Write([]byte("hello"))
	})

	// oh := handlers.NewObject(l)
	cord := coordinator.NewCordinator(*addr, peersList)

	mux.Handle("/object/{key}", cord)

	s := http.Server{
		Addr:         *addr,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		err := s.ListenAndServe()
		if err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	sig := <-sigChan
	log.Println("Received terminate, graceful shutdown", sig)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s.Shutdown(ctx)

}
