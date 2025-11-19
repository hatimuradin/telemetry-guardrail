package domain

import (
	"context"
	"encoding/json"
	"log"
	"os/exec"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

type Command struct {
	Type      string `json:"type"`
	ServiceID string `json:"service_id"`
	Reason    string `json:"reason"`
}

type Supervisor struct {
	Reader       *kafka.Reader
	Repo         *SupervisorRepo
	FailureMap   map[string][]time.Time
	FailureMutex sync.Mutex
	K            int
	Window       time.Duration
}

// NewSupervisor is the only constructor you need
func NewSupervisor(brokers []string, topic, group string, repo *SupervisorRepo, maxFailures int, window time.Duration) *Supervisor {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: group,
	})

	return &Supervisor{
		Reader:     reader,
		Repo:       repo,
		FailureMap: make(map[string][]time.Time),
		K:          maxFailures,
		Window:     window,
	}
}

// Start both loops: command consumer + health loop
func (s *Supervisor) Start(ctx context.Context) {
	go s.healthLoop(ctx)

	for {
		msg, err := s.Reader.ReadMessage(ctx)
		if err != nil {
			log.Println("[supervisor] Kafka read error:", err)
			continue
		}

		var cmd Command
		if err := json.Unmarshal(msg.Value, &cmd); err != nil {
			log.Println("[supervisor] JSON unmarshal error:", err)
			continue
		}

		switch cmd.Type {
		case "PAUSE":
			s.handlePause(ctx, cmd.ServiceID, cmd.Reason)
		case "RESUME":
			s.handleResume(ctx, cmd.ServiceID)
		}
	}
}

func (s *Supervisor) handlePause(ctx context.Context, serviceID, reason string) {
	log.Printf("[supervisor] PAUSE command for %s (%s)", serviceID, reason)

	if err := s.Repo.MarkPause(ctx, serviceID, reason); err != nil {
		log.Println("DB update error:", err)
	}

	_ = exec.Command("docker", "stop", serviceID).Run()
}

func (s *Supervisor) handleResume(ctx context.Context, serviceID string) {
	log.Printf("[supervisor] RESUME command for %s", serviceID)

	if err := s.Repo.MarkResume(ctx, serviceID); err != nil {
		log.Println("DB update error:", err)
	}

	_ = exec.Command("docker", "start", serviceID).Run()
}

func (s *Supervisor) healthLoop(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkHealth(ctx)
		}
	}
}

func (s *Supervisor) checkHealth(ctx context.Context) {
	services, _ := s.Repo.GetAllServices(ctx)

	for _, svc := range services {
		status, _ := s.Repo.GetStatus(ctx, svc)
		if status == "PAUSED" {
			continue
		}

		cmd := exec.Command("docker", "inspect", "-f", "{{.State.Running}}", "mock-service")
		out, err := cmd.Output()
		running := (err == nil && string(out) == "true\n")

		if running {
			continue
		}

		s.recordFailure(svc)
		failures := s.failureCount(svc)

		if failures > s.K {
			log.Printf("[supervisor] service %s flapping → auto PAUSE", svc)
			s.handlePause(ctx, svc, "flapping detected")
			continue
		}

		backoff := time.Duration(failures*failures) * time.Second
		log.Printf("[supervisor] restarting %s (backoff %v)", svc, backoff)

		time.Sleep(backoff)
		_ = exec.Command("docker", "start", "mock-service").Run()
	}
}

func (s *Supervisor) recordFailure(serviceID string) {
	s.FailureMutex.Lock()
	defer s.FailureMutex.Unlock()

	s.FailureMap[serviceID] = append(s.FailureMap[serviceID], time.Now())
}

func (s *Supervisor) failureCount(serviceID string) int {
	s.FailureMutex.Lock()
	defer s.FailureMutex.Unlock()

	now := time.Now()
	valid := []time.Time{}

	for _, t := range s.FailureMap[serviceID] {
		if now.Sub(t) <= s.Window {
			valid = append(valid, t)
		}
	}

	s.FailureMap[serviceID] = valid
	return len(valid)
}
