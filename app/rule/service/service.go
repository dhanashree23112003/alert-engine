// Package service creates, lists and deletes rules.
package service

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"alert-engine/app/rule"
)

// Repository stores rules.
type Repository interface {
	Insert(ctx context.Context, r *rule.Rule) error
	Delete(ctx context.Context, id string) error
	Get(ctx context.Context, userID, id string) (*rule.Rule, error)
	ByUser(ctx context.Context, userID string) ([]*rule.Rule, error)
	All(ctx context.Context) ([]*rule.Rule, error)
}

// Checker keeps the rules it has to check: the stream engine or the daily worker.
type Checker interface {
	Add(ctx context.Context, r *rule.Rule) error
	Remove(r *rule.Rule)
}

// Service manages rules.
type Service struct {
	repo          Repository
	stream, daily Checker
}

// New returns a service.
func New(repo Repository, stream, daily Checker) *Service {
	return &Service{repo: repo, stream: stream, daily: daily}
}

// Load hands every stored rule to its checker. It must finish before requests are served.
func (s *Service) Load(ctx context.Context) (int, error) {
	rules, err := s.repo.All(ctx)
	if err != nil {
		return 0, err
	}
	for _, r := range rules {
		if err := s.checker(r).Add(ctx, r); err != nil {
			return 0, fmt.Errorf("load rule %s: %w", r.ID, err)
		}
	}
	return len(rules), nil
}

// Create validates and saves a rule. The next tick is already checked against it when Create returns.
func (s *Service) Create(ctx context.Context, userID string, body []byte) (*rule.Rule, error) {
	r, err := rule.Parse(body)
	if err != nil {
		return nil, err
	}
	r.ID, r.UserID, r.CreatedAt = "r_"+rand.Text(), userID, time.Now().UTC()
	if err := s.repo.Insert(ctx, r); err != nil {
		return nil, err
	}
	// The rule is saved, so the checker must get it even if the client has gone.
	if err := s.checker(r).Add(context.WithoutCancel(ctx), r); err != nil {
		return nil, fmt.Errorf("start checking rule: %w", err)
	}
	return r, nil
}

// Get returns a user's rule.
func (s *Service) Get(ctx context.Context, userID, id string) (*rule.Rule, error) {
	return s.repo.Get(ctx, userID, id)
}

// List returns a user's rules.
func (s *Service) List(ctx context.Context, userID string) ([]*rule.Rule, error) {
	return s.repo.ByUser(ctx, userID)
}

// Delete stops and removes a user's rule.
func (s *Service) Delete(ctx context.Context, userID, id string) error {
	r, err := s.repo.Get(ctx, userID, id)
	if err != nil {
		return err
	}
	// Removing it from the checker first means no state is written for a rule that is gone.
	s.checker(r).Remove(r)
	return s.repo.Delete(ctx, id)
}

func (s *Service) checker(r *rule.Rule) Checker {
	if r.Daily() {
		return s.daily
	}
	return s.stream
}
