package repository

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const imageTaskKeyPrefix = "image_task:"

type imageTaskStore struct {
	store *memoryStore
}

func NewImageTaskStore(store *memoryStore) service.ImageTaskStore {
	return &imageTaskStore{store: store}
}

func (s *imageTaskStore) Save(ctx context.Context, task *service.ImageTaskRecord, ttl time.Duration) error {
	data, err := json.Marshal(task)
	if err != nil {
		return err
	}
	s.store.Set(imageTaskKey(task.ID), string(data), ttl)
	return nil
}

func (s *imageTaskStore) Get(ctx context.Context, id string) (*service.ImageTaskRecord, error) {
	data, found := s.store.Get(imageTaskKey(id))
	if !found {
		return nil, service.ErrImageTaskNotFound
	}
	var task service.ImageTaskRecord
	if err := json.Unmarshal([]byte(data), &task); err != nil {
		return nil, err
	}
	return &task, nil
}

func imageTaskKey(id string) string {
	return imageTaskKeyPrefix + strings.TrimSpace(id)
}
