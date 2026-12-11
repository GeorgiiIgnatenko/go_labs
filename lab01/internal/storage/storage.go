// Package storage хранит соответствие короткого кода и исходной ссылки.
//
// Интерфейс, ошибка и сигнатура New() — часть контракта практики.
// Менять их нельзя: против них компилируется тест, который приходит
// из пайплайна курса.
package storage

import (
	"errors"
	"sync"
)

// ErrCodeTaken возвращается, если код уже занят другой ссылкой.
var ErrCodeTaken = errors.New("code already taken")

// Storage — хранилище ссылок.
type Storage interface {
	// Save сохраняет ссылку под кодом.
	// Проверить, что код свободен, и записать нужно одной неделимой операцией.
	Save(code, url string) error

	// Lookup возвращает ссылку по коду.
	Lookup(code string) (url string, ok bool)
}

// New создаёт хранилище в памяти.
func New() Storage {
	return &memory{links: make(map[string]string)}
}

type memory struct {
	mu    sync.RWMutex
	links map[string]string
}

func (m *memory) Save(code, url string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.links[code]; ok {
		return ErrCodeTaken
	}
	m.links[code] = url
	return nil
}
func (m *memory) Lookup(code string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	url, ok := m.links[code]
	return url, ok
}
