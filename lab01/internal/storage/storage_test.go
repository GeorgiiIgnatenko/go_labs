package storage

import (
	"errors"
	"strconv"
	"testing"
)

func TestSaveAndLookup(t *testing.T) {
	s := New()

	if err := s.Save("abc", "https://example.com"); err != nil {
		t.Fatalf("Save: %v", err)
	}

	got, ok := s.Lookup("abc")
	if !ok {
		t.Fatal("Lookup: код не найден")
	}
	if got != "https://example.com" {
		t.Fatalf("Lookup = %q, ожидалось %q", got, "https://example.com")
	}
}

func TestSaveRejectsTakenCode(t *testing.T) {
	s := New()

	if err := s.Save("abc", "https://first.example"); err != nil {
		t.Fatalf("Save: %v", err)
	}

	if err := s.Save("abc", "https://second.example"); !errors.Is(err, ErrCodeTaken) {
		t.Fatalf("Save на занятый код вернул %v, ожидалась ErrCodeTaken", err)
	}

	if got, _ := s.Lookup("abc"); got != "https://first.example" {
		t.Fatalf("занятый код перезаписан: %q", got)
	}
}

func TestLookupMissing(t *testing.T) {
	if _, ok := New().Lookup("nope"); ok {
		t.Fatal("Lookup: несуществующий код найден")
	}
}

func TestConcurrentSave(t *testing.T) {
	s := New()
	type result struct {
		url string
		err error
	}
	start := make(chan struct{})
	results := make(chan result, 64)
	for i := 0; i < 64; i++ {
		go func(url string) { <-start; results <- result{url, s.Save("shared", url)} }("https://example.com/" + strconv.Itoa(i))
	}
	close(start)
	var winner string
	successes := 0
	for i := 0; i < 64; i++ {
		r := <-results
		if r.err == nil {
			successes++
			winner = r.url
		} else if !errors.Is(r.err, ErrCodeTaken) {
			t.Fatalf("unexpected error: %v", r.err)
		}
	}
	if got, ok := s.Lookup("shared"); successes != 1 || !ok || got != winner {
		t.Fatalf("successes=%d winner=%q stored=%q", successes, winner, got)
	}
}
