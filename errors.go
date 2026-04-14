package cachex

import (
	"errors"
	"fmt"
)

var (
	ErrNotFound   = errors.New("cachex: key not found")
	ErrClosed     = errors.New("cachex: cache is closed")
	ErrNilLoader  = errors.New("cachex: loader function is nil")
	ErrEmptyKey   = errors.New("cachex: key must not be empty")
)

type LoaderError struct {
	Key string
	Err error
}

func (e *LoaderError) Error() string {
	return fmt.Sprintf("cachex: loader failed for key %q: %v", e.Key, e.Err)
}

func (e *LoaderError) Unwrap() error { return e.Err }

type StoreError struct {
	Op  string
	Key string
	Err error
}

func (e *StoreError) Error() string {
	return fmt.Sprintf("cachex: store %s failed for key %q: %v", e.Op, e.Key, e.Err)
}

func (e *StoreError) Unwrap() error { return e.Err }
