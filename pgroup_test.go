package pgroup

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestParallelMap_Map(t *testing.T) {
	type args[T any, R any] struct {
		ctx   context.Context
		input []T
		fn    func(T) (R, error)
	}
	type testCase[T any, R any] struct {
		name               string
		p                  ParallelMap[T, R]
		args               args[T, R]
		want               []R
		wantMapErrors      []TransformError
		wantErr            bool
		wantErrContainsMsg string
	}
	tests := []testCase[string, string]{
		{
			name: "hash strings with SHA1 - concurrency=2",
			p:    NewParallelMap[string, string](WithConcurrency(2)),
			args: args[string, string]{
				ctx:   context.Background(),
				input: []string{"a", "b", "c", "d", "e", "f"},
				fn: func(s string) (string, error) {
					h := sha1.New()
					_, err := io.WriteString(h, s)
					if err != nil {
						return "", err
					}
					return fmt.Sprintf("%x", h.Sum(nil)), nil
				},
			},
			want: []string{
				"86f7e437faa5a7fce15d1ddcb9eaeaea377667b8",
				"e9d71f5ee7c92d6dc9e92ffdad17b8bd49418f98",
				"84a516841ba77a5b4648de2cd0dfcb30ea46dbb4",
				"3c363836cf4e16666669a25da280a1865c2d2874",
				"58e6b3a414a1e090dfc6029add0f3555ccba127f",
				"4a0a19218e082a343a1b17e5333409af9d98f0f5",
			},
		},
		{
			name: "hash strings with SHA1 - concurrency=3 - uneven chunks",
			p:    NewParallelMap[string, string](WithConcurrency(3)),
			args: args[string, string]{
				ctx:   context.Background(),
				input: []string{"a", "b", "c", "d", "e"},
				fn: func(s string) (string, error) {
					h := sha1.New()
					_, err := io.WriteString(h, s)
					if err != nil {
						return "", err
					}
					return fmt.Sprintf("%x", h.Sum(nil)), nil
				},
			},
			want: []string{
				"86f7e437faa5a7fce15d1ddcb9eaeaea377667b8",
				"e9d71f5ee7c92d6dc9e92ffdad17b8bd49418f98",
				"84a516841ba77a5b4648de2cd0dfcb30ea46dbb4",
				"3c363836cf4e16666669a25da280a1865c2d2874",
				"58e6b3a414a1e090dfc6029add0f3555ccba127f",
			},
		},
		{
			name: "hash strings with SHA1 - concurrency=1",
			p:    NewParallelMap[string, string](WithConcurrency(1)),
			args: args[string, string]{
				ctx:   context.Background(),
				input: []string{"a", "b", "c", "d", "e", "f"},
				fn: func(s string) (string, error) {
					h := sha1.New()
					_, err := io.WriteString(h, s)
					if err != nil {
						return "", err
					}
					return fmt.Sprintf("%x", h.Sum(nil)), nil
				},
			},
			want: []string{
				"86f7e437faa5a7fce15d1ddcb9eaeaea377667b8",
				"e9d71f5ee7c92d6dc9e92ffdad17b8bd49418f98",
				"84a516841ba77a5b4648de2cd0dfcb30ea46dbb4",
				"3c363836cf4e16666669a25da280a1865c2d2874",
				"58e6b3a414a1e090dfc6029add0f3555ccba127f",
				"4a0a19218e082a343a1b17e5333409af9d98f0f5",
			},
		},
		{
			name: "hash strings with SHA1 - empty slice",
			p:    NewParallelMap[string, string](),
			args: args[string, string]{
				ctx: context.Background(),
				fn: func(s string) (string, error) {
					h := sha1.New()
					_, err := io.WriteString(h, s)
					if err != nil {
						return "", err
					}
					return fmt.Sprintf("%x", h.Sum(nil)), nil
				},
			},
			want: nil,
		},
		{
			name: "hash strings with SHA1 - concurrency=3 - panic",
			p:    NewParallelMap[string, string](WithConcurrency(3)),
			args: args[string, string]{
				input: []string{"a", "b", "c", "d", "e", "f"},
				fn: func(s string) (string, error) {
					panic("something went wrong")
				},
			},
			wantErr:            true,
			wantErrContainsMsg: "panic: something went wrong",
		},
		{
			name: "hash strings with SHA1 - concurrency=3 - panic - custom panic handler",
			p: NewParallelMap[string, string](WithConcurrency(3), WithPanicHandler(func(p any) error {
				return fmt.Errorf("goroutine panic: %v", p)
			})),
			args: args[string, string]{
				input: []string{"a", "b", "c", "d", "e", "f"},
				fn: func(s string) (string, error) {
					panic("something went wrong")
				},
			},
			wantErr:            true,
			wantErrContainsMsg: "goroutine panic: something went wrong",
		},
		{
			name: "hash strings with SHA1 - concurrency=3 - transformation error - failfast=false",
			p:    NewParallelMap[string, string](WithConcurrency(3)),
			args: args[string, string]{
				input: []string{"a", "b", "c", "d", "e", "f"},
				fn: func(s string) (string, error) {
					if s == "b" {
						return "", fmt.Errorf("could not hash %q", s)
					}
					return fmt.Sprintf("%x", sha1.Sum([]byte(s))), nil
				},
			},
			want: []string{
				"86f7e437faa5a7fce15d1ddcb9eaeaea377667b8",
				"",
				"84a516841ba77a5b4648de2cd0dfcb30ea46dbb4",
				"3c363836cf4e16666669a25da280a1865c2d2874",
				"58e6b3a414a1e090dfc6029add0f3555ccba127f",
				"4a0a19218e082a343a1b17e5333409af9d98f0f5",
			},
			wantMapErrors: []TransformError{
				{
					Err:        errors.New(`could not hash "b"`),
					LocalIndex: 1,
					GroupIndex: 0,
				},
			},
			wantErr: false,
		},
		{
			name: "hash strings with SHA1 - concurrency=3 - transformation error - failfast=true",
			p:    NewParallelMap[string, string](WithConcurrency(3), WithFailFast(true)),
			args: args[string, string]{
				input: []string{"a", "b", "c", "d", "e", "f"},
				fn: func(s string) (string, error) {
					if s == "b" {
						return "", fmt.Errorf("could not hash %q", s)
					}
					return fmt.Sprintf("%x", sha1.Sum([]byte(s))), nil
				},
			},
			want:               nil,
			wantMapErrors:      nil,
			wantErr:            true,
			wantErrContainsMsg: `could not hash "b"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			start := time.Now()
			res := tt.p.Map(tt.args.ctx, tt.args.input, tt.args.fn)
			t.Logf("duration: %v", time.Since(start))
			if tt.wantErr {
				assert.Error(t, res.GroupError)
				assert.ErrorContains(t, res.GroupError, tt.wantErrContainsMsg)
			}
			assert.Equal(t, tt.wantMapErrors, res.MapErrors)
			assert.Equal(t, tt.want, res.Ordered)
		})
	}
}
