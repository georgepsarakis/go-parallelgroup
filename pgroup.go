package pgroup

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

type Options struct {
	concurrency  uint
	failFast     bool
	panicHandler func(p any) error
}

// Option is a functional option for configuring a job Group.
type Option func(*Options)

// WithConcurrency sets the limit for concurrent goroutine execution.
// Passing a non-positive integer will set concurrency to 1, effectively
// resulting in sequential execution.
func WithConcurrency(c int) Option {
	return func(o *Options) {
		if c <= 0 {
			c = 1
		}
		o.concurrency = uint(c)
	}
}

// WithFailFast configures the group behavior to stop all remaining execution,
// as soon as the first error is encountered. When set to true,
// the group context is cancelled and all goroutines will stop execution before
// processing the next chunk element.
func WithFailFast(b bool) Option {
	return func(o *Options) {
		o.failFast = b
	}
}

// WithPanicHandler configures a transformation function
// that is used in deferred recovery from panics to
// propagate the panic as an error.
// If not set, the default `DefaultPanicHandler` is used.
// Panics can be differentiated from other errors
// with `error.Is(err, ErrPanic)`.
func WithPanicHandler(fn func(any) error) Option {
	return func(o *Options) {
		o.panicHandler = fn
	}
}

var ErrPanic = errors.New("panic")

func DefaultPanicHandler(p any) error {
	return fmt.Errorf("%w: %v", ErrPanic, p)
}

type ParallelMap[T any, R any] struct {
	opts Options
}

func (p ParallelMap[T, R]) Concurrency() int {
	return int(p.opts.concurrency)
}

func NewParallelMap[T any, R any](opts ...Option) ParallelMap[T, R] {
	o := Options{
		concurrency:  1,
		failFast:     false,
		panicHandler: DefaultPanicHandler,
	}
	for _, opt := range opts {
		opt(&o)
	}
	return ParallelMap[T, R]{
		opts: o,
	}
}

type MapResult[R any] struct {
	Ordered      []R
	MapErrors    []TransformError
	IsTimeout    bool
	ContextError error
	IsCompleted  bool
	GroupError   error
}

type MapTransform[T any, R any] func(T) (R, error)

func (p ParallelMap[T, R]) Map(ctx context.Context, input []T, fn MapTransform[T, R]) MapResult[R] {
	collection := slices.Clone(input)
	gr := p.runGroup(ctx, collection, fn)
	mr := MapResult[R]{
		ContextError: gr.CtxErr,
		IsTimeout:    gr.IsTimedOut,
		IsCompleted:  gr.Err == nil,
		GroupError:   gr.Err,
	}
	orderedChunkResults := make([][]R, gr.JobCapacity)
	orderedChunkErrors := make([][]TransformError, gr.JobCapacity)
	for i := range gr.Ordered {
		orderedChunkResults[i] = gr.Ordered[i].Result
		orderedChunkErrors[i] = gr.Ordered[i].Errors
	}
	mr.Ordered = slices.Concat(orderedChunkResults...)
	mr.MapErrors = slices.Concat(orderedChunkErrors...)
	return mr
}

func (p ParallelMap[T, R]) runGroup(ctx context.Context, input []T, fn MapTransform[T, R]) GroupResult[T, R] {
	grp := NewGroup[T, R](ctx, p.Concurrency())
	grp.FailFast = p.opts.failFast
	ctx = grp.Context()

	return grp.All(input, func(ctx context.Context, job Job[T, R]) (Job[T, R], error) {
		return p.executor(ctx, job, fn)
	})
}

func (p ParallelMap[T, R]) executor(ctx context.Context, job Job[T, R], transform MapTransform[T, R]) (processedJob Job[T, R], err error) {
	defer func() {
		if r := recover(); r != nil {
			err = p.opts.panicHandler(r)
		}
	}()
	rc := make([]R, 0, len(job.Input))
	for i := range job.Input {
		select {
		case <-ctx.Done():
			return job, ctx.Err()
		default:
			r, err := transform(job.Input[i])
			if err != nil {
				tfErr := TransformError{
					LocalIndex: i,
					Err:        err,
					GroupIndex: job.GroupIndex,
				}
				if job.FailFast {
					return job, tfErr
				}
				job.Errors = append(job.Errors, tfErr)
			}
			rc = append(rc, r)
		}
	}
	job.Result = rc
	return job, nil
}
