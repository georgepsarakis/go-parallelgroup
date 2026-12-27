package pgroup

import (
	"context"
	"errors"
	"slices"
)

type Options struct {
	concurrency uint
	failFast    bool
}

type Option func(*Options)

func WithConcurrency(c int) Option {
	return func(o *Options) {
		if c <= 0 {
			c = 1
		}
		o.concurrency = uint(c)
	}
}

func WithFailFast(b bool) Option {
	return func(o *Options) {
		o.failFast = b
	}
}

type ParallelMap[T any, R any] struct {
	opts Options
}

func (p ParallelMap[T, R]) Concurrency() int {
	return int(p.opts.concurrency)
}

func NewParallelMap[T any, R any](opts ...Option) ParallelMap[T, R] {
	o := Options{
		concurrency: 1,
		failFast:    false,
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
		ContextError: gr.ctxErr,
		IsTimeout:    gr.timedOut,
		IsCompleted:  gr.err == nil,
		GroupError:   gr.err,
	}
	orderedChunkResults := make([][]R, gr.jobCapacity)
	orderedChunkErrors := make([][]TransformError, gr.jobCapacity)
	for i := range gr.processedJobs {
		orderedChunkResults[i] = gr.processedJobs[i].Result
		orderedChunkErrors[i] = gr.processedJobs[i].Errors
	}
	mr.Ordered = slices.Concat(orderedChunkResults...)
	mr.MapErrors = slices.Concat(orderedChunkErrors...)
	return mr
}

type groupResult[T any, R any] struct {
	jobCapacity   int
	err           error
	ctxErr        error
	timedOut      bool
	processedJobs []Job[T, R]
}

func (p ParallelMap[T, R]) runGroup(ctx context.Context, input []T, fn MapTransform[T, R]) groupResult[T, R] {
	grp := NewGroup[T, R](ctx, p.Concurrency())
	grp.FailFast = p.opts.failFast

	// TODO: improve how total job count is passed to the channel buffer size
	ch, jobCapacity := p.newPublisher(grp.TotalChunks(len(input)))

	jobs := grp.Jobs(input, func(job Job[T, R]) {
		ch <- job
	})
	err := grp.All(jobs, func(ctx context.Context, job Job[T, R]) (Job[T, R], error) {
		return p.executor(ctx, job, fn)
	})
	close(ch)

	orderedJobs := make([]Job[T, R], 0, jobCapacity)
	for j := range ch {
		orderedJobs = append(orderedJobs, j)
	}
	orderedJobs = grp.Ordered(orderedJobs)
	return groupResult[T, R]{
		jobCapacity:   jobCapacity,
		err:           err,
		ctxErr:        ctx.Err(),
		timedOut:      errors.Is(err, context.DeadlineExceeded),
		processedJobs: orderedJobs,
	}
}

func (p ParallelMap[T, R]) newPublisher(jobCount int) (chan Job[T, R], int) {
	bufferLength := jobCount
	return make(chan Job[T, R], bufferLength), bufferLength
}

func (p ParallelMap[T, R]) executor(ctx context.Context, job Job[T, R], transform MapTransform[T, R]) (Job[T, R], error) {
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
