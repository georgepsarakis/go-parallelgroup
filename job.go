package pgroup

import (
	"cmp"
	"context"
	"fmt"
	"iter"
	"math"
	"slices"

	"golang.org/x/sync/errgroup"
)

type Job[T any, R any] struct {
	GroupIndex int
	Input      []T
	Result     []R
	Errors     []TransformError
	OnComplete func(job Job[T, R])
	FailFast   bool
}

func NewJob[T any, R any](groupIndex int, chunk []T) Job[T, R] {
	return Job[T, R]{
		GroupIndex: groupIndex,
		Input:      chunk,
		Result:     make([]R, 0, len(chunk)),
	}
}

type TransformError struct {
	Err        error
	LocalIndex int
	GroupIndex int
}

func (e TransformError) Error() string {
	return fmt.Sprintf("JobError[%d]: %v", e.LocalIndex, e.Err)
}

func (e TransformError) Unwrap() error {
	return e.Err
}

type Group[T any, R any] struct {
	*errgroup.Group
	FailFast    bool
	concurrency int
	groupCtx    context.Context
}

func NewGroup[T any, R any](ctx context.Context, concurrency int) Group[T, R] {
	if concurrency <= 0 {
		concurrency = 1
	}
	g, ctx := errgroup.WithContext(ctx)
	grp := Group[T, R]{
		concurrency: concurrency,
		Group:       g,
		groupCtx:    ctx,
	}
	grp.SetLimit(concurrency)
	return grp
}

func (grp Group[T, R]) Jobs(input []T) []Job[T, R] {
	jobs := make([]Job[T, R], 0, grp.concurrency)
	for i, c := range grp.enumeratedChunks(input) {
		j := NewJob[T, R](i, c)
		j.FailFast = grp.FailFast
		jobs = append(jobs, j)
	}
	return jobs
}

func (grp Group[T, R]) TotalChunks(inputSize int) int {
	chunkSize := grp.chunkSize(inputSize)
	if inputSize%chunkSize == 0 {
		return inputSize / chunkSize
	}
	return 1 + inputSize/chunkSize
}

func (grp Group[T, R]) chunkSize(inputSize int) int {
	c := int(math.Ceil(float64(inputSize) / float64(grp.concurrency)))
	if c < 1 {
		c = 1
	}
	return c
}

func (grp Group[T, R]) enumeratedChunks(input []T) iter.Seq2[int, []T] {
	chunkSize := grp.chunkSize(len(input))
	return func(yield func(int, []T) bool) {
		chunkIndex := 0
		for chunk := range slices.Chunk(input, chunkSize) {
			if !yield(chunkIndex, chunk) {
				return
			}
			chunkIndex++
		}
	}
}

type JobExecutor[T any, R any] func(ctx context.Context, job Job[T, R]) (Job[T, R], error)

func (grp Group[T, R]) All(input []T, exec JobExecutor[T, R]) ([]Job[T, R], error) {
	jobs := grp.Jobs(input)
	ch := make(chan Job[T, R], len(jobs))
	for _, job := range jobs {
		grp.Go(func() error {
			j, err := exec(grp.groupCtx, job)
			if err != nil {
				return err
			}
			ch <- j
			return nil
		})
	}
	err := grp.Wait()
	if err != nil {
		return nil, err
	}
	close(ch)
	orderedJobs := make([]Job[T, R], 0, len(jobs))
	for j := range ch {
		orderedJobs = append(orderedJobs, j)
	}
	return grp.Ordered(orderedJobs), nil
}

func (grp Group[T, R]) Ordered(processedJobs []Job[T, R]) []Job[T, R] {
	processedJobs = slices.Clone(processedJobs)
	slices.SortStableFunc(processedJobs, func(a, b Job[T, R]) int {
		return cmp.Compare(a.GroupIndex, b.GroupIndex)
	})
	return processedJobs
}
