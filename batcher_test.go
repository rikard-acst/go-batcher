// +build unit

package batcher_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"mono.ac.st/pkg/batcher"
)

var intTestCases = []struct {
	name                      string
	sizeThreshold             int
	countThreshold            int
	itemsToAdd                int
	expectedBatches           int
	expectedItemsInFirstBatch int
	fakeError                 error
}{
	{"JustOne", 1, 1, 1, 1, 1, nil},
	{"Non-MultipleOfBatch", 10000000, 10, 11, 2, 10, nil},
	{"CountOnePerBatch", 1024, 1, 3, 3, 1, nil},
	{"CountThreePerBatch", 1024, 3, 3, 1, 3, nil},
	{"CountThreePerBatchLarge", 1024, 3, 30, 10, 3, nil},
	{"SizeOnePerBatch", 36, 300, 3, 3, 1, nil},
	{"SizeThreePerBatch", 36 * 3, 300, 3, 1, 3, nil},
	{"SizeThreePerBatchLarge", 36 * 3, 50, 300, 100, 3, nil},
	{"FailureCheck", 36 * 3, 50, 1, 0, 0, errors.New("fake error")},
}

func TestBatchThresholds(t *testing.T) {
	for _, tc := range intTestCases {
		t.Run(tc.name, func(t *testing.T) {
			batches := make([][]batcher.Message, 0)
			ba := &batcher.Batcher{
				SizeThreshold:  tc.sizeThreshold,
				CountThreshold: tc.countThreshold,
				TimeThreshold:  100 * time.Millisecond,
				FlushFunction: func(messages []batcher.Message) error {
					if tc.fakeError != nil {
						return tc.fakeError
					}
					batches = append(batches, messages)
					return nil
				},
				HandleError: func(e error, messages []batcher.Message) {
					if tc.fakeError == nil {
						assert.Fail(t, e.Error(), e.Error())
					} else {
						assert.Equal(t, tc.fakeError.Error(), e.Error(), "Expected error did not match"+e.Error())
					}
				},
			}
			ba.Start()

			for i := 0; i < tc.itemsToAdd; i++ {
				g := uuid.New().String()
				ba.AddItem(batcher.Message{Key: g})
			}

			ba.StopAll()
			<-ba.Done

			if tc.fakeError == nil {
				actualItemsCompleted := 0
				for _, b := range batches {
					actualItemsCompleted += len(b)
				}

				assert.Equal(t, tc.itemsToAdd, actualItemsCompleted, "Items queued are not equal to items complete")
				assert.Equal(t, tc.expectedItemsInFirstBatch, len(batches[0]), "Expected items in batch do not match")
			}
			assert.Equal(t, tc.expectedBatches, len(batches), "Expected count of batches do not match")
		})
	}
}

var timeTestCases = []struct {
	name              string
	timeThreshold     time.Duration
	delayBetween      time.Duration
	itemsToAdd        int
	minimumBatchCount int
	maximumBatchCount int
}{
	{"JustOne", 1 * time.Millisecond, 1 * time.Millisecond, 1, 1, 1},
	{"TimeOnePerBatch", 1 * time.Millisecond, 2 * time.Millisecond, 3, 2, 3},
	{"TimeThreePerBatch", 3 * time.Millisecond, 1 * time.Millisecond, 30, 8, 12},
	{"WhatIfZero", 1 * time.Millisecond, 1 * time.Millisecond, 0, 0, 0},
}

func TestBatchTimeThresholds(t *testing.T) {
	for _, tc := range timeTestCases {
		t.Run(tc.name, func(t *testing.T) {
			batches := make([][]batcher.Message, 0)
			ba := &batcher.Batcher{
				SizeThreshold:  30000,
				CountThreshold: 10000,
				TimeThreshold:  tc.timeThreshold,
				FlushFunction: func(messages []batcher.Message) error {
					batches = append(batches, messages)
					return nil
				},
				HandleError: func(e error, messages []batcher.Message) {
					assert.Fail(t, e.Error())
				},
			}
			ba.Start()

			ticker := time.NewTicker(tc.delayBetween)

			for i := 0; i < tc.itemsToAdd; i++ {
				<-ticker.C
				g := uuid.New().String()
				ba.AddItem(batcher.Message{Key: g})
			}

			ticker.Stop()

			ba.StopAll()
			<-ba.Done

			actualItemsCompleted := 0
			for _, b := range batches {
				actualItemsCompleted += len(b)
			}

			assert.Equal(t, tc.itemsToAdd, actualItemsCompleted, "Items queued are not equal to items complete")
			assert.True(t, tc.minimumBatchCount <= len(batches) && tc.maximumBatchCount >= len(batches), "Expected batch count: %d not between %d and %d", len(batches), tc.minimumBatchCount, tc.maximumBatchCount)
		})
	}
}

var concurrentTestCases = []struct {
	name              string
	sizeThreshold     int
	countThreshold    int
	timeThreshold     time.Duration
	halfItemsToAdd    int
	minimumBatchCount int
	maximumBatchCount int
}{
	{"Concurrent", 10000000, 3, 5 * time.Millisecond, 30, 19, 21},
}

func TestConcurrency(t *testing.T) {
	for _, tc := range concurrentTestCases {
		t.Run(tc.name, func(t *testing.T) {
			batches := make([][]batcher.Message, 0)
			ba := &batcher.Batcher{
				SizeThreshold:  tc.sizeThreshold,
				CountThreshold: tc.countThreshold,
				TimeThreshold:  tc.timeThreshold,
				FlushFunction: func(messages []batcher.Message) error {
					batches = append(batches, messages)
					return nil
				},
				HandleError: func(e error, messages []batcher.Message) {
					assert.Fail(t, e.Error())
				},
			}
			ba.Start()

			addedCount := make(chan int)

			numberOfConcurrencies := 2
			for c := 0; c < numberOfConcurrencies; c++ {
				go func(concurrentIndex int) {
					for i := 0; i < tc.halfItemsToAdd; i++ {
						g := uuid.New().String()
						ba.AddItem(batcher.Message{Key: g})
					}
					addedCount <- tc.halfItemsToAdd
				}(c)
			}

			addedItems := 0
			for c := 0; c < numberOfConcurrencies; c++ {
				addedItems += <-addedCount
			}

			ba.StopAll()
			<-ba.Done

			actualItemsCompleted := 0
			for _, b := range batches {
				actualItemsCompleted += len(b)
			}

			assert.Equal(t, addedItems, actualItemsCompleted, "Items queued are not equal to items complete")
			assert.True(t, tc.minimumBatchCount <= len(batches) && tc.maximumBatchCount >= len(batches), "Expected batch count: %d not between %d and %d", len(batches), tc.minimumBatchCount, tc.maximumBatchCount)
		})
	}
}
