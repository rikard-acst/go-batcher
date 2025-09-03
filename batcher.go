package batcher

import (
	"time"
)

// Batcher handles batching up items based on size/count/time
type Batcher struct {
	FlushFunction  func([]Message) error
	HandleError    func(error, []Message)
	TimeThreshold  time.Duration
	SizeThreshold  int
	CountThreshold int
	Done           chan bool

	internalDone chan bool
	itemChan     chan Message
}

// Message is a key/value pair to be added to a batch
type Message struct {
	Key   string
	Value []byte
}

// Start starts the batcher and waits on items to add to a batch
func (ba *Batcher) Start() {
	ba.itemChan = make(chan Message)
	ba.internalDone = make(chan bool)
	ba.Done = make(chan bool)
	tickClose := false
	ticker := time.NewTicker(ba.TimeThreshold)

	messages, size := resetBatchValues()

	go func() {
		defer func() {
			ticker.Stop()
			close(ba.itemChan)
			ba.Done <- true
		}()
		for {
			select {
			case <-ticker.C:
				if len(messages) > 0 {
					ba.flush(messages)
					messages, size = resetBatchValues()
				}
				if tickClose {
					return
				}
			case v := <-ba.itemChan:
				messages = append(messages, v)
				size += len(v.Key) + len(v.Value)
				if len(messages) >= ba.CountThreshold || size >= ba.SizeThreshold {
					ba.flush(messages)
					messages, size = resetBatchValues()
				}

			case <-ba.internalDone:
				tickClose = true
			}
		}
	}()
}

// AddItem adds an item to the next available batch
func (ba *Batcher) AddItem(message Message) {
	ba.itemChan <- message
}

// StopAll stops the timer and allows the last items in the batch to close out
func (ba *Batcher) StopAll() {
	ba.internalDone <- true
}

func (ba *Batcher) flush(messages []Message) {
	err := ba.FlushFunction(messages)
	if err != nil {
		ba.HandleError(err, messages)
	}
}

func resetBatchValues() ([]Message, int) {
	return make([]Message, 0), 0
}
