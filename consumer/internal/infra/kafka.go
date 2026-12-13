package infra

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
)

type KafkaConsumer[T any] struct {
	client *kgo.Client
	logger *slog.Logger
}

func NewKafkaConsumer[T any](client *kgo.Client, logger *slog.Logger) *KafkaConsumer[T] {
	return &KafkaConsumer[T]{client: client, logger: logger}
}

func (c *KafkaConsumer[T]) StartConsume(ctx context.Context, chanSize int) <-chan T {
	records := make(chan T, chanSize)
	go func() {
		defer close(records)
		for ctx.Err() == nil {
			fetches := c.client.PollFetches(ctx)
			if ctx.Err() != nil || fetches.IsClientClosed() {
				return
			}
			for _, failure := range fetches.Errors() {
				c.logger.Warn("kafka fetch failed", "topic", failure.Topic, "error", failure.Err)
			}
			iter := fetches.RecordIter()
			for !iter.Done() {
				record := iter.Next()
				var value T
				if err := json.Unmarshal(record.Value, &value); err != nil {
					c.logger.Warn("invalid kafka record", "topic", record.Topic, "offset", record.Offset, "error", err)
					continue
				}
				select {
				case records <- value:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return records
}

func (c *KafkaConsumer[T]) ReadBatch(
	ctx context.Context,
	limit int,
) ([]T, func(context.Context) error, error) {
	if limit <= 0 {
		return nil, nil, fmt.Errorf("limit must be strictly greater zero")
	}
	fetches := c.client.PollRecords(ctx, limit)
	if err := fetches.Err(); err != nil {
		return nil, nil, err
	}
	vals := make([]T, 0, limit)
	records := make([]*kgo.Record, 0, limit)
	iter := fetches.RecordIter()
	for !iter.Done() {
		record := iter.Next()
		var value T
		if err := json.Unmarshal(record.Value, &value); err != nil {
			return nil, nil, fmt.Errorf(
				"decode %s partition %d offset %d: %w",
				record.Topic, record.Partition, record.Offset, err,
			)
		}
		records = append(records, record)
		vals = append(vals, value)
	}
	commit := func(ctx context.Context) error {
		return c.client.CommitRecords(ctx, records...)
	}
	return vals, commit, nil
}
