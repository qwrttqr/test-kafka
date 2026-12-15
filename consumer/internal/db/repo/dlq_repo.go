package repo

import (
	"context"
	"fmt"
	"learn-kafka/common/models"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type DeadLetterRepository struct {
	pool             *pgxpool.Pool
	attemptsNextBase int
}

func NewDeadLetterRepository(
	pool *pgxpool.Pool,
	attemptsNextBase int,
) *DeadLetterRepository {
	return &DeadLetterRepository{
		pool:             pool,
		attemptsNextBase: attemptsNextBase,
	}
}

func (r *DeadLetterRepository) InsertBatch(
	ctx context.Context,
	messages []models.SignedMessage,
) error {
	if len(messages) == 0 {
		return nil
	}
	nextTime := r.getNextAttempt(0)

	publicKeyIds := make([]int, len(messages))
	payloads := make([][]byte, len(messages))
	signatures := make([][]byte, len(messages))
	messageIds := make([]int, len(messages))
	for i, message := range messages {
		publicKeyIds[i] = message.PublicKeyId
		payloads[i] = message.Payload
		signatures[i] = message.Signature
		messageIds[i] = message.Id
	}

	query := `
    INSERT INTO dead_letters (
        message_id, public_key_id, payload, signature, next_attempt_after
    )
    SELECT message_id,public_key_id, payload, signature, $5
    FROM UNNEST(
    	$1::int[],
        $2::int[],
        $3::bytea[],
        $4::bytea[]
    ) AS t(message_id,public_key_id, payload, signature)
	`
	if _, err := r.pool.Exec(ctx, query, messageIds, publicKeyIds, payloads, signatures, nextTime); err != nil {
		return fmt.Errorf("insert items: %w", err)
	}

	return nil
}

func (r *DeadLetterRepository) selectSignedMessagesForRetry(
	ctx context.Context,
	tx pgx.Tx,
	batchSize int,
) ([]models.SignedMessageRetry, error) {
	query := `
		SELECT id,
		       message_id,
		       public_key_id,
		       payload,
		       signature,
		       attempts,
		       next_attempt_after
		FROM dead_letters
		WHERE next_attempt_after <= $1
		ORDER BY next_attempt_after ASC
		LIMIT $2 FOR UPDATE SKIP LOCKED
	`

	rows, err := tx.Query(ctx, query, time.Now(), batchSize)
	if err != nil {
		return nil, fmt.Errorf("select dlq messages: %w", err)
	}

	return pgx.CollectRows(rows, pgx.RowToStructByName[models.SignedMessageRetry])
}

// ProcessRetryBatch
// The process callback must return the IDs of successfully processed messages.
// Successful messages are deleted, while omitted messages are rescheduled
// with exponential backoff.
//
// Individual message failures must not cause the callback to return an error.
// A non-nil error indicates a batch-level failure and rolls back the entire
// transaction, leaving all messages unchanged.
func (r *DeadLetterRepository) ProcessRetryBatch(
	ctx context.Context,
	batchSize int,
	process func([]models.SignedMessageRetry) ([]int, error),
) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		messages, err := r.selectSignedMessagesForRetry(ctx, tx, batchSize)
		if err != nil {
			return err
		}
		if len(messages) == 0 {
			return nil
		}
		succeededIds, err := process(messages)
		if err != nil {
			return err
		}
		if len(succeededIds) > 0 {
			query := `DELETE FROM dead_letters WHERE id = ANY($1)`

			if _, err := tx.Exec(ctx, query, succeededIds); err != nil {
				return fmt.Errorf("delete succeeded messages: %w", err)
			}
		}

		succeeded := make(map[int]struct{}, len(succeededIds))
		for _, id := range succeededIds {
			succeeded[id] = struct{}{}
		}
		rescheduledMessages := slices.DeleteFunc(messages, func(m models.SignedMessageRetry) bool {
			_, ok := succeeded[m.Id]
			return ok
		})

		return r.rescheduleBatch(ctx, tx, rescheduledMessages)
	})
}

func (r *DeadLetterRepository) rescheduleBatch(
	ctx context.Context,
	tx pgx.Tx,
	messages []models.SignedMessageRetry,
) error {
	if len(messages) == 0 {
		return nil
	}

	ids := make([]int, len(messages))
	nextAttemptTimes := make([]time.Time, len(messages))

	for i, message := range messages {
		ids[i] = message.Id
		nextAttemptTimes[i] = r.getNextAttempt(message.Attempts)
	}

	query := `
	UPDATE dead_letters d
	SET attempts = d.attempts + 1,
	    next_attempt_after = t.next_attemtp_after
	FROM UNNEST(
	    $1::int[],
		$2::timestamptz[]
	) AS t(id, next_attemtp_after) WHERE d.id = t.id
   `
	if _, err := tx.Exec(ctx, query, ids, nextAttemptTimes); err != nil {
		return fmt.Errorf("reschedule messages: %w", err)
	}
	return nil
}

func (r *DeadLetterRepository) getNextAttempt(attempt int) time.Time {
	const maxDelayMinutes = 24 * 60
	minutes := min(
		math.Pow(float64(r.attemptsNextBase), float64(attempt+1)),
		float64(maxDelayMinutes),
	)
	return time.Now().Add(time.Duration(minutes) * time.Minute)
}
