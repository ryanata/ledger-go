package ledger

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Leg struct {
	AccountID [16]byte `json:"account_id"`
	Amount    int64    `json:"amount"`
}

type PostInput struct {
	TransferID [16]byte
	AssetCode  string
	Legs       []Leg
	Metadata   map[string]any
}

var (
	ErrInvariant      = errors.New("ledger invariant violation")
	ErrInsufficient   = errors.New("insufficient funds")
	ErrAccountUnknown = errors.New("account not found")
	ErrAssetMismatch  = errors.New("asset code mismatch")
	ErrLegSum         = errors.New("legs do not sum to zero")
)

type Service struct {
	Pool *pgxpool.Pool
}

func NewService(pool *pgxpool.Pool) *Service { return &Service{Pool: pool} }

func (s *Service) Post(ctx context.Context, in PostInput) ([16]byte, error) {
	legsJSON, err := encodeLegs(in.Legs)
	if err != nil {
		return [16]byte{}, err
	}
	metaJSON, err := encodeMetadata(in.Metadata)
	if err != nil {
		return [16]byte{}, err
	}

	var outStr string
	row := s.Pool.QueryRow(ctx,
		`SELECT post_transfer($1::uuid, $2, $3::jsonb, $4::jsonb)::text`,
		UUIDString(in.TransferID), in.AssetCode, string(legsJSON), string(metaJSON))
	if err := row.Scan(&outStr); err != nil {
		return [16]byte{}, classify(err)
	}
	return ParseUUID(outStr)
}

func (s *Service) Reverse(ctx context.Context, original, newID [16]byte) ([16]byte, error) {
	var outStr string
	row := s.Pool.QueryRow(ctx,
		`SELECT reverse_transfer($1::uuid, $2::uuid)::text`,
		UUIDString(original), UUIDString(newID))
	if err := row.Scan(&outStr); err != nil {
		return [16]byte{}, classify(err)
	}
	return ParseUUID(outStr)
}

func (s *Service) Balance(ctx context.Context, account [16]byte) (int64, string, int64, error) {
	var bal, version int64
	var asset string
	err := s.Pool.QueryRow(ctx,
		`SELECT balance, asset_code, version FROM accounts WHERE id=$1::uuid`,
		UUIDString(account)).Scan(&bal, &asset, &version)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, "", 0, ErrAccountUnknown
		}
		return 0, "", 0, err
	}
	return bal, asset, version, nil
}

func classify(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "P0001" {
		switch {
		case strings.Contains(pgErr.Message, "insufficient funds"):
			return fmt.Errorf("%w: %s", ErrInsufficient, pgErr.Message)
		case strings.Contains(pgErr.Message, "not found"):
			return fmt.Errorf("%w: %s", ErrAccountUnknown, pgErr.Message)
		case strings.Contains(pgErr.Message, "asset_code mismatch"):
			return fmt.Errorf("%w: %s", ErrAssetMismatch, pgErr.Message)
		case strings.Contains(pgErr.Message, "do not sum to zero"):
			return fmt.Errorf("%w: %s", ErrLegSum, pgErr.Message)
		default:
			return fmt.Errorf("%w: %s", ErrInvariant, pgErr.Message)
		}
	}
	return err
}
