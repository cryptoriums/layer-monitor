package processor

import (
	"context"
	"errors"
	"testing"

	ctypes "github.com/cometbft/cometbft/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	blockdb "github.com/cryptoriums/layer-monitor/db"
	cryptolog "github.com/cryptoriums/layer-monitor/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type fakeValidators struct {
	sets  map[int64][][]byte
	err   error
	calls []int64
}

func (f *fakeValidators) Validators(_ context.Context, height int64) ([][]byte, error) {
	f.calls = append(f.calls, height)
	if f.err != nil {
		return nil, f.err
	}
	return f.sets[height], nil
}

// hashedBlock is commitBlock with the block's own validators_hash set.
func hashedBlock(height int64, valsHash byte, sigs []ctypes.CommitSig) ctypes.EventDataNewBlock {
	ev := commitBlock(height, sigs)
	ev.Block.ValidatorsHash = valAddr(valsHash)
	return ev
}

func newValsetProcessor(t *testing.T, ctx context.Context, f ValidatorSetFetcher) (*Processor, blockdb.SQLDB, string) {
	t.Helper()
	ours := sdk.ConsAddress(valAddr(0x22)).String()
	db := setupTestDB(t)
	p := NewWithConfig(ctx, cryptolog.New(), db, ProcessorConfig{
		ValidatorConsensusAddress: ours,
		Registerer:                prometheus.NewRegistry(),
		Validators:                f,
	})
	return p, db, ours
}

func signedAt(t *testing.T, tdb blockdb.SQLDB, height int64, addr string) (uint8, bool) {
	t.Helper()
	for _, r := range fetchBlockSigns(t, tdb) {
		if r.BlockHeight == height && r.ValidatorAddress == addr {
			return r.Signed, true
		}
	}
	return 0, false
}

// Same size, new order (a power change, as on 2026-11-28): a new validators_hash
// must trigger a refetch, and our absence must be read from the new order.
func TestValset_RefetchOnHashChange(t *testing.T) {
	ctx := context.Background()
	a, b, c := valAddr(0x11), valAddr(0x22), valAddr(0x33)
	f := &fakeValidators{sets: map[int64][][]byte{
		99:  {a, b, c},
		100: {a, b, c},
		101: {a, c, b},
	}}
	p, tdb, ours := newValsetProcessor(t, ctx, f)

	p.recordBlockSigns(ctx, hashedBlock(100, 0x01, []ctypes.CommitSig{commitSig(a), commitSig(b), commitSig(c)}))
	p.recordBlockSigns(ctx, hashedBlock(101, 0x02, []ctypes.CommitSig{commitSig(a), commitSig(b), commitSig(c)}))
	p.recordBlockSigns(ctx, hashedBlock(102, 0x02, []ctypes.CommitSig{commitSig(a), commitSig(c), absentSig()}))
	p.recordBlockSigns(ctx, hashedBlock(103, 0x02, []ctypes.CommitSig{commitSig(a), commitSig(c), commitSig(b)}))
	require.NoError(t, p.Flush(ctx))

	signed, ok := signedAt(t, tdb, 101, ours)
	require.True(t, ok, "our absence after the reorder must produce a row")
	require.Equal(t, uint8(0), signed)
	require.Equal(t, []int64{99, 100, 101}, f.calls, "fetch without a previous header, then only on hash change")
	require.Zero(t, testutil.ToFloat64(p.validatorsFallbacks))
}

func TestValset_OtherValidatorAbsenceRecorded(t *testing.T) {
	ctx := context.Background()
	a, b, c := valAddr(0x11), valAddr(0x22), valAddr(0x33)
	f := &fakeValidators{sets: map[int64][][]byte{99: {a, b, c}}}
	p, tdb, ours := newValsetProcessor(t, ctx, f)

	p.recordBlockSigns(ctx, hashedBlock(100, 0x01, []ctypes.CommitSig{absentSig(), commitSig(b), commitSig(c)}))
	require.NoError(t, p.Flush(ctx))

	signed, ok := signedAt(t, tdb, 99, sdk.ConsAddress(a).String())
	require.True(t, ok, "another validator's absence must be recorded under its address")
	require.Equal(t, uint8(0), signed)
	signed, ok = signedAt(t, tdb, 99, ours)
	require.True(t, ok)
	require.Equal(t, uint8(1), signed)
}

// A nil vote keeps its address and is recorded as signed=0 and counted as our miss,
// the same as insertBlockSigns does.
func TestValset_NilVoteRecorded(t *testing.T) {
	ctx := context.Background()
	a, b, c := valAddr(0x11), valAddr(0x22), valAddr(0x33)
	f := &fakeValidators{sets: map[int64][][]byte{99: {a, b, c}}}
	p, tdb, ours := newValsetProcessor(t, ctx, f)

	nilVote := ctypes.CommitSig{BlockIDFlag: ctypes.BlockIDFlagNil, ValidatorAddress: b}
	p.recordBlockSigns(ctx, hashedBlock(100, 0x01, []ctypes.CommitSig{commitSig(a), nilVote, absentSig()}))
	require.NoError(t, p.Flush(ctx))

	signed, ok := signedAt(t, tdb, 99, ours)
	require.True(t, ok, "our nil vote must produce a row")
	require.Equal(t, uint8(0), signed)
	signed, ok = signedAt(t, tdb, 99, sdk.ConsAddress(c).String())
	require.True(t, ok)
	require.Equal(t, uint8(0), signed)
	require.Equal(t, float64(1), testutil.ToFloat64(p.missedBlocks.WithLabelValues(ours, blockdb.SigTypeConsensus)))
	require.Zero(t, testutil.ToFloat64(p.validatorsFallbacks))
}

// After a restart or a skipped gap the previous header is missing, so the set is
// fetched even when the hash matches the cache.
func TestValset_FetchWhenPreviousHeaderMissing(t *testing.T) {
	ctx := context.Background()
	a, b, c := valAddr(0x11), valAddr(0x22), valAddr(0x33)
	f := &fakeValidators{sets: map[int64][][]byte{99: {a, b, c}, 104: {a, b, c}}}
	p, _, _ := newValsetProcessor(t, ctx, f)

	p.recordBlockSigns(ctx, hashedBlock(100, 0x01, []ctypes.CommitSig{commitSig(a), commitSig(b), commitSig(c)}))
	p.recordBlockSigns(ctx, hashedBlock(105, 0x01, []ctypes.CommitSig{commitSig(a), commitSig(b), commitSig(c)}))

	require.Equal(t, []int64{99, 104}, f.calls)
}

func TestValset_FetchErrorFallsBack(t *testing.T) {
	ctx := context.Background()
	a, b, c := valAddr(0x11), valAddr(0x22), valAddr(0x33)
	f := &fakeValidators{err: errors.New("rpc down")}
	p, tdb, ours := newValsetProcessor(t, ctx, f)

	p.recordBlockSigns(ctx, hashedBlock(100, 0x01, []ctypes.CommitSig{commitSig(a), commitSig(b), commitSig(c)}))
	p.recordBlockSigns(ctx, hashedBlock(101, 0x01, []ctypes.CommitSig{commitSig(a), absentSig(), commitSig(c)}))
	require.NoError(t, p.Flush(ctx))

	signed, ok := signedAt(t, tdb, 100, ours)
	require.True(t, ok, "the learned-index path must still record our absence")
	require.Equal(t, uint8(0), signed)
	require.Equal(t, float64(2), testutil.ToFloat64(p.validatorsFallbacks))
}

func TestValset_SizeMismatchFallsBack(t *testing.T) {
	ctx := context.Background()
	a, b, c := valAddr(0x11), valAddr(0x22), valAddr(0x33)
	f := &fakeValidators{sets: map[int64][][]byte{99: {a, b}}}
	p, _, _ := newValsetProcessor(t, ctx, f)

	p.recordBlockSigns(ctx, hashedBlock(100, 0x01, []ctypes.CommitSig{commitSig(a), commitSig(b), commitSig(c)}))

	require.Equal(t, float64(1), testutil.ToFloat64(p.validatorsFallbacks))
}

func TestValset_OrderMismatchFallsBack(t *testing.T) {
	ctx := context.Background()
	a, b, c := valAddr(0x11), valAddr(0x22), valAddr(0x33)
	f := &fakeValidators{sets: map[int64][][]byte{99: {b, a, c}}}
	p, _, _ := newValsetProcessor(t, ctx, f)

	p.recordBlockSigns(ctx, hashedBlock(100, 0x01, []ctypes.CommitSig{commitSig(a), commitSig(b), commitSig(c)}))

	require.Equal(t, float64(1), testutil.ToFloat64(p.validatorsFallbacks))
}
