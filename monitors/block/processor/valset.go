package processor

import (
	"bytes"
	"context"
	"errors"

	ctypes "github.com/cometbft/cometbft/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	blockdb "github.com/cryptoriums/layer-monitor/db"
)

// ValidatorSetFetcher returns the validator addresses at a height in the order
// CometBFT uses for that height's commit signatures.
type ValidatorSetFetcher interface {
	Validators(ctx context.Context, height int64) ([][]byte, error)
}

var errEmptyValidatorSet = errors.New("empty validator set")

// recordBlockSigns records the LastCommit signatures of blockEv. An absent vote
// carries no address, so every signature is matched by index to the validator set
// of the commit height. That set is cached by validators_hash, read from the
// previous block's header when blocks arrive in order; without it the set is
// fetched for this block only. If the set cannot be used, the learned-index
// logic in insertBlockSigns is used and counted as a fallback.
func (p *Processor) recordBlockSigns(ctx context.Context, blockEv ctypes.EventDataNewBlock) {
	if blockEv.Block == nil {
		return
	}
	height := blockEv.Block.Height
	prevHeight, prevHash := p.prevHeight, p.prevValsHash
	p.prevHeight = height
	p.prevValsHash = blockEv.Block.ValidatorsHash

	if p.cfg.Validators == nil || blockEv.Block.LastCommit == nil || height <= 1 ||
		len(blockEv.Block.LastCommit.Signatures) == 0 {
		p.insertBlockSigns(blockEv)
		return
	}

	commitHeight := height - 1
	var hash []byte
	if prevHeight == commitHeight {
		hash = prevHash
	}
	addrs, err := p.validatorsAt(ctx, commitHeight, hash)
	if err != nil {
		p.validatorsFallback(blockEv, "fetch failed", err)
		return
	}
	sigs := blockEv.Block.LastCommit.Signatures
	if len(addrs) != len(sigs) {
		p.validatorsFallback(blockEv, "size mismatch", nil)
		return
	}
	for i, sig := range sigs {
		if len(sig.ValidatorAddress) != 0 && !bytes.Equal(sig.ValidatorAddress, addrs[i]) {
			p.validatorsFallback(blockEv, "order mismatch", nil)
			return
		}
	}

	blockTime := blockEv.Block.Time
	for i, sig := range sigs {
		if len(sig.ValidatorAddress) == 0 && sig.BlockIDFlag != ctypes.BlockIDFlagAbsent {
			continue
		}
		// Commit = signed; Nil and Absent = missed (same rule as insertBlockSigns).
		var signed uint8
		if sig.BlockIDFlag == ctypes.BlockIDFlagCommit {
			signed = 1
		}
		validatorAddr := sdk.ConsAddress(addrs[i]).String()
		if validatorAddr == p.cfg.ValidatorConsensusAddress {
			// Keep the learned index current for the fallback path.
			p.ourSigIndex = i
			p.ourSigSetSize = len(sigs)
			if signed == 0 {
				p.missedBlocks.WithLabelValues(p.cfg.ValidatorConsensusAddress, blockdb.SigTypeConsensus).Inc()
				if sig.BlockIDFlag == ctypes.BlockIDFlagAbsent {
					p.logger.Warn("our validator was absent from the commit",
						"height", commitHeight, "validator", validatorAddr, "index", i)
				} else {
					p.logger.Warn("our validator missed signing block", "height", commitHeight, "validator", validatorAddr)
				}
			}
		}
		p.blockSignMtx.Lock()
		p.blockSignBuffer = append(p.blockSignBuffer, bufferedBlockSign{
			blockHeight: commitHeight,
			blockTime:   blockTime,
			validator:   validatorAddr,
			signed:      signed,
			sigType:     blockdb.SigTypeConsensus,
		})
		p.blockSignMtx.Unlock()
	}
}

// validatorsAt returns the set at height. A known hash equal to the cached one
// reuses the cache; otherwise the set is fetched, and cached only under a known hash.
func (p *Processor) validatorsAt(ctx context.Context, height int64, hash []byte) ([][]byte, error) {
	if len(hash) != 0 && len(p.valsAddrs) != 0 && bytes.Equal(hash, p.valsHash) {
		return p.valsAddrs, nil
	}
	addrs, err := p.cfg.Validators.Validators(ctx, height)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, errEmptyValidatorSet
	}
	if len(hash) != 0 {
		p.valsHash = append([]byte(nil), hash...)
		p.valsAddrs = addrs
	}
	return addrs, nil
}

func (p *Processor) validatorsFallback(blockEv ctypes.EventDataNewBlock, reason string, err error) {
	p.validatorsFallbacks.Inc()
	p.logger.Warn("validator set not used, attributing commit by learned index",
		"height", blockEv.Block.Height-1, "reason", reason, "error", err)
	p.insertBlockSigns(blockEv)
}
