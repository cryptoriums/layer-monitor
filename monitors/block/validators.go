package block

import (
	"context"
	"errors"

	rpchttp "github.com/cometbft/cometbft/rpc/client/http"
)

const validatorsPerPage = 100

// Validators returns the validator addresses at height in the set's order, which
// is the order of that height's commit signatures. Nodes are tried in turn.
func (f *rpcFetcher) Validators(ctx context.Context, height int64) ([][]byte, error) {
	var errs []error
	for _, cli := range f.clients {
		addrs, err := validatorsFrom(ctx, cli, height)
		if err == nil {
			return addrs, nil
		}
		errs = append(errs, err)
	}
	return nil, errors.Join(errs...)
}

func validatorsFrom(ctx context.Context, cli *rpchttp.HTTP, height int64) ([][]byte, error) {
	rCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	h := height
	perPage := validatorsPerPage
	var addrs [][]byte
	for page := 1; ; page++ {
		res, err := cli.Validators(rCtx, &h, &page, &perPage)
		if err != nil {
			return nil, err
		}
		for _, v := range res.Validators {
			addrs = append(addrs, []byte(v.Address))
		}
		if len(res.Validators) == 0 || len(addrs) >= res.Total {
			return addrs, nil
		}
	}
}
