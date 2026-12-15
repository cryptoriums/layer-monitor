package web

import (
	"testing"

	"github.com/stretchr/testify/require"
	reportertypes "github.com/tellor-io/layer/x/reporter/types"
)

// Layer v6.2.0 added two_bit_address to Reporter; the reporters response must still decode.
func TestUnmarshalReportersJSON_TwoBitAddress(t *testing.T) {
	body := []byte(`{"reporters":[{"address":"tellor1qqmzftp7fpmdfg4e7r5z94y8wtzvgep503fary","metadata":{"min_tokens_required":"1000000","commission_rate":"0.500000000000000000","jailed":false,"jailed_until":"0001-01-01T00:00:00Z","moniker":"Naruto","last_updated":"0001-01-01T00:00:00Z"},"power":"0","two_bit_address":""}],"pagination":{"next_key":null,"total":"1"}}`)

	var result reportertypes.QueryReportersResponse
	require.NoError(t, unmarshalReportersJSON(body, &result))
	require.Len(t, result.Reporters, 1)
	r := result.Reporters[0]
	require.Equal(t, "tellor1qqmzftp7fpmdfg4e7r5z94y8wtzvgep503fary", r.Address)
	require.Equal(t, "Naruto", r.Metadata.Moniker)
	require.Equal(t, "1000000", r.Metadata.MinTokensRequired.String())
	require.Equal(t, "0.500000000000000000", r.Metadata.CommissionRate.String())
}
