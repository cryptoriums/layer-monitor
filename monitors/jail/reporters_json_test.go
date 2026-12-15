package jail

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

const twoBitReporterAddr = "tellor1qqmzftp7fpmdfg4e7r5z94y8wtzvgep503fary"

// twoBitReportersJSON returns a Layer v6.2.0 style response, which includes two_bit_address.
func twoBitReportersJSON(jailed, withPagination bool) string {
	j := "false"
	if jailed {
		j = "true"
	}
	s := `{"reporters":[{"address":"` + twoBitReporterAddr + `","metadata":{"min_tokens_required":"1000000","commission_rate":"0.500000000000000000","jailed":` + j + `,"jailed_until":"0001-01-01T00:00:00Z","moniker":"Naruto","last_updated":"0001-01-01T00:00:00Z"},"power":"0","two_bit_address":""}]`
	if withPagination {
		s += `,"pagination":{"next_key":null,"total":"1"}`
	}
	return s + `}`
}

func TestCheckJailStatus_TwoBitAddress(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/tellor-io/layer/reporter/reporters":
			_, _ = w.Write([]byte(twoBitReportersJSON(false, true)))
		case "/tellor-io/layer/reporter/jailed-reporters":
			_, _ = w.Write([]byte(twoBitReportersJSON(true, false)))
		case "/cosmos/staking/v1beta1/validators":
			_, _ = w.Write(mockValidatorsResponse(nil))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	monitor := newTestMonitor(t, Config{
		LayerAPIURLs:  []string{server.URL},
		WalletAddress: twoBitReporterAddr,
		CheckInterval: time.Minute,
	})
	ctx := context.Background()

	require.Len(t, monitor.fetchAllReporters(ctx), 1)
	jailed := monitor.fetchJailedReporters(ctx)
	require.Len(t, jailed, 1)
	require.True(t, jailed[0].Metadata.Jailed)

	monitor.checkJailStatus(ctx)
	require.Equal(t, float64(1), testutil.ToFloat64(monitor.ourReporterJailed))
	require.Equal(t, float64(1), testutil.ToFloat64(monitor.totalJailedReporters))
}
