package webapi

import (
	"net/http"
	"reflect"

	"github.com/cplieger/go/core/errcode"
	"github.com/cplieger/go/httpwire"
	"go.escarcelle.dev/tocsin/internal/config"
)

// schemeBeatToken is the table's one scheme: a beat token from TOCSIN_BEAT_TOKENS
// sent as a bearer token.
const schemeBeatToken = "beat_token"

// beatID is a ping's beat id, bounded as config bounds BEATS.
type beatID string

// Bytes bounds a beat id to the ids BEATS admits.
func (beatID) Bytes() (lo, hi int) { return 1, config.MaxBeatIDLen }

// pingParams is a beats.ping path.
type pingParams struct {
	ID beatID `json:"id"`
}

// Table answers tocsin's API table: the ping row and the document and
// reference rows under /api, and the API catalog at /.well-known/api-catalog.
func Table() *httpwire.Table {
	description := httpwire.DescriptionAdapter()
	return &httpwire.Table{
		Catalog: catalog,
		Prefix:  "/api",
		Schemes: []httpwire.Scheme{{Name: schemeBeatToken, Kind: httpwire.SchemeBearer}},
		Areas: []httpwire.Area{
			{Name: "beats", Description: "A beat is one watched job; a ping records that the job ran."},
		},
		// The description rows: the document, its reference page, its version and the
		// RFC 9727 API catalog, at /.well-known/api-catalog.
		Adapters: []httpwire.AdapterUse{{
			Adapter: &description,
			Mount:   []string{httpwire.DocumentRow, httpwire.ReferenceRow, httpwire.APICatalogRow, httpwire.VersionRow},
		}},
		Endpoints: []httpwire.Endpoint{{
			Name: "beats.ping", Method: http.MethodPost, Path: "/beats/{id}/ping",
			Summary: "Record a ping",
			Description: "Records that the beat's job ran, which re-arms its deadline. " +
				"A sender may repeat a ping it got no answer to: a repeat only re-arms the deadline once more. " +
				"Send a token from `TOCSIN_BEAT_TOKENS` whose line covers the beat as `Authorization: Bearer <token>`. " +
				"The body is ignored and never read. " +
				"A ping that carries `Idempotency-Key`, `Account-Expect` or another release's `Wire-Version` is refused. " +
				"A client past its failed-token limit is answered `too_many_token_failures` whatever it sent, and a token over its request rate `rate_limited`; " +
				"a refused ping records nothing, except that a throttled ping whose token covers its beat is still recorded within the token's rate.",
			Access: httpwire.Access{Class: httpwire.Key, Schemes: []string{schemeBeatToken}},
			Params: reflect.TypeFor[pingParams](),
			Codes:  []errcode.Code{codeShuttingDown},
		}},
	}
}
