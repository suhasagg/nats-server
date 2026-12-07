// Package checkpoint demonstrates revision-checked agent state persistence.
package checkpoint

import (
	"errors"
	"regexp"

	"github.com/nats-io/nats.go"
)

const MaxCheckpoint = 64 * 1024
var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func key(tenant, run string) (string,error) {
	if !idPattern.MatchString(tenant) || !idPattern.MatchString(run) { return "",errors.New("invalid tenant or run ID") }
	return tenant+"."+run,nil
}

// Save creates a checkpoint if expected is zero; otherwise it updates only
// at the supplied KV revision. A stale worker must reload, not retry blindly.
func Save(kv nats.KeyValue, tenant, run string, expected uint64, state []byte) (uint64,error) {
	k,err:=key(tenant,run)
	if err!=nil { return 0,err }
	if len(state)==0 || len(state)>MaxCheckpoint { return 0,errors.New("invalid checkpoint size") }
	if expected==0 { return kv.Create(k,state) }
	return kv.Update(k,state,expected)
}

func Load(kv nats.KeyValue, tenant, run string) ([]byte,uint64,error) {
	k,err:=key(tenant,run)
	if err!=nil { return nil,0,err }
	e,err:=kv.Get(k)
	if err!=nil { return nil,0,err }
	if len(e.Value())==0 || len(e.Value())>MaxCheckpoint { return nil,0,errors.New("invalid checkpoint size") }
	return append([]byte(nil),e.Value()...),e.Revision(),nil
}
