// Package advisory normalizes JetStream terminal delivery evidence.
package advisory

import (
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

const MaxAdvisoryBytes = 16 * 1024

type Failure struct {
	ID string `json:"id"`
	Kind string `json:"kind"`
	Stream string `json:"stream"`
	Consumer string `json:"consumer"`
	Domain string `json:"domain,omitempty"`
	Sequence uint64 `json:"stream_seq"`
	Deliveries uint64 `json:"deliveries"`
}

// Parse accepts only terminal-delivery advisory schemas for a configured stream
// and consumer and checks that the subject agrees with the body. It does not
// fetch task content, republish messages, or authorize remediation.
func Parse(subject string, payload []byte, stream, consumer string) (Failure,error) {
	var out Failure
	if len(payload)==0 || len(payload)>MaxAdvisoryBytes || !utf8.Valid(payload) {
		return out,errors.New("invalid advisory payload")
	}
	for _, name:=range []string{stream,consumer} {
		if name=="" || len(name)>256 || strings.ContainsAny(name,".*> \t\r\n/\\") {
			return out,errors.New("invalid configured identity")
		}
	}
	var event struct {
		Failure
		Type string `json:"type"`
	}
	if err:=json.Unmarshal(payload,&event);err!=nil { return out,err }
	if event.Stream!=stream || event.Consumer!=consumer || event.ID=="" || len(event.ID)>128 ||
		len(event.Domain)>256 || event.Sequence==0 || event.Deliveries==0 {
		return out,errors.New("invalid advisory identity")
	}
	switch event.Type {
	case "io.nats.jetstream.advisory.v1.max_deliver":
		if subject!="$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES."+stream+"."+consumer { return out,errors.New("subject mismatch") }
		event.Kind="max_deliver"
	case "io.nats.jetstream.advisory.v1.terminated":
		if subject!="$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED."+stream+"."+consumer { return out,errors.New("subject mismatch") }
		event.Kind="terminated"
	default:
		return out,errors.New("unsupported advisory type")
	}
	return event.Failure,nil
}
