package advisory

import (
	"strings"
	"testing"
)

func TestParseTerminalAdvisory(t *testing.T) {
	for _,tc:=range []struct{kind,typ,subject string}{
		{"max_deliver","max_deliver","MAX_DELIVERIES"},
		{"terminated","terminated","MSG_TERMINATED"},
	}{
		payload:=[]byte(`{"type":"io.nats.jetstream.advisory.v1.`+tc.typ+`","id":"event","stream":"TASKS","consumer":"worker","stream_seq":42,"deliveries":3,"reason":"private"}`)
		subject:="$JS.EVENT.ADVISORY.CONSUMER."+tc.subject+".TASKS.worker"
		got,err:=Parse(subject,payload,"TASKS","worker")
		if err!=nil||got.Kind!=tc.kind||got.Sequence!=42||got.Deliveries!=3||got.ID!="event"{t.Fatalf("unexpected result %+v %v",got,err)}
		if _,err:=Parse(subject+".other",payload,"TASKS","worker");err==nil{t.Fatal("subject mismatch accepted")}
		if _,err:=Parse(subject,payload,"OTHER","worker");err==nil{t.Fatal("foreign stream accepted")}
	}
}
func TestRejectInvalidAdvisory(t *testing.T){
	const subject="$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.TASKS.worker"
	for _,payload:=range []string{
		`{}`,`{"type":"unknown","id":"x","stream":"TASKS","consumer":"worker","stream_seq":42,"deliveries":3}`,
		`{"type":"io.nats.jetstream.advisory.v1.max_deliver","id":"x","stream":"TASKS","consumer":"worker","stream_seq":0,"deliveries":3}`,
		strings.Repeat(" ",MaxAdvisoryBytes+1),
	}{
		if _,err:=Parse(subject,[]byte(payload),"TASKS","worker");err==nil{t.Fatal("invalid advisory accepted")}
	}
}
