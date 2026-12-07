package checkpoint

import (
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func TestInvalidCheckpoint(t *testing.T){
	for _,id:=range []string{"","a.*","a.b","a>"}{
		if _,err:=Save(nil,id,"run",0,[]byte("x"));err==nil{t.Fatal("accepted bad tenant")}
	}
	if _,err:=Save(nil,"a","run",0,make([]byte,MaxCheckpoint+1));err==nil{t.Fatal("accepted large state")}
}

func TestCheckpointCAS(t *testing.T){
	s,err:=server.NewServer(&server.Options{Port:-1,JetStream:true,StoreDir:t.TempDir()})
	if err!=nil{t.Fatal(err)}
	go s.Start()
	defer s.Shutdown()
	if !s.ReadyForConnections(10*time.Second){t.Fatal("server not ready")}
	nc,err:=nats.Connect(s.ClientURL())
	if err!=nil{t.Fatal(err)}
	defer nc.Close()
	js,err:=nc.JetStream()
	if err!=nil{t.Fatal(err)}
	kv,err:=js.CreateKeyValue(&nats.KeyValueConfig{Bucket:"CHECKPOINTS",Storage:nats.MemoryStorage})
	if err!=nil{t.Fatal(err)}
	first,err:=Save(kv,"a","run",0,[]byte("one"))
	if err!=nil{t.Fatal(err)}
	if _,err:=Save(kv,"a","run",0,[]byte("duplicate"));err==nil{t.Fatal("duplicate created")}
	second,err:=Save(kv,"a","run",first,[]byte("two"))
	if err!=nil||second<=first{t.Fatalf("update: %d %v",second,err)}
	if _,err:=Save(kv,"a","run",first,[]byte("stale"));err==nil{t.Fatal("stale revision accepted")}
	value,rev,err:=Load(kv,"a","run")
	if err!=nil||rev!=second||string(value)!="two"{t.Fatalf("load: %q %d %v",value,rev,err)}
	if _,err:=Save(kv,"b","run",0,[]byte("other"));err!=nil{t.Fatal(err)}
	value,_,err=Load(kv,"a","run")
	if err!=nil||string(value)!="two"{t.Fatal("tenant collision")}
}
