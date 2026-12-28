package config

import "testing"

func TestAMoveSourceIsReadFromItsAppAndPorts(t *testing.T) {
	c := &Config{AppName: "target", MoveFrom: "source", MoveFromPorts: "31000, 31001,31002"}
	src, ok, err := c.MoveSource()
	if err != nil || !ok || src != (MoveSource{App: "source", PGPort: 31000, APIPort: 31001, EtcdPort: 31002}) {
		t.Fatalf("got %+v %v %v", src, ok, err)
	}
	if _, ok, err := (&Config{AppName: "target"}).MoveSource(); ok || err != nil {
		t.Fatalf("a cluster that moves nothing: ok %v err %v", ok, err)
	}
	for _, bad := range []*Config{
		{AppName: "target", MoveFrom: "Target", MoveFromPorts: "1,2,3"},
		{AppName: "target", MoveFrom: "source", MoveFromPorts: "1,2"},
		{AppName: "target", MoveFrom: "source", MoveFromPorts: "1,2,x"},
		{AppName: "target", MoveFrom: "source", MoveFromPorts: "1,2,70000"},
	} {
		if _, ok, err := bad.MoveSource(); err == nil || ok {
			t.Errorf("%+v: want an error", bad)
		}
	}
}

func TestAMoveSourceSurvivesTheClusterEnv(t *testing.T) {
	c := &Config{}
	c.applyKV("MOVE_FROM", decodeShellValue(shellQuoteValue("source")))
	c.applyKV("MOVE_FROM_PORTS", decodeShellValue(shellQuoteValue("1,2,3")))
	c.applyKV("MOVE_SOURCE_SYSTEM_ID", decodeShellValue(shellQuoteValue("7658016226426196166")))
	if c.MoveFrom != "source" || c.MoveFromPorts != "1,2,3" || c.MoveSourceSystemID != "7658016226426196166" {
		t.Fatalf("got %q %q %q", c.MoveFrom, c.MoveFromPorts, c.MoveSourceSystemID)
	}
	if c.ExpectedSystemID != "" {
		t.Fatalf("the source's identity became the cluster's: %q", c.ExpectedSystemID)
	}
}
