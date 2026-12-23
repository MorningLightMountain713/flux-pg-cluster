package config

import (
	"fmt"
	"reflect"
	"testing"
)

func withFormerNames(t *testing.T, names map[string][]string) {
	t.Helper()
	kept := formerNames
	formerNames = names
	t.Cleanup(func() { formerNames = kept })
}

func TestASettingIsReadUnderItsOwnNameAndElseUnderAFormerOne(t *testing.T) {
	withFormerNames(t, map[string][]string{"NEW_NAME": {"FIRST_NAME", "SECOND_NAME"}})
	cases := []struct {
		what      string
		env       map[string]string
		wantValue string
		wantSet   bool
	}{
		{"nothing set", nil, "", false},
		{"its own name", map[string]string{"NEW_NAME": "a"}, "a", true},
		{"a former name alone", map[string]string{"SECOND_NAME": "b"}, "b", true},
		{"the first former name before the second", map[string]string{"FIRST_NAME": "a", "SECOND_NAME": "b"}, "a", true},
		{"its own name before a former one", map[string]string{"NEW_NAME": "a", "FIRST_NAME": "b"}, "a", true},
		{"its own name empty, a former one set", map[string]string{"NEW_NAME": "", "FIRST_NAME": "b"}, "b", true},
		{"set to nothing under every name", map[string]string{"NEW_NAME": "", "FIRST_NAME": ""}, "", true},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			if got, set := lookup("NEW_NAME"); got != c.wantValue || set != c.wantSet {
				t.Fatalf("lookup = %q, %v; want %q, %v", got, set, c.wantValue, c.wantSet)
			}
			if got := env("NEW_NAME", "default"); (c.wantValue == "" && got != "default") || (c.wantValue != "" && got != c.wantValue) {
				t.Fatalf("env = %q", got)
			}
			if got := InEnvironment("NEW_NAME"); got != c.wantSet {
				t.Fatalf("InEnvironment = %v", got)
			}
		})
	}
}

func TestEveryReaderOfTheEnvironmentTakesAFormerName(t *testing.T) {
	withFormerNames(t, map[string][]string{"NEW_NAME": {"OLD_NAME"}})
	t.Setenv("OLD_NAME", "7")
	if envInt("NEW_NAME", 1) != 7 || envIntOr("NEW_NAME", 1) != 7 || envInt64Or("NEW_NAME", 1) != 7 || envStrOr("NEW_NAME", "x") != "7" {
		t.Fatal("a number set under a former name was not read")
	}
	t.Setenv("OLD_NAME", "true")
	if !envBool("NEW_NAME", false) || !envBoolOr("NEW_NAME", false) {
		t.Fatal("a switch set under a former name was not read")
	}
}

func TestTheFormerNamesInUseAreListedWithTheOnesOverruled(t *testing.T) {
	withFormerNames(t, map[string][]string{"A_NEW": {"A_OLD"}, "B_NEW": {"B_OLD"}, "C_NEW": {"C_OLD"}, "D_NEW": {"D_OLD"}})
	t.Setenv("A_OLD", "1")
	t.Setenv("B_OLD", "1")
	t.Setenv("B_NEW", "2")
	t.Setenv("C_OLD", "1")
	t.Setenv("C_NEW", "1")
	t.Setenv("D_NEW", "1")
	want := []FormerName{{Former: "A_OLD", Name: "A_NEW"}, {Former: "B_OLD", Name: "B_NEW", Overruled: true}, {Former: "C_OLD", Name: "C_NEW"}}
	if got := FormerNamesInUse(); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
}

func TestTheSettingsWithoutEffectAreNamedWhenSet(t *testing.T) {
	if got := SettingsWithoutEffect(); len(got) != 0 {
		t.Fatalf("none is set: %v", got)
	}
	t.Setenv("ALLOW_PG_DATA_WIPE", "true")
	if got := SettingsWithoutEffect(); !reflect.DeepEqual(got, []string{"ALLOW_PG_DATA_WIPE"}) {
		t.Fatalf("got %v", got)
	}
}

func TestEitherFormerNameOfTheCreationSwitchTurnsItOn(t *testing.T) {
	cases := []struct {
		env  map[string]string
		want bool
	}{
		{nil, false},
		{map[string]string{"CREATE_CLUSTER_WHEN_EMPTY": "true"}, true},
		{map[string]string{"AUTO_BOOTSTRAP_IF_FRESH": "true", "ALLOW_NEW_CLUSTER_BOOTSTRAP": "false"}, true},
		{map[string]string{"AUTO_BOOTSTRAP_IF_FRESH": "false", "ALLOW_NEW_CLUSTER_BOOTSTRAP": "true"}, true},
		{map[string]string{"AUTO_BOOTSTRAP_IF_FRESH": "false", "ALLOW_NEW_CLUSTER_BOOTSTRAP": "false"}, false},
		{map[string]string{"CREATE_CLUSTER_WHEN_EMPTY": "false", "AUTO_BOOTSTRAP_IF_FRESH": "true"}, false},
		{map[string]string{"CREATE_CLUSTER_WHEN_EMPTY": "", "ALLOW_NEW_CLUSTER_BOOTSTRAP": "true"}, true},
	}
	for _, c := range cases {
		t.Run(fmt.Sprint(c.env), func(t *testing.T) {
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			if got := FromEnv().CreateClusterWhenEmpty; got != c.want {
				t.Fatalf("got %v", got)
			}
		})
	}
}
