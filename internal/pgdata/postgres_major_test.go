package pgdata

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestPlanPostgresMajor(t *testing.T) {
	carried := []string{"14", "15", "16", "17", "18", "19"}
	cases := []struct {
		name                          string
		data, requested, imageDefault string
		want                          PostgresMajorPlan
		refused                       string
	}{
		{name: "new cluster takes the image default", imageDefault: "18", want: PostgresMajorPlan{Run: "18"}},
		{name: "new cluster takes the spec's major", requested: "19", imageDefault: "18", want: PostgresMajorPlan{Run: "19"}},
		{name: "existing data runs its own major over the image default", data: "15", imageDefault: "18", want: PostgresMajorPlan{Run: "15"}},
		{name: "spec naming the data's major plans no upgrade", data: "17", requested: "17", imageDefault: "18", want: PostgresMajorPlan{Run: "17"}},
		{name: "spec naming a higher major plans an upgrade", data: "15", requested: "18", imageDefault: "18", want: PostgresMajorPlan{Run: "15", UpgradeTo: "18"}},
		{name: "a downgrade is refused", data: "18", requested: "15", imageDefault: "18", refused: "downgrade"},
		{name: "existing data past end of life still runs", data: "14", imageDefault: "18", want: PostgresMajorPlan{Run: "14"}},
		{name: "existing data past end of life can be upgraded", data: "14", requested: "18", imageDefault: "18", want: PostgresMajorPlan{Run: "14", UpgradeTo: "18"}},
		{name: "data on a major the image lacks is refused", data: "13", imageDefault: "18", refused: "data directory holds PostgreSQL 13"},
		{name: "an upgrade target the image lacks is refused", data: "15", requested: "20", imageDefault: "18", refused: "asks for PostgreSQL 20"},
		{name: "a new cluster on a major the image lacks is refused", requested: "13", imageDefault: "18", refused: "new cluster needs PostgreSQL 13"},
		{name: "a new cluster past end of life is refused", requested: "14", imageDefault: "18", refused: "past end of life"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := planPostgresMajor(tc.data, tc.requested, tc.imageDefault, "15", carried)
			if tc.refused != "" {
				if err == nil || !strings.Contains(err.Error(), tc.refused) {
					t.Fatalf("want refusal containing %q, got plan %+v err %v", tc.refused, got, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestPlanPostgresMajorNeedsABinary(t *testing.T) {
	if _, err := planPostgresMajor("", "", "18", "15", nil); err == nil {
		t.Fatal("an image with no PostgreSQL must be refused")
	}
}

func TestAvailablePostgresMajorsListsMajorsWithAServer(t *testing.T) {
	root := t.TempDir()
	for _, major := range []string{"18", "15", "16"} {
		dir := filepath.Join(root, major, "bin")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if major != "16" {
			if err := os.WriteFile(filepath.Join(dir, "postgres"), nil, 0o755); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.MkdirAll(filepath.Join(root, "common", "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if got, want := AvailablePostgresMajors(root), []string{"15", "18"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v (16 has no server binary; common is not a major)", got, want)
	}
}

func TestDataPostgresMajor(t *testing.T) {
	dir := t.TempDir()
	if got, err := DataPostgresMajor(dir); err != nil || got != "" {
		t.Fatalf("empty PGDATA: got %q %v", got, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte("17\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := DataPostgresMajor(dir); err != nil || got != "17" {
		t.Fatalf("got %q %v", got, err)
	}
}
