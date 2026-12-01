package store

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"testing"
)

type snapshotToken int64
type snapshotTokenPtr *snapshotToken

func (*snapshotToken) Value() (driver.Value, error) { return int64(99), nil }

func TestLazyRowPreservesDefinedAndDirectPointerValuers(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, defined := range []bool{true, false} {
		t.Run(fmt.Sprintf("defined=%v", defined), func(t *testing.T) {
			token := snapshotToken(7)
			var arg any = &token
			want := int64(99)
			if defined {
				arg = snapshotTokenPtr(&token)
				want = 7
			}
			var baseline int64
			if err := s.db.QueryRow("SELECT ?", arg).Scan(&baseline); err != nil || baseline != want {
				t.Fatalf("database/sql baseline = %d, %v; want %d", baseline, err, want)
			}
			if got := reflect.TypeOf(cloneRowArg(arg)); got != reflect.TypeOf(arg) {
				t.Errorf("clone type %v, want %T", got, arg)
			}
			row := s.DB().QueryRow("SELECT ?", arg)
			token = 8
			var got int64
			if err := row.Scan(&got); err != nil || got != want {
				t.Fatalf("lazy value = %d, %v; want %d", got, err, want)
			}
		})
	}
}

func TestLazyRowSnapshotsNullableBytes(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, valid := range []bool{true, false} {
		for _, form := range []string{"value", "pointer", "named"} {
			t.Run(fmt.Sprintf("%s/valid=%v", form, valid), func(t *testing.T) {
				b := []byte("A")
				nullable := sql.Null[[]byte]{V: b, Valid: valid}
				var arg any = nullable
				if form == "pointer" {
					arg = &nullable
				} else if form == "named" {
					arg = sql.Named("bytes", nullable)
				}
				row := s.DB().QueryRow("SELECT hex(?), ? IS NULL", arg, arg)
				b[0] = 'B'
				var hex string
				var isNull bool
				if err := row.Scan(&hex, &isNull); err != nil {
					t.Fatal(err)
				}
				want := ""
				if valid {
					want = "41"
				}
				if hex != want || isNull == valid {
					t.Fatalf("hex=%q null=%v, want %q null=%v", hex, isNull, want, !valid)
				}
			})
		}
	}
}
