package store

import (
	"database/sql/driver"
	"testing"
)

type review64519Valuer struct{}

func (*review64519Valuer) Value() (driver.Value, error) { return "nil-meaning", nil }

type review64519Bytes []byte

func TestCloneRowArgPreservesTypedNilValuerAndSnapshotsDefinedBytes(t *testing.T) {
	var v *review64519Valuer
	got, ok := cloneRowArg(v).(*review64519Valuer)
	if !ok || got != nil {
		t.Fatalf("typed nil lost: %#v", got)
	}
	result, err := driver.DefaultParameterConverter.ConvertValue(cloneRowArg(v))
	if err != nil || result != "nil-meaning" {
		t.Fatalf("conversion: %v, %v", result, err)
	}
	original := review64519Bytes{1, 2}
	copy := cloneRowArg(original).(review64519Bytes)
	original[0] = 9
	if copy[0] != 1 {
		t.Fatalf("defined slice was not copied: %v", copy)
	}
}
