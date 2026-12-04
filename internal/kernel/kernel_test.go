package kernel

import (
	"reflect"
	"testing"

	"github.com/cedar2025/xboard-node/internal/model"
)

func TestUserDiffReplacesCredentialForSameID(t *testing.T) {
	oldUsers := []model.UserSpec{
		{ID: 1, UUID: "old-credential"},
		{ID: 2, UUID: "unchanged", DeviceLimit: 1},
		{ID: 3, UUID: "removed"},
	}
	newUsers := []model.UserSpec{
		{ID: 1, UUID: "new-credential"},
		{ID: 2, UUID: "unchanged", DeviceLimit: 2},
		{ID: 4, UUID: "added"},
	}

	toAdd, toRemove := UserDiff(oldUsers, newUsers)
	if want := []model.UserSpec{newUsers[0], newUsers[2]}; !reflect.DeepEqual(toAdd, want) {
		t.Fatalf("toAdd = %v, want %v", toAdd, want)
	}
	if want := []model.UserSpec{oldUsers[0], oldUsers[2]}; !reflect.DeepEqual(toRemove, want) {
		t.Fatalf("toRemove = %v, want %v", toRemove, want)
	}
}
