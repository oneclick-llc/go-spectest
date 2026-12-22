package spectest_test

import (
	"fmt"
	"testing"

	"github.com/oneclick-llc/go-spectest"
)

func TestDependencyFailureString(t *testing.T) {
	tests := []struct {
		failure spectest.DependencyFailure
		want    string
	}{
		{spectest.FailureNone, "none"},
		{spectest.FailureUnavailable, "unavailable"},
		{spectest.FailureTimeout, "timeout"},
		{spectest.DependencyFailure(99), "DependencyFailure(99)"},
	}

	for _, tc := range tests {
		if got := tc.failure.String(); got != tc.want {
			t.Errorf("DependencyFailure(%d).String() = %q, want %q", tc.failure, got, tc.want)
		}
		if got := fmt.Sprintf("%s", tc.failure); got != tc.want {
			t.Errorf("fmt.Sprintf(%%s, DependencyFailure(%d)) = %q, want %q", tc.failure, got, tc.want)
		}
	}
}
