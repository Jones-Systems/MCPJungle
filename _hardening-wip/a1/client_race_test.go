//go:build linux || darwin

package mcp

import (
	"context"
	"os/exec"
	"testing"
	"time"
)

func TestTransportOwnedRegistrationCancellationRacingCleanExitIsReaped(t *testing.T) {
	root, commands := transportOwnedRegistrationHarness(t)
	launch := registrationCommandContext
	registrationCommandContext = func(ctx context.Context, command string, args ...string) *exec.Cmd {
		cmd := launch(ctx, command, args...)
		// A kill that reaches a process already exiting succeeds without changing its status.
		cmd.Cancel = func() error { return nil }
		return cmd
	}
	m, _ := registrationService(t)
	s := transportOwnedRegistrationFixture(t, root, "clean-exit-race", map[string]string{"MCPJUNGLE_OWNED_NO_INIT": "1"})
	input := registrationInputFor(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if err := m.RegisterManagedMcpServer(ctx, input, s); err == nil {
		t.Fatal("canceled registration succeeded")
	}
	assertOwnedTransportWait(t, commands())
	if outcome, err := m.ResolveRegistration(context.Background(), s.Name, input); err != nil || outcome != "absent" {
		t.Fatalf("reaped client left the name quarantined: outcome=%q err=%v", outcome, err)
	}
}
