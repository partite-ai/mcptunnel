package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing config: %v", err)
	}
	return path
}

// An attachment is a credential and a target, and nothing else: the token
// resolves to its connection and subscription.
func TestLoadConfig(t *testing.T) {
	t.Setenv("RELAY_TOKEN", "prt_tk_ABC_secret")
	t.Setenv("APP_SECRET", "shared")

	path := writeConfig(t, `
defaults:
  pool: 4
attachments:
  - credential: ${RELAY_TOKEN}
    forward:
      url: http://127.0.0.1:8080/mcp
      headers:
        X-Partite-Relay-Secret: ${APP_SECRET}
  - credential: ${RELAY_TOKEN}
    spawn:
      command: python
      args: [server.py]
      passEnv: [PYTHONPATH]
      env:
        PYTHONUNBUFFERED: "1"
`)

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if len(cfg.Attachments) != 2 {
		t.Fatalf("expected two attachments, got %d", len(cfg.Attachments))
	}

	first := cfg.Attachments[0]
	if first.Credential != "prt_tk_ABC_secret" {
		t.Fatalf("credential was not expanded: %q", first.Credential)
	}
	if first.Forward.Headers["X-Partite-Relay-Secret"] != "shared" {
		t.Fatalf("header was not expanded: %q", first.Forward.Headers["X-Partite-Relay-Secret"])
	}
	if first.Pool != 4 {
		t.Fatalf("defaults were not applied: %+v", first)
	}
	if first.Forward.Pool != 4 {
		t.Fatalf("the attachment's pool did not reach the target: %+v", first.Forward)
	}

	// Stateless is the default, because a 2026-07-28 server is stateless.
	second := cfg.Attachments[1]
	if second.Spawn.Stateful {
		t.Fatal("a target should not hold state unless it says so")
	}
	if second.Spawn.Pool != 4 || second.Spawn.IdleTimeout != defaultIdleTimeout {
		t.Fatalf("spawn defaults were not applied: %+v", second.Spawn)
	}

	// A child is given what it is named and nothing else, so both ways of naming
	// one have to survive loading.
	if len(second.Spawn.PassEnv) != 1 || second.Spawn.PassEnv[0] != "PYTHONPATH" {
		t.Fatalf("passEnv was lost: %+v", second.Spawn)
	}
	if second.Spawn.Env["PYTHONUNBUFFERED"] != "1" {
		t.Fatalf("env was lost: %+v", second.Spawn)
	}
}

// An unset variable is an error rather than an empty string. Attaching with no
// credential would otherwise produce a confusing 401 instead of a clear
// configuration error.
func TestLoadConfigRejectsUnsetEnvironment(t *testing.T) {
	path := writeConfig(t, `
attachments:
  - credential: ${DEFINITELY_NOT_SET_RELAY_TOKEN}
    forward:
      url: http://127.0.0.1:8080/mcp
`)

	_, err := LoadConfig(path)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !strings.Contains(err.Error(), "DEFINITELY_NOT_SET_RELAY_TOKEN") {
		t.Fatalf("expected the error to name the variable, got %v", err)
	}
}

func TestLoadConfigRejectsBadAttachments(t *testing.T) {
	t.Setenv("RELAY_TOKEN", "prt_tk_ABC_secret")

	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "no attachments",
			body: "attachments: []\n",
			want: "no attachments",
		},
		{
			name: "no target",
			body: "attachments:\n  - credential: ${RELAY_TOKEN}\n",
			want: "no target",
		},
		{
			name: "two targets",
			body: "attachments:\n  - credential: ${RELAY_TOKEN}\n    forward:\n      url: http://127.0.0.1/mcp\n    spawn:\n      command: python\n",
			want: "exactly one",
		},
		{
			name: "no credential",
			body: "attachments:\n  - forward:\n      url: http://127.0.0.1/mcp\n",
			want: "no credential",
		},
		{
			name: "forward without a url",
			body: "attachments:\n  - credential: ${RELAY_TOKEN}\n    forward: {}\n",
			want: "no url",
		},
		{
			name: "spawn without a command",
			body: "attachments:\n  - credential: ${RELAY_TOKEN}\n    spawn: {}\n",
			want: "no command",
		},
		{
			// A misspelled setting looks configured and does nothing.
			name: "unknown setting",
			body: "attachments:\n  - credential: ${RELAY_TOKEN}\n    spawn:\n      command: python\n      statefull: true\n",
			want: "field statefull not found",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := LoadConfig(writeConfig(t, test.body))
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("expected an error mentioning %q, got %v", test.want, err)
			}
		})
	}
}

// The laptop case needs no file and no ids: a bare -- means spawn, and the
// credential comes from the environment.
func TestFlagsConfigureASpawnAttachment(t *testing.T) {
	t.Setenv(tokenEnv, "prt_tk_ABC_secret")

	f, err := parseFlags("test", []string{"--", "python", "server.py"})
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	cfg, err := f.configure()
	if err != nil {
		t.Fatalf("configure: %v", err)
	}

	if len(cfg.Attachments) != 1 {
		t.Fatalf("expected one attachment, got %d", len(cfg.Attachments))
	}
	spawn := cfg.Attachments[0].Spawn
	if spawn == nil || spawn.Command != "python" || len(spawn.Args) != 1 || spawn.Args[0] != "server.py" {
		t.Fatalf("expected the spawn command from the command line, got %+v", spawn)
	}
	// No URL means the cloud endpoint, which is what a cloud user wants.
	if cfg.Mesh.URL != "" {
		t.Fatalf("expected no mesh URL, got %q", cfg.Mesh.URL)
	}
}

func TestFlagsConfigureAForwardAttachment(t *testing.T) {
	t.Setenv(tokenEnv, "prt_tk_ABC_secret")

	f, err := parseFlags("test", []string{"-forward", "http://127.0.0.1:3000/mcp"})
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	cfg, err := f.configure()
	if err != nil {
		t.Fatalf("configure: %v", err)
	}
	if cfg.Attachments[0].Forward == nil || cfg.Attachments[0].Forward.URL != "http://127.0.0.1:3000/mcp" {
		t.Fatalf("expected a forward target, got %+v", cfg.Attachments[0])
	}
}

func TestFlagsRequireACredential(t *testing.T) {
	t.Setenv(tokenEnv, "")

	f, err := parseFlags("test", []string{"-forward", "http://127.0.0.1:3000/mcp"})
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if _, err := f.configure(); err == nil || !strings.Contains(err.Error(), tokenEnv) {
		t.Fatalf("expected an error naming %s, got %v", tokenEnv, err)
	}
}

func TestFlagsRejectBothTargets(t *testing.T) {
	t.Setenv(tokenEnv, "prt_tk_ABC_secret")

	f, err := parseFlags("test", []string{"-forward", "http://127.0.0.1:3000/mcp", "--", "python"})
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if _, err := f.configure(); err == nil {
		t.Fatal("expected an error when both a forward URL and a spawn command are given")
	}
}
