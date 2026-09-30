package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the relay's configuration file.
//
// An attachment is a credential and a target, and nothing else: the token
// resolves to its connection and subscription, so no identifiers are configured
// here.
type Config struct {
	Mesh        MeshConfig    `yaml:"mesh"`
	Defaults    Defaults      `yaml:"defaults"`
	Attachments []*Attachment `yaml:"attachments"`
	Health      HealthConfig  `yaml:"health"`
}

type MeshConfig struct {
	// URL is the mesh to attach to. Left empty, the Partite cloud endpoint is
	// used, which is what a cloud user wants and what a self-hosted deployment
	// must override.
	URL string `yaml:"url"`
}

type Defaults struct {
	Pool  int           `yaml:"pool"`
	Lease time.Duration `yaml:"lease"`
}

type HealthConfig struct {
	// Address is a loopback address to serve readiness on, for a container
	// probe. Empty disables it. This is the relay's own port, not a new
	// connector on the fronted application.
	Address string `yaml:"address"`
}

type Attachment struct {
	Credential string         `yaml:"credential"`
	Pool       int            `yaml:"pool"`
	Lease      time.Duration  `yaml:"lease"`
	Forward    *ForwardConfig `yaml:"forward"`
	Spawn      *SpawnConfig   `yaml:"spawn"`
}

// TargetPool is the part of a target's configuration that decides how many
// instances of the application it keeps and what picks one.
//
// A transport session serves one message at a time, so the pool is also the
// concurrency limit. That is why it is one setting rather than two that can
// disagree.
type TargetPool struct {
	// Stateful says the application holds state per conversation, so each
	// conversation gets an instance of its own rather than sharing a pool.
	//
	// It is off by default, because a 2026-07-28 server is stateless. Turning it
	// on works only with a single relay: relays on a subscription compete for
	// messages, so two of them serving one conversation is two instances with
	// diverging state.
	Stateful bool `yaml:"stateful"`

	// Pool is how many instances to keep. For a stateful target it caps the
	// conversations served at once rather than sizing a pool.
	Pool int `yaml:"pool"`

	// IdleTimeout reaps an instance nothing has used. Nothing announces that a
	// conversation has ended, so for a stateful target this is the only thing
	// that reclaims one, and it wants to be longer than the conversations that
	// use it.
	IdleTimeout time.Duration `yaml:"idleTimeout"`
}

type ForwardConfig struct {
	TargetPool `yaml:",inline"`

	URL     string            `yaml:"url"`
	Headers map[string]string `yaml:"headers"`
	// Timeout bounds one request to the application. Zero means no timeout,
	// which is usually right: a tool may legitimately take minutes, and the
	// lease is what protects against a hang.
	Timeout time.Duration `yaml:"timeout"`
}

type SpawnConfig struct {
	TargetPool `yaml:",inline"`

	Command string            `yaml:"command"`
	Args    []string          `yaml:"args"`
	Env     map[string]string `yaml:"env"`
	WorkDir string            `yaml:"workDir"`
}

const (
	defaultPool        = 8
	defaultIdleTimeout = 10 * time.Minute
)

// LoadConfig reads a configuration file and resolves it.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	// Unknown keys are an error rather than silence. A misspelled setting looks
	// configured and does nothing, which is the same class of mistake as an unset
	// ${VAR} below and surfaces just as late.
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)

	var cfg Config
	if err := decoder.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}
	if err := cfg.resolve(); err != nil {
		return nil, fmt.Errorf("in %s: %w", path, err)
	}
	return &cfg, nil
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// expandEnv replaces ${VAR} references. Secrets are never literals in the file,
// so an unset variable is an error rather than an empty string: silently
// attaching with no credential produces a confusing 401 instead of a clear
// configuration error.
func expandEnv(in string) (string, error) {
	var missing []string
	out := envRef.ReplaceAllStringFunc(in, func(match string) string {
		name := envRef.FindStringSubmatch(match)[1]
		value, ok := os.LookupEnv(name)
		if !ok {
			missing = append(missing, name)
			return ""
		}
		return value
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("these environment variables are referenced but not set: %s", strings.Join(missing, ", "))
	}
	return out, nil
}

func (c *Config) resolve() error {
	if len(c.Attachments) == 0 {
		return errors.New("no attachments configured")
	}
	if c.Defaults.Pool == 0 {
		c.Defaults.Pool = defaultPool
	}

	var err error
	if c.Mesh.URL, err = expandEnv(c.Mesh.URL); err != nil {
		return err
	}

	for i, a := range c.Attachments {
		if err := a.resolve(c.Defaults); err != nil {
			return fmt.Errorf("attachment %d: %w", i+1, err)
		}
	}
	return nil
}

// Secrets returns every secret the relay holds, so a spawned child's environment
// can be stripped of them.
//
// A spawn target's own env is deliberately left out: those values were configured
// to be given to the child. Everything here was configured for the relay's own use,
// and a child that can read the relay's credential can attach to mesh as the relay.
func (c *Config) Secrets() []string {
	var out []string
	for _, a := range c.Attachments {
		if a == nil {
			continue
		}
		out = append(out, a.Credential)
		if a.Forward != nil {
			for _, value := range a.Forward.Headers {
				out = append(out, value)
			}
		}
	}
	return out
}

func (a *Attachment) resolve(defaults Defaults) error {
	var err error
	if a.Credential, err = expandEnv(a.Credential); err != nil {
		return err
	}
	if a.Credential == "" {
		return errors.New("no credential")
	}
	if a.Pool == 0 {
		a.Pool = defaults.Pool
	}
	if a.Lease == 0 {
		a.Lease = defaults.Lease
	}

	switch {
	case a.Forward != nil && a.Spawn != nil:
		return errors.New("has both a forward and a spawn target; it needs exactly one")
	case a.Forward != nil:
		if a.Forward.URL, err = expandEnv(a.Forward.URL); err != nil {
			return err
		}
		if a.Forward.URL == "" {
			return errors.New("forward target has no url")
		}
		for name, value := range a.Forward.Headers {
			if a.Forward.Headers[name], err = expandEnv(value); err != nil {
				return fmt.Errorf("header %s: %w", name, err)
			}
		}
		a.Forward.TargetPool.resolve(a.Pool)
	case a.Spawn != nil:
		if a.Spawn.Command == "" {
			return errors.New("spawn target has no command")
		}
		for name, value := range a.Spawn.Env {
			if a.Spawn.Env[name], err = expandEnv(value); err != nil {
				return fmt.Errorf("env %s: %w", name, err)
			}
		}
		a.Spawn.TargetPool.resolve(a.Pool)
	default:
		return errors.New("has no target; it needs a forward or a spawn target")
	}
	return nil
}

func (p *TargetPool) resolve(attachmentPool int) {
	if p.Pool == 0 {
		p.Pool = attachmentPool
	}
	if p.Pool == 0 {
		p.Pool = defaultPool
	}
	if p.IdleTimeout == 0 {
		p.IdleTimeout = defaultIdleTimeout
	}
}
