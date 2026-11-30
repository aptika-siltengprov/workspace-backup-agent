package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadDotEnvMissingFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), ".env")
	if err := LoadDotEnv(missing); err != nil {
		t.Fatalf("LoadDotEnv(missing) = %v, want nil", err)
	}
}

func TestLoadDotEnvSetsUnsetAndRespectsExistingOSVars(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	content := strings.Join([]string{
		"# comment",
		"DOTENV_TEST_NEW=from_dotenv",
		"DOTENV_TEST_EXISTING=from_dotenv_should_not_win",
		`DOTENV_TEST_QUOTED="hello world"`,
		"export DOTENV_TEST_EXPORTED=exported_val",
	}, "\n")
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	t.Setenv("DOTENV_TEST_EXISTING", "from_os")
	// Ensure new vars are cleaned up after test.
	t.Cleanup(func() {
		_ = os.Unsetenv("DOTENV_TEST_NEW")
		_ = os.Unsetenv("DOTENV_TEST_QUOTED")
		_ = os.Unsetenv("DOTENV_TEST_EXPORTED")
	})

	if err := LoadDotEnv(envPath); err != nil {
		t.Fatalf("LoadDotEnv() = %v, want nil", err)
	}

	if got := os.Getenv("DOTENV_TEST_EXISTING"); got != "from_os" {
		t.Errorf("DOTENV_TEST_EXISTING = %q, want %q", got, "from_os")
	}
	if got := os.Getenv("DOTENV_TEST_NEW"); got != "from_dotenv" {
		t.Errorf("DOTENV_TEST_NEW = %q, want %q", got, "from_dotenv")
	}
	if got := os.Getenv("DOTENV_TEST_QUOTED"); got != "hello world" {
		t.Errorf("DOTENV_TEST_QUOTED = %q, want %q", got, "hello world")
	}
	if got := os.Getenv("DOTENV_TEST_EXPORTED"); got != "exported_val" {
		t.Errorf("DOTENV_TEST_EXPORTED = %q, want %q", got, "exported_val")
	}
}

func TestLoadDotEnvSyntaxErrorRedactsSecretValues(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	secretValue := "super_secret_value_12345"
	content := "VALID_KEY=ok\nINVALID LINE WITH " + secretValue + "\n"
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	err := LoadDotEnv(envPath)
	if err == nil {
		t.Fatal("LoadDotEnv() = nil, want syntax error")
	}
	if strings.Contains(err.Error(), secretValue) {
		t.Fatalf("error leaked secret value: %v", err)
	}
}
