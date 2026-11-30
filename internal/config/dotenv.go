package config

import (
	"errors"
	"fmt"
	"os"

	"github.com/joho/godotenv"
)

// DefaultDotEnvPath is the default .env file path in the current working directory.
const DefaultDotEnvPath = ".env"

// LoadDotEnv loads environment variables from path if the file exists.
// Existing OS environment variables take precedence and are never overwritten.
// Missing files are ignored; read or syntax errors fail without exposing values.
func LoadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	vars, err := godotenv.Parse(f)
	if err != nil {
		// Do not wrap the raw parser error because it may echo secret values from the line.
		return fmt.Errorf("parse %s: invalid .env syntax", path)
	}

	for key, val := range vars {
		if _, exists := os.LookupEnv(key); exists {
			continue
		}
		if err := os.Setenv(key, val); err != nil {
			return fmt.Errorf("set env %q from %s: %w", key, path, err)
		}
	}
	return nil
}
