package main

import (
	"os"

	"dropschema/internal/cleaner"
)

func main() {
	os.Exit(cleaner.Run())
}
