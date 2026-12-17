package node

import "os"

// Preserve the legacy initial read. Local contact authority requires a
// separate audited, handle-relative reread and durable confirmation.
func readInitialTrustFile(path string) ([]byte, error) { return os.ReadFile(path) }
