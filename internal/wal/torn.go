package wal

// noRecordFrom will tell a write that a power cut interrupted from real damage.
// Until then every bad byte is treated as damage, which is safe but makes a
// server refuse to start after an unlucky power cut.
func noRecordFrom(b []byte, seq uint64, from int) bool { return false }
