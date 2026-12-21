package datasource

import (
	"io"
	"os"
)

// Windows reads one Parquet file at a time during vector preparation.
func mapReadOnly(f *os.File, size int) ([]byte, error) {
	data := make([]byte, size)
	_, err := io.ReadFull(f, data)
	return data, err
}

func (m *MemoryMappedFile) Unmap() {
	m.Data = nil
}
