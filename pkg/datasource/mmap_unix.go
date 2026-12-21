//go:build unix

package datasource

import (
	"os"
	"runtime"
	"syscall"
)

func mapReadOnly(f *os.File, size int) ([]byte, error) {
	data, err := syscall.Mmap(int(f.Fd()), 0, size, syscall.PROT_READ, syscall.MAP_SHARED)
	runtime.KeepAlive(f)
	return data, err
}

func (m *MemoryMappedFile) Unmap() {
	if len(m.Data) != 0 {
		syscall.Munmap(m.Data)
		m.Data = nil
	}
}
