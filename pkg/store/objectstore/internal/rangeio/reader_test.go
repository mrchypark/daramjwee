package rangeio

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReader_ReadReturnsUnexpectedEOFOnZeroProgressPage(t *testing.T) {
	reader := New(8, 4, func(pageIndex int64) ([]byte, error) {
		return []byte{}, nil
	}, nil)

	buf := make([]byte, 4)
	n, err := reader.Read(buf)
	require.Zero(t, n)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestReader_TruncatedPageDoesNotPanicAndClampsToSize(t *testing.T) {
	// Truncated page shorter than pageOffset must return io.ErrUnexpectedEOF instead of panicking.
	reader := New(10, 4, func(pageIndex int64) ([]byte, error) {
		return []byte("ab"), nil
	}, nil)

	buf := make([]byte, 2)
	n, err := reader.Read(buf)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Equal(t, "ab", string(buf))

	// Next read is at offset 2 (pageOffset 2) on a 2-byte page -> must not panic.
	n, err = reader.Read(buf)
	require.Zero(t, n)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	// Oversized page must be clamped to logical size (3 bytes, not 6).
	clamped := New(3, 8, func(pageIndex int64) ([]byte, error) {
		return []byte("abcdef"), nil
	}, nil)
	got, err := io.ReadAll(clamped)
	require.NoError(t, err)
	require.Equal(t, "abc", string(got))
}
