package car_test

import (
	"bufio"
	"bytes"
	"crypto/sha3"
	"io"
	"os"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"

	"github.com/ipfs/go-cid"
	carv2 "github.com/ipld/go-car/v2"
	"github.com/ipld/go-car/v2/index"
	"github.com/ipld/go-car/v2/internal/carv1"
	"github.com/ipld/go-car/v2/internal/carv1/util"
	internalio "github.com/ipld/go-car/v2/internal/io"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-multihash"
	"github.com/multiformats/go-varint"
	"github.com/stretchr/testify/require"
)

func TestGenerateIndex(t *testing.T) {
	type testCase struct {
		name        string
		carPath     string
		opts        []carv2.Option
		wantIndexer func(t *testing.T) index.Index
		wantErr     bool
	}
	tests := []testCase{
		{
			name:    "CarV1IsIndexedAsExpected",
			carPath: "testdata/sample-v1.car",
			wantIndexer: func(t *testing.T) index.Index {
				v1, err := os.Open("testdata/sample-v1.car")
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, v1.Close()) })
				want, err := carv2.GenerateIndex(v1)
				require.NoError(t, err)
				return want
			},
		},
		{
			name:    "CarV2WithIndexIsReturnedAsExpected",
			carPath: "testdata/sample-wrapped-v2.car",
			wantIndexer: func(t *testing.T) index.Index {
				v2, err := os.Open("testdata/sample-wrapped-v2.car")
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, v2.Close()) })
				reader, err := carv2.NewReader(v2)
				require.NoError(t, err)
				ir, err := reader.IndexReader()
				require.NoError(t, err)
				want, err := index.ReadFrom(ir)
				require.NoError(t, err)
				return want
			},
		},
		{
			name:    "CarV1WithZeroLenSectionIsGeneratedAsExpected",
			carPath: "testdata/sample-v1-with-zero-len-section.car",
			opts:    []carv2.Option{carv2.ZeroLengthSectionAsEOF(true)},
			wantIndexer: func(t *testing.T) index.Index {
				v1, err := os.Open("testdata/sample-v1-with-zero-len-section.car")
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, v1.Close()) })
				want, err := carv2.GenerateIndex(v1, carv2.ZeroLengthSectionAsEOF(true))
				require.NoError(t, err)
				return want
			},
		},
		{
			name:    "AnotherCarV1WithZeroLenSectionIsGeneratedAsExpected",
			carPath: "testdata/sample-v1-with-zero-len-section2.car",
			opts:    []carv2.Option{carv2.ZeroLengthSectionAsEOF(true)},
			wantIndexer: func(t *testing.T) index.Index {
				v1, err := os.Open("testdata/sample-v1-with-zero-len-section2.car")
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, v1.Close()) })
				want, err := carv2.GenerateIndex(v1, carv2.ZeroLengthSectionAsEOF(true))
				require.NoError(t, err)
				return want
			},
		},
		{
			name:    "CarV1WithZeroLenSectionWithoutOptionIsError",
			carPath: "testdata/sample-v1-with-zero-len-section.car",
			wantErr: true,
		},
		{
			name:        "CarOtherThanV1OrV2IsError",
			carPath:     "testdata/sample-rootless-v42.car",
			wantIndexer: func(t *testing.T) index.Index { return nil },
			wantErr:     true,
		},
	}

	requireWant := func(t *testing.T, tt testCase, got index.Index, gotErr error) {
		if tt.wantErr {
			require.Error(t, gotErr)
		} else {
			require.NoError(t, gotErr)
			var want index.Index
			if tt.wantIndexer != nil {
				want = tt.wantIndexer(t)
			}
			if want == nil {
				require.Nil(t, got)
			} else {
				require.Equal(t, want, got)
			}
		}
	}

	for _, tt := range tests {
		t.Run("ReadOrGenerateIndex_"+tt.name, func(t *testing.T) {
			carFile, err := os.Open(tt.carPath)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, carFile.Close()) })
			got, gotErr := carv2.ReadOrGenerateIndex(carFile, tt.opts...)
			requireWant(t, tt, got, gotErr)
		})
		t.Run("GenerateIndexFromFile_"+tt.name, func(t *testing.T) {
			got, gotErr := carv2.GenerateIndexFromFile(tt.carPath, tt.opts...)
			requireWant(t, tt, got, gotErr)
		})
		for _, readerType := range []struct {
			name      string
			newReader func([]byte) io.Reader
		}{
			{"Seekable", func(b []byte) io.Reader { return bytes.NewReader(b) }},
			{"Buffer", func(b []byte) io.Reader { return bytes.NewBuffer(b) }},
			{"Buffered", func(b []byte) io.Reader { return bufio.NewReader(bytes.NewReader(b)) }},
			{"Limited", func(b []byte) io.Reader { return io.LimitReader(bytes.NewReader(b), int64(len(b))) }},
			{"OneByte", func(b []byte) io.Reader { return iotest.OneByteReader(bytes.NewReader(b)) }},
		} {
			t.Run("LoadIndex_"+tt.name+"/"+readerType.name, func(t *testing.T) {
				data, err := os.ReadFile(tt.carPath)
				require.NoError(t, err)
				got, err := index.New(multicodec.CarMultihashIndexSorted)
				require.NoError(t, err)
				gotErr := carv2.LoadIndex(got, readerType.newReader(data), tt.opts...)
				requireWant(t, tt, got, gotErr)
			})
			t.Run("GenerateIndex_"+tt.name+"/"+readerType.name, func(t *testing.T) {
				data, err := os.ReadFile(tt.carPath)
				require.NoError(t, err)
				got, gotErr := carv2.GenerateIndex(readerType.newReader(data), tt.opts...)
				requireWant(t, tt, got, gotErr)
			})
		}
	}
}

func TestGenerateIndex_DefaultMaxIndexCidSize(t *testing.T) {
	var buf bytes.Buffer
	require.NoError(t, carv1.WriteHeader(&carv1.CarHeader{Version: 1, Roots: []cid.Cid{}}, &buf))
	offset := uint64(buf.Len())

	// Identity CIDs are skipped by default. SHAKE lets us choose the digest length.
	writeBlock := func(size int) cid.Cid {
		t.Helper()
		data := []byte("block")
		// One byte each for the version, raw codec and hash code, plus two for the digest length.
		digest := sha3.SumSHAKE256(data, size-5)
		mh, err := multihash.Encode(digest, multihash.SHAKE_256)
		require.NoError(t, err)
		c := cid.NewCidV1(cid.Raw, mh)
		require.Equal(t, size, c.ByteLen())
		require.NoError(t, util.LdWrite(&buf, c.Bytes(), data))
		return c
	}

	atLimit := writeBlock(carv2.DefaultMaxIndexCidSize)
	idx, err := carv2.GenerateIndex(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	got, err := index.GetFirst(idx, atLimit)
	require.NoError(t, err)
	require.Equal(t, offset, got)

	overLimit := writeBlock(carv2.DefaultMaxIndexCidSize + 1)
	_, err = carv2.GenerateIndex(bytes.NewReader(buf.Bytes()))
	require.Equal(t, &carv2.ErrCidTooLarge{
		MaxSize:     carv2.DefaultMaxIndexCidSize,
		CurrentSize: uint64(overLimit.ByteLen()),
	}, err)
}

func TestMultihashIndexSortedConsistencyWithIndexSorted(t *testing.T) {
	path := "testdata/sample-v1.car"

	sortedIndex, err := carv2.GenerateIndexFromFile(path)
	require.NoError(t, err)
	require.Equal(t, multicodec.CarMultihashIndexSorted, sortedIndex.Codec())

	f, err := os.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.Close()) })
	br, err := carv2.NewBlockReader(f)
	require.NoError(t, err)

	subject := generateMultihashSortedIndex(t, path)
	for {
		wantNext, err := br.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)

		dmh, err := multihash.Decode(wantNext.Cid().Hash())
		require.NoError(t, err)
		if dmh.Code == multihash.IDENTITY {
			continue
		}

		wantCid := wantNext.Cid()
		var wantOffsets []uint64
		err = sortedIndex.GetAll(wantCid, func(o uint64) bool {
			wantOffsets = append(wantOffsets, o)
			return false
		})
		require.NoError(t, err)

		var gotOffsets []uint64
		err = subject.GetAll(wantCid, func(o uint64) bool {
			gotOffsets = append(gotOffsets, o)
			return false
		})

		require.NoError(t, err)
		require.Equal(t, wantOffsets, gotOffsets)
	}
}

func TestMultihashSorted_ForEachIsConsistentWithGetAll(t *testing.T) {
	path := "testdata/sample-v1.car"
	f, err := os.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.Close()) })

	br, err := carv2.NewBlockReader(f)
	require.NoError(t, err)
	subject := generateMultihashSortedIndex(t, path)

	gotForEach := make(map[string]uint64)
	err = subject.ForEach(func(mh multihash.Multihash, offset uint64) error {
		gotForEach[mh.String()] = offset
		return nil
	})
	require.NoError(t, err)

	for {
		b, err := br.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		c := b.Cid()
		dmh, err := multihash.Decode(c.Hash())
		require.NoError(t, err)
		if dmh.Code == multihash.IDENTITY {
			continue
		}

		wantMh := c.Hash()

		var wantOffset uint64
		err = subject.GetAll(c, func(u uint64) bool {
			wantOffset = u
			return false
		})
		require.NoError(t, err)

		s := wantMh.String()
		gotOffset, ok := gotForEach[s]
		require.True(t, ok)
		require.Equal(t, wantOffset, gotOffset)
	}
}

func generateMultihashSortedIndex(t *testing.T, path string) *index.MultihashIndexSorted {
	f, err := os.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.Close()) })
	reader := internalio.ToByteReadSeeker(f)
	header, err := carv1.ReadHeader(reader, carv1.DefaultMaxAllowedHeaderSize)
	require.NoError(t, err)
	require.Equal(t, uint64(1), header.Version)

	idx := index.NewMultihashSorted()
	records := make([]index.Record, 0)

	var sectionOffset int64
	sectionOffset, err = reader.Seek(0, io.SeekCurrent)
	require.NoError(t, err)

	for {
		sectionLen, err := varint.ReadUvarint(reader)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)

		if sectionLen == 0 {
			break
		}

		cidLen, c, err := cid.CidFromReader(reader)
		require.NoError(t, err)
		records = append(records, index.Record{Cid: c, Offset: uint64(sectionOffset)})
		remainingSectionLen := int64(sectionLen) - int64(cidLen)
		sectionOffset, err = reader.Seek(remainingSectionLen, io.SeekCurrent)
		require.NoError(t, err)
	}

	err = idx.Load(records)
	require.NoError(t, err)

	return idx
}
