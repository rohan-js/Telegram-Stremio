package probe

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"testing"
)

// ---------------------------------------------------------------------------
// OSHash v2.0.0 Tests
// ---------------------------------------------------------------------------

func TestComputeOSHashDeterministicVector(t *testing.T) {
	const fileSize int64 = 10 * 1024 * 1024 // 10 MiB
	first := make([]byte, OSHashChunkSize)
	last := make([]byte, OSHashChunkSize)

	for i := 0; i < OSHashChunkSize; i += 8 {
		binary.LittleEndian.PutUint64(first[i:i+8], uint64(i/8+1))
		binary.LittleEndian.PutUint64(last[i:i+8], uint64(10000+i/8))
	}

	var expected uint64 = uint64(fileSize)
	for i := 0; i < OSHashChunkSize; i += 8 {
		expected += binary.LittleEndian.Uint64(first[i : i+8])
		expected += binary.LittleEndian.Uint64(last[i : i+8])
	}
	want := fmt.Sprintf("%016x", expected)

	got, ok := ComputeOSHash(fileSize, first, last)
	if !ok {
		t.Fatalf("expected ok=true for valid deterministic vector")
	}
	if got != want {
		t.Fatalf("hash mismatch: got %s, want %s", got, want)
	}
}

func TestComputeOSHashRejectsSmallFileSize(t *testing.T) {
	head := makeNonRepeatingBlock(1)
	tail := makeNonRepeatingBlock(2)

	if h, ok := ComputeOSHash(OSHashMinFileSize-1, head, tail); ok || h != "" {
		t.Fatalf("expected rejection for fileSize < 131072, got (%q, %v)", h, ok)
	}
}

func TestComputeOSHashRejectsShortBuffers(t *testing.T) {
	head := makeNonRepeatingBlock(1)
	tail := makeNonRepeatingBlock(2)

	if h, ok := ComputeOSHash(OSHashMinFileSize, head[:OSHashChunkSize-1], tail); ok || h != "" {
		t.Fatalf("expected rejection for short first64K, got (%q, %v)", h, ok)
	}
	if h, ok := ComputeOSHash(OSHashMinFileSize, head, tail[:OSHashChunkSize-1]); ok || h != "" {
		t.Fatalf("expected rejection for short last64K, got (%q, %v)", h, ok)
	}
}

func TestComputeOSHashRejectsRepeatedFill(t *testing.T) {
	valid := makeNonRepeatingBlock(7)

	zeros := make([]byte, OSHashChunkSize)
	if h, ok := ComputeOSHash(OSHashMinFileSize, zeros, valid); ok || h != "" {
		t.Fatalf("expected rejection for all-0x00 head, got (%q, %v)", h, ok)
	}
	if h, ok := ComputeOSHash(OSHashMinFileSize, valid, zeros); ok || h != "" {
		t.Fatalf("expected rejection for all-0x00 tail, got (%q, %v)", h, ok)
	}

	ones := bytes.Repeat([]byte{0xFF}, OSHashChunkSize)
	if h, ok := ComputeOSHash(OSHashMinFileSize, ones, valid); ok || h != "" {
		t.Fatalf("expected rejection for all-0xFF head, got (%q, %v)", h, ok)
	}

	pattern := bytes.Repeat([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04}, OSHashChunkSize/8)
	if h, ok := ComputeOSHash(OSHashMinFileSize, pattern, valid); ok || h != "" {
		t.Fatalf("expected rejection for repeated 8-byte pattern, got (%q, %v)", h, ok)
	}
}

func TestComputeOSHashRejectsCancelingHash(t *testing.T) {
	head := makeNonRepeatingBlock(10)
	tail := make([]byte, OSHashChunkSize)
	for i := 0; i < OSHashChunkSize; i += 8 {
		v := binary.LittleEndian.Uint64(head[i : i+8])
		binary.LittleEndian.PutUint64(tail[i:i+8], uint64(-int64(v)))
	}
	if h, ok := ComputeOSHash(OSHashMinFileSize, head, tail); ok || h != "" {
		t.Fatalf("expected rejection when h == uint64(fileSize), got (%q, %v)", h, ok)
	}
}

func makeNonRepeatingBlock(seed uint64) []byte {
	b := make([]byte, OSHashChunkSize)
	for i := 0; i < OSHashChunkSize; i += 8 {
		binary.LittleEndian.PutUint64(b[i:i+8], seed*100000+uint64(i))
	}
	return b
}

// ---------------------------------------------------------------------------
// Synthetic MP4 Tests
// ---------------------------------------------------------------------------

func mp4Box(boxType string, payload []byte) []byte {
	out := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	copy(out[4:8], boxType)
	copy(out[8:], payload)
	return out
}

func packMP4Lang(lang string) uint16 {
	return (uint16(lang[0]-0x60) << 10) | (uint16(lang[1]-0x60) << 5) | uint16(lang[2]-0x60)
}

func buildSyntheticMP4() []byte {
	// ftyp
	ftyp := mp4Box("ftyp", []byte("isom\x00\x00\x02\x00isomiso2"))

	// mvhd v0: timescale=1000, duration=7200000 (7200s)
	mvhdPayload := make([]byte, 100)
	binary.BigEndian.PutUint32(mvhdPayload[12:16], 1000)
	binary.BigEndian.PutUint32(mvhdPayload[16:20], 7200000)
	mvhd := mp4Box("mvhd", mvhdPayload)

	// Video track: hev1 3840x2160 + dvcC + colr(nclx transfer=16)
	colrPayload := make([]byte, 11)
	copy(colrPayload[0:4], "nclx")
	binary.BigEndian.PutUint16(colrPayload[4:6], 9)  // BT.2020
	binary.BigEndian.PutUint16(colrPayload[6:8], 16) // SMPTE ST 2084 PQ
	binary.BigEndian.PutUint16(colrPayload[8:10], 9)
	colr := mp4Box("colr", colrPayload)
	dvcc := mp4Box("dvcC", make([]byte, 24))

	vidEntryPayload := make([]byte, 78)
	binary.BigEndian.PutUint16(vidEntryPayload[24:26], 3840)
	binary.BigEndian.PutUint16(vidEntryPayload[26:28], 2160)
	vidEntryPayload = append(vidEntryPayload, colr...)
	vidEntryPayload = append(vidEntryPayload, dvcc...)
	vidSTSDPayload := make([]byte, 8)
	binary.BigEndian.PutUint32(vidSTSDPayload[4:8], 1)
	vidSTSDPayload = append(vidSTSDPayload, mp4Box("hev1", vidEntryPayload)...)

	vidMDHD := make([]byte, 24)
	binary.BigEndian.PutUint16(vidMDHD[20:22], packMP4Lang("eng"))
	vidHDLR := make([]byte, 12)
	copy(vidHDLR[8:12], "vide")

	vidTrak := mp4Box("trak", mp4Box("mdia", concat(
		mp4Box("mdhd", vidMDHD),
		mp4Box("hdlr", vidHDLR),
		mp4Box("minf", mp4Box("stbl", mp4Box("stsd", vidSTSDPayload))),
	)))

	// Audio track: ec-3 6ch, lang=hin
	audEntryPayload := make([]byte, 28)
	binary.BigEndian.PutUint16(audEntryPayload[16:18], 6)
	audSTSDPayload := make([]byte, 8)
	binary.BigEndian.PutUint32(audSTSDPayload[4:8], 1)
	audSTSDPayload = append(audSTSDPayload, mp4Box("ec-3", audEntryPayload)...)

	audMDHD := make([]byte, 24)
	binary.BigEndian.PutUint16(audMDHD[20:22], packMP4Lang("hin"))
	audHDLR := make([]byte, 12)
	copy(audHDLR[8:12], "soun")

	audTrak := mp4Box("trak", mp4Box("mdia", concat(
		mp4Box("mdhd", audMDHD),
		mp4Box("hdlr", audHDLR),
		mp4Box("minf", mp4Box("stbl", mp4Box("stsd", audSTSDPayload))),
	)))

	moov := mp4Box("moov", concat(mvhd, vidTrak, audTrak))
	return concat(ftyp, moov)
}

func TestProbeMP4Synthetic(t *testing.T) {
	data := buildSyntheticMP4()
	info, ok := ProbeMP4(data, nil)
	if !ok {
		t.Fatalf("ProbeMP4 returned ok=false")
	}
	if info.Container != "mp4" {
		t.Errorf("Container = %q, want mp4", info.Container)
	}
	if info.Width != 3840 || info.Height != 2160 {
		t.Errorf("Dimensions = %dx%d, want 3840x2160", info.Width, info.Height)
	}
	if info.VideoCodec != "hevc" {
		t.Errorf("VideoCodec = %q, want hevc", info.VideoCodec)
	}
	if !info.HDR || !info.DolbyVision {
		t.Errorf("HDR=%v DolbyVision=%v, want true/true", info.HDR, info.DolbyVision)
	}
	if info.AudioCodec != "eac3" || info.AudioChannels != 6 {
		t.Errorf("Audio = %q/%dch, want eac3/6ch", info.AudioCodec, info.AudioChannels)
	}
	if math.Abs(info.DurationSec-7200.0) > 0.001 {
		t.Errorf("DurationSec = %v, want 7200", info.DurationSec)
	}
	wantLangs := []string{"eng", "hin"}
	if !reflect.DeepEqual(info.Languages, wantLangs) {
		t.Errorf("Languages = %v, want %v", info.Languages, wantLangs)
	}
}

// ---------------------------------------------------------------------------
// Synthetic RFC 9559 EBML / Matroska Tests
// ---------------------------------------------------------------------------

func encodeEBMLSize(n uint64) []byte {
	switch {
	case n < 0x7F:
		return []byte{0x80 | byte(n)}
	case n < 0x3FFF:
		return []byte{0x40 | byte(n>>8), byte(n)}
	default:
		return []byte{
			0x10 | byte(n>>24),
			byte(n >> 16),
			byte(n >> 8),
			byte(n),
		}
	}
}

func ebmlElem(id []byte, payload []byte) []byte {
	return concat(id, encodeEBMLSize(uint64(len(payload))), payload)
}

func ebmlUint(val uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, val)
	i := 0
	for i < 7 && buf[i] == 0 {
		i++
	}
	return buf[i:]
}

func ebmlFloat64(val float64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, math.Float64bits(val))
	return buf
}

func buildSyntheticEBML() []byte {
	ebmlHdr := ebmlElem(
		[]byte{0x1A, 0x45, 0xDF, 0xA3},
		ebmlElem([]byte{0x42, 0x82}, []byte("matroska")),
	)

	// Info: TimestampScale = 1_000_000 (1 ms), Duration = 5400000.0 (5400 s)
	infoElem := ebmlElem([]byte{0x15, 0x49, 0xA9, 0x66}, concat(
		ebmlElem([]byte{0x2A, 0xD7, 0xB1}, ebmlUint(1000000)),
		ebmlElem([]byte{0x44, 0x89}, ebmlFloat64(5400000.0)),
	))

	// Tracks: video (HEVC 1920x1080 HDR HLG=18) + audio (EAC3 6ch, jpn)
	colour := ebmlElem([]byte{0x55, 0xB0}, ebmlElem([]byte{0x55, 0xBA}, ebmlUint(18)))
	video := ebmlElem([]byte{0xE0}, concat(
		ebmlElem([]byte{0xB0}, ebmlUint(1920)),
		ebmlElem([]byte{0xBA}, ebmlUint(1080)),
		colour,
	))
	vidTrack := ebmlElem([]byte{0xAE}, concat(
		ebmlElem([]byte{0x83}, ebmlUint(1)),
		ebmlElem([]byte{0x86}, []byte("V_MPEGH/ISO/HEVC")),
		ebmlElem([]byte{0x22, 0xB5, 0x9C}, []byte("eng")),
		video,
	))
	audTrack := ebmlElem([]byte{0xAE}, concat(
		ebmlElem([]byte{0x83}, ebmlUint(2)),
		ebmlElem([]byte{0x86}, []byte("A_EAC3")),
		ebmlElem([]byte{0x22, 0xB5, 0x9C}, []byte("jpn")),
		ebmlElem([]byte{0xE1}, ebmlElem([]byte{0x9F}, ebmlUint(6))),
	))
	tracksElem := ebmlElem([]byte{0x16, 0x54, 0xAE, 0x6B}, concat(vidTrack, audTrack))

	// Cues: two keyframes at 0ms (cluster 250) and 5000ms (cluster 12000)
	cue1 := ebmlElem([]byte{0xBB}, concat(
		ebmlElem([]byte{0xB3}, ebmlUint(0)),
		ebmlElem([]byte{0xB7}, ebmlElem([]byte{0xF1}, ebmlUint(250))),
	))
	cue2 := ebmlElem([]byte{0xBB}, concat(
		ebmlElem([]byte{0xB3}, ebmlUint(5000)),
		ebmlElem([]byte{0xB7}, ebmlElem([]byte{0xF1}, ebmlUint(12000))),
	))
	cuesElem := ebmlElem([]byte{0x1C, 0x53, 0xBB, 0x6B}, concat(cue1, cue2))

	// SeekHead pointing to Cues right after Info+Tracks
	seekPlaceholder := ebmlElem([]byte{0x11, 0x4D, 0x9B, 0x74},
		ebmlElem([]byte{0x4D, 0xBB}, concat(
			ebmlElem([]byte{0x53, 0xAB}, []byte{0x1C, 0x53, 0xBB, 0x6B}),
			ebmlElem([]byte{0x53, 0xAC}, []byte{0x00, 0x00}),
		)),
	)
	cuesRelPos := uint64(len(seekPlaceholder) + len(infoElem) + len(tracksElem))
	seekHead := ebmlElem([]byte{0x11, 0x4D, 0x9B, 0x74},
		ebmlElem([]byte{0x4D, 0xBB}, concat(
			ebmlElem([]byte{0x53, 0xAB}, []byte{0x1C, 0x53, 0xBB, 0x6B}),
			ebmlElem([]byte{0x53, 0xAC}, []byte{byte(cuesRelPos >> 8), byte(cuesRelPos)}),
		)),
	)

	segPayload := concat(seekHead, infoElem, tracksElem, cuesElem)
	seg := ebmlElem([]byte{0x18, 0x53, 0x80, 0x67}, segPayload)

	return concat(ebmlHdr, seg)
}

func TestProbeEBMLSynthetic(t *testing.T) {
	data := buildSyntheticEBML()
	info, ok := ProbeEBML(data)
	if !ok {
		t.Fatalf("ProbeEBML returned ok=false")
	}
	if info.Container != "mkv" {
		t.Errorf("Container = %q, want mkv", info.Container)
	}
	if info.Width != 1920 || info.Height != 1080 {
		t.Errorf("Dimensions = %dx%d, want 1920x1080", info.Width, info.Height)
	}
	if info.VideoCodec != "hevc" {
		t.Errorf("VideoCodec = %q, want hevc", info.VideoCodec)
	}
	if !info.HDR {
		t.Errorf("HDR = false, want true (HLG transfer=18)")
	}
	if info.AudioCodec != "eac3" || info.AudioChannels != 6 {
		t.Errorf("Audio = %q/%dch, want eac3/6ch", info.AudioCodec, info.AudioChannels)
	}
	if math.Abs(info.DurationSec-5400.0) > 0.001 {
		t.Errorf("DurationSec = %v, want 5400", info.DurationSec)
	}
	wantLangs := []string{"eng", "jpn"}
	if !reflect.DeepEqual(info.Languages, wantLangs) {
		t.Errorf("Languages = %v, want %v", info.Languages, wantLangs)
	}
	if info.CuesOffset <= 0 {
		t.Errorf("CuesOffset = %d, want > 0", info.CuesOffset)
	}
	if len(info.Keyframes) != 2 {
		t.Fatalf("len(Keyframes) = %d, want 2", len(info.Keyframes))
	}
	if info.Keyframes[0].TimeMs != 0 || info.Keyframes[1].TimeMs != 5000 {
		t.Errorf("Keyframe times = (%v, %v), want (0, 5000)", info.Keyframes[0].TimeMs, info.Keyframes[1].TimeMs)
	}
	if info.Keyframes[1].Offset-info.Keyframes[0].Offset != 12000-250 {
		t.Errorf("Keyframe offset delta = %d, want %d", info.Keyframes[1].Offset-info.Keyframes[0].Offset, 12000-250)
	}
}

func TestProbeContainerDispatch(t *testing.T) {
	if _, ok := ProbeContainer([]byte("not a media file"), nil, 0); ok {
		t.Fatalf("expected ok=false for unrecognized buffer")
	}
	if info, ok := ProbeContainer(buildSyntheticEBML(), nil, 0); !ok || info.Container != "mkv" {
		t.Fatalf("expected mkv from EBML buffer, got (%+v, %v)", info, ok)
	}
	if info, ok := ProbeContainer(buildSyntheticMP4(), nil, 0); !ok || info.Container != "mp4" {
		t.Fatalf("expected mp4 from MP4 buffer, got (%+v, %v)", info, ok)
	}
}

func concat(slices ...[]byte) []byte {
	var total int
	for _, s := range slices {
		total += len(s)
	}
	out := make([]byte, 0, total)
	for _, s := range slices {
		out = append(out, s...)
	}
	return out
}
