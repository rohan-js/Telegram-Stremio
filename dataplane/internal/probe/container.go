package probe

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"
)

// Keyframe represents a seekable cluster/keyframe index entry.
type Keyframe struct {
	TimeMs float64 `json:"time_ms"`
	Offset int64   `json:"offset"`
}

// MediaInfo holds lightweight container metadata extracted from partial head/tail buffers.
type MediaInfo struct {
	Container     string     `json:"container"`
	Width         int        `json:"width,omitempty"`
	Height        int        `json:"height,omitempty"`
	VideoCodec    string     `json:"video_codec,omitempty"`
	HDR           bool       `json:"hdr,omitempty"`
	DolbyVision   bool       `json:"dolby_vision,omitempty"`
	AudioCodec    string     `json:"audio_codec,omitempty"`
	AudioChannels int        `json:"audio_channels,omitempty"`
	Languages     []string   `json:"languages,omitempty"`
	DurationSec   float64    `json:"duration_sec,omitempty"`
	VideoHash     string     `json:"video_hash,omitempty"`
	Keyframes     []Keyframe `json:"keyframes,omitempty"`
	CuesOffset    int64      `json:"cues_offset,omitempty"`
}

// ProbeContainer inspects partial head (and optional tail) buffers for either
// EBML/Matroska or MP4/ISOBMFF metadata and computes the OSHash v2.0.0 when
// fileSize and both 64 KiB boundary buffers are supplied.
func ProbeContainer(head, tail []byte, fileSize int64) (MediaInfo, bool) {
	var info MediaInfo
	var ok bool

	if isEBMLHeader(head) {
		info, ok = ProbeEBML(head)
	} else {
		info, ok = ProbeMP4(head, tail)
	}

	if ok && fileSize >= OSHashMinFileSize && len(head) >= OSHashChunkSize && len(tail) >= OSHashChunkSize {
		if h, hOK := ComputeOSHash(fileSize, head, tail); hOK {
			info.VideoHash = h
		}
	}

	return info, ok
}

// ---------------------------------------------------------------------------
// MP4 / ISOBMFF Probe
// ---------------------------------------------------------------------------

// ProbeMP4 parses MP4/ISOBMFF metadata from head (and optional tail) buffers.
// It handles ftyp, moov, mvhd, trak/mdia/mdhd/hdlr/minf/stbl/stsd, dvcC/dvvC
// Dolby Vision signaling, colr/nclx HDR transfer characteristics (16/18), and
// packed 3-character ISO 639-2 language codes.
func ProbeMP4(head, tail []byte) (MediaInfo, bool) {
	var info MediaInfo
	sawFTYP := false
	sawMoov := false

	scan := func(buf []byte) {
		off := 0
		for off+8 <= len(buf) {
			boxType, headerSize, boxEnd, ok := readMP4Box(buf, off)
			if !ok {
				break
			}
			payload := buf[off+headerSize : boxEnd]
			switch boxType {
			case "ftyp":
				if len(payload) >= 4 {
					brand := string(payload[:4])
					sawFTYP = true
					if info.Container == "" {
						if brand == "qt  " {
							info.Container = "mov"
						} else {
							info.Container = "mp4"
						}
					}
				}
			case "moov":
				sawMoov = true
				if info.Container == "" {
					info.Container = "mp4"
				}
				parseMP4Moov(payload, &info)
			}
			off = boxEnd
		}
	}

	scan(head)
	if !sawMoov && len(tail) > 0 {
		// In tail buffers the start may be mid-box, so also locate a moov header if scan misses it.
		scan(tail)
		if !sawMoov {
			if idx := findMP4BoxOffset(tail, "moov"); idx >= 0 {
				if _, hdr, end, ok := readMP4Box(tail, idx); ok {
					sawMoov = true
					if info.Container == "" {
						info.Container = "mp4"
					}
					parseMP4Moov(tail[idx+hdr:end], &info)
				}
			}
		}
	}

	if !sawFTYP && !sawMoov {
		return MediaInfo{}, false
	}
	return info, true
}

func readMP4Box(buf []byte, off int) (boxType string, headerSize int, boxEnd int, ok bool) {
	if off < 0 || off+8 > len(buf) {
		return "", 0, 0, false
	}
	size := uint64(binary.BigEndian.Uint32(buf[off : off+4]))
	boxType = string(buf[off+4 : off+8])
	headerSize = 8

	switch size {
	case 0:
		boxEnd = len(buf)
	case 1:
		if off+16 > len(buf) {
			return "", 0, 0, false
		}
		headerSize = 16
		size = binary.BigEndian.Uint64(buf[off+8 : off+16])
		if size < uint64(headerSize) {
			return "", 0, 0, false
		}
		end64 := uint64(off) + size
		if end64 > uint64(len(buf)) {
			return "", 0, 0, false
		}
		boxEnd = int(end64)
	default:
		if size < uint64(headerSize) {
			return "", 0, 0, false
		}
		end64 := uint64(off) + size
		if end64 > uint64(len(buf)) {
			return "", 0, 0, false
		}
		boxEnd = int(end64)
	}
	return boxType, headerSize, boxEnd, true
}

func findMP4BoxOffset(buf []byte, target string) int {
	t := []byte(target)
	searchFrom := 0
	for {
		idx := bytes.Index(buf[searchFrom:], t)
		if idx < 0 {
			return -1
		}
		pos := searchFrom + idx
		if pos >= 4 {
			boxStart := pos - 4
			if _, _, _, ok := readMP4Box(buf, boxStart); ok {
				return boxStart
			}
		}
		searchFrom = pos + 1
	}
}

func parseMP4Moov(moov []byte, info *MediaInfo) {
	off := 0
	for off+8 <= len(moov) {
		boxType, hdr, end, ok := readMP4Box(moov, off)
		if !ok {
			break
		}
		payload := moov[off+hdr : end]
		switch boxType {
		case "mvhd":
			parseMP4MVHD(payload, info)
		case "trak":
			parseMP4Trak(payload, info)
		}
		off = end
	}
}

func parseMP4MVHD(p []byte, info *MediaInfo) {
	if len(p) < 20 {
		return
	}
	version := p[0]
	var timescale uint32
	var duration uint64
	if version == 0 {
		timescale = binary.BigEndian.Uint32(p[12:16])
		duration = uint64(binary.BigEndian.Uint32(p[16:20]))
	} else if version == 1 && len(p) >= 32 {
		timescale = binary.BigEndian.Uint32(p[20:24])
		duration = binary.BigEndian.Uint64(p[24:32])
	}
	if timescale > 0 && duration > 0 {
		info.DurationSec = float64(duration) / float64(timescale)
	}
}

func parseMP4Trak(trak []byte, info *MediaInfo) {
	off := 0
	for off+8 <= len(trak) {
		boxType, hdr, end, ok := readMP4Box(trak, off)
		if !ok {
			break
		}
		if boxType == "mdia" {
			parseMP4Mdia(trak[off+hdr:end], info)
		}
		off = end
	}
}

func parseMP4Mdia(mdia []byte, info *MediaInfo) {
	var handler string
	var stsd []byte
	var lang string

	off := 0
	for off+8 <= len(mdia) {
		boxType, hdr, end, ok := readMP4Box(mdia, off)
		if !ok {
			break
		}
		payload := mdia[off+hdr : end]
		switch boxType {
		case "mdhd":
			lang = parseMP4MDHDLang(payload)
		case "hdlr":
			if len(payload) >= 12 {
				handler = string(payload[8:12])
			}
		case "minf":
			stsd = findMP4STSD(payload)
		}
		off = end
	}

	if lang != "" {
		info.Languages = appendUnique(info.Languages, lang)
	}
	if len(stsd) > 0 {
		parseMP4STSD(stsd, handler, info)
	}
}

func parseMP4MDHDLang(p []byte) string {
	if len(p) < 22 {
		return ""
	}
	version := p[0]
	var packed uint16
	if version == 0 {
		packed = binary.BigEndian.Uint16(p[20:22])
	} else if version == 1 && len(p) >= 34 {
		packed = binary.BigEndian.Uint16(p[32:34])
	} else {
		return ""
	}
	return decodeMP4Language(packed)
}

func decodeMP4Language(packed uint16) string {
	if packed == 0 {
		return ""
	}
	c1 := byte(((packed >> 10) & 0x1F) + 0x60)
	c2 := byte(((packed >> 5) & 0x1F) + 0x60)
	c3 := byte((packed & 0x1F) + 0x60)
	if c1 < 'a' || c1 > 'z' || c2 < 'a' || c2 > 'z' || c3 < 'a' || c3 > 'z' {
		return ""
	}
	lang := string([]byte{c1, c2, c3})
	if lang == "und" {
		return ""
	}
	return lang
}

func findMP4STSD(minf []byte) []byte {
	off := 0
	for off+8 <= len(minf) {
		boxType, hdr, end, ok := readMP4Box(minf, off)
		if !ok {
			break
		}
		if boxType == "stbl" {
			stbl := minf[off+hdr : end]
			soff := 0
			for soff+8 <= len(stbl) {
				sbt, shdr, send, sok := readMP4Box(stbl, soff)
				if !sok {
					break
				}
				if sbt == "stsd" {
					return stbl[soff+shdr : send]
				}
				soff = send
			}
		}
		off = end
	}
	return nil
}

func parseMP4STSD(stsd []byte, handler string, info *MediaInfo) {
	if len(stsd) < 8 {
		return
	}
	off := 8
	for off+8 <= len(stsd) {
		entryType, hdr, end, ok := readMP4Box(stsd, off)
		if !ok {
			break
		}
		entry := stsd[off+hdr : end]
		switch handler {
		case "vide":
			if len(entry) >= 78 {
				if info.Width == 0 {
					info.Width = int(binary.BigEndian.Uint16(entry[24:26]))
				}
				if info.Height == 0 {
					info.Height = int(binary.BigEndian.Uint16(entry[26:28]))
				}
				codec, isDV := mapMP4VideoCodec(entryType)
				if info.VideoCodec == "" && codec != "" {
					info.VideoCodec = codec
				}
				if isDV {
					info.DolbyVision = true
					info.HDR = true
				}
				parseMP4VideoSampleChildren(entry[78:], info)
			}
		case "soun":
			if len(entry) >= 28 {
				codec := mapMP4AudioCodec(entryType)
				if info.AudioCodec == "" && codec != "" {
					info.AudioCodec = codec
				}
				if info.AudioChannels == 0 {
					ch := int(binary.BigEndian.Uint16(entry[16:18]))
					if ch > 0 {
						info.AudioChannels = ch
					}
				}
			}
		}
		off = end
	}
}

func parseMP4VideoSampleChildren(children []byte, info *MediaInfo) {
	off := 0
	for off+8 <= len(children) {
		boxType, hdr, end, ok := readMP4Box(children, off)
		if !ok {
			break
		}
		payload := children[off+hdr : end]
		switch boxType {
		case "dvcC", "dvvC", "dvwC":
			info.DolbyVision = true
			info.HDR = true
		case "colr":
			if len(payload) >= 11 && string(payload[0:4]) == "nclx" {
				transfer := binary.BigEndian.Uint16(payload[6:8])
				if transfer == 16 || transfer == 18 {
					info.HDR = true
				}
			}
		}
		off = end
	}
}

func mapMP4VideoCodec(boxType string) (codec string, dolbyVision bool) {
	switch boxType {
	case "avc1", "avc3":
		return "h264", false
	case "hvc1", "hev1":
		return "hevc", false
	case "av01":
		return "av1", false
	case "vp09":
		return "vp9", false
	case "dvh1", "dvhe":
		return "hevc", true
	case "dva1", "dvav":
		return "h264", true
	case "dav1":
		return "av1", true
	default:
		return "", false
	}
}

func mapMP4AudioCodec(boxType string) string {
	switch boxType {
	case "mp4a":
		return "aac"
	case "ac-3":
		return "ac3"
	case "ec-3":
		return "eac3"
	case "fLaC":
		return "flac"
	case "Opus":
		return "opus"
	case "dtsc", "dtsh", "dtsl", "dtse":
		return "dts"
	case "alac":
		return "alac"
	default:
		return ""
	}
}

// ---------------------------------------------------------------------------
// RFC 9559 EBML / Matroska Probe
// ---------------------------------------------------------------------------

var ebmlMagic = []byte{0x1A, 0x45, 0xDF, 0xA3}

var cuesElementIDBytes = []byte{0x1C, 0x53, 0xBB, 0x6B}

const (
	idEBML    = 0x1A45DFA3
	idDocType = 0x4282
	idSegment = 0x18538067

	idSeekHead     = 0x114D9B74
	idSeek         = 0x4DBB
	idSeekID       = 0x53AB
	idSeekPosition = 0x53AC

	idInfo           = 0x1549A966
	idTimestampScale = 0x2AD7B1
	idDuration       = 0x4489

	idTracks                = 0x1654AE6B
	idTrackEntry            = 0xAE
	idTrackType             = 0x83
	idCodecID               = 0x86
	idLanguage              = 0x22B59C
	idLanguageBCP47         = 0x22B59D
	idVideo                 = 0xE0
	idPixelWidth            = 0xB0
	idPixelHeight           = 0xBA
	idColour                = 0x55B0
	idTransferChars         = 0x55BA
	idAudio                 = 0xE1
	idChannels              = 0x9F
	idBlockAdditionMapping  = 0x41E4
	idBlockAddIDType        = 0x41E7
	idCues                  = 0x1C53BB6B
	idCuePoint              = 0xBB
	idCueTime               = 0xB3
	idCueTrackPositions     = 0xB7
	idCueClusterPosition    = 0xF1
	defaultTimestampScaleNS = 1000000 // 1 ms
)

func isEBMLHeader(data []byte) bool {
	return len(data) >= 4 && bytes.Equal(data[:4], ebmlMagic)
}

// ProbeEBML parses RFC 9559 EBML/Matroska metadata from a head buffer.
// It inspects the EBML header, Segment/Info (TimestampScale, Duration),
// Tracks (Video, Audio, Colour transfer 16/18), SeekHead->Cues offset
// resolution, and any CuePoints present in the buffer.
func ProbeEBML(head []byte) (MediaInfo, bool) {
	if !isEBMLHeader(head) {
		return MediaInfo{}, false
	}

	info := MediaInfo{Container: "mkv"}
	off := 0

	// Parse EBML header.
	id, sz, _, hdrSize, ok := readEBMLElementHeader(head, off)
	if !ok || id != idEBML {
		return MediaInfo{}, false
	}
	ebmlEnd := off + hdrSize + int(sz)
	if ebmlEnd > len(head) {
		return MediaInfo{}, false
	}
	if docType := parseEBMLDocType(head[off+hdrSize : ebmlEnd]); docType != "" {
		if docType == "webm" {
			info.Container = "webm"
		} else {
			info.Container = "mkv"
		}
	}
	off = ebmlEnd

	// Locate Segment element.
	id, sz, unknown, hdrSize, ok := readEBMLElementHeader(head, off)
	if !ok || id != idSegment {
		return info, true
	}
	segDataStart := off + hdrSize
	segEnd := len(head)
	if !unknown && segDataStart+int(sz) < segEnd {
		segEnd = segDataStart + int(sz)
	}
	seg := head[segDataStart:segEnd]

	timestampScale := uint64(defaultTimestampScaleNS)
	var rawDuration float64
	var hasDuration bool
	var cuesRelPos uint64
	var hasCuesRelPos bool

	pos := 0
	for pos < len(seg) {
		eid, esz, eunk, ehdr, eok := readEBMLElementHeader(seg, pos)
		if !eok {
			break
		}
		dataStart := pos + ehdr
		if eunk || dataStart+int(esz) > len(seg) {
			break
		}
		payload := seg[dataStart : dataStart+int(esz)]
		switch eid {
		case idSeekHead:
			if p, found := parseEBMLSeekHeadForCues(payload); found {
				cuesRelPos = p
				hasCuesRelPos = true
			}
		case idInfo:
			ts, dur, durOK := parseEBMLInfo(payload)
			if ts > 0 {
				timestampScale = ts
			}
			if durOK {
				rawDuration = dur
				hasDuration = true
			}
		case idTracks:
			parseEBMLTracks(payload, &info)
		case idCues:
			info.Keyframes = append(info.Keyframes, ParseEBMLCues(payload, timestampScale, int64(segDataStart))...)
		}
		pos = dataStart + int(esz)
	}

	if hasDuration && timestampScale > 0 {
		info.DurationSec = rawDuration * float64(timestampScale) / 1e9
	}

	if hasCuesRelPos {
		absCues := int64(segDataStart) + int64(cuesRelPos)
		info.CuesOffset = absCues
		if len(info.Keyframes) == 0 && absCues >= 0 && int(absCues) < len(head) {
			cid, csz, cunk, chdr, cok := readEBMLElementHeader(head, int(absCues))
			if cok && cid == idCues && !cunk && int(absCues)+chdr+int(csz) <= len(head) {
				cuesPayload := head[int(absCues)+chdr : int(absCues)+chdr+int(csz)]
				info.Keyframes = ParseEBMLCues(cuesPayload, timestampScale, int64(segDataStart))
			}
		}
	}

	return info, true
}

// ParseEBMLCues decodes CuePoint keyframes from the payload of a Matroska Cues
// element (without the outer 0x1C53BB6B header).
func ParseEBMLCues(cuesPayload []byte, timestampScale uint64, segmentDataOffset int64) []Keyframe {
	if timestampScale == 0 {
		timestampScale = defaultTimestampScaleNS
	}
	var out []Keyframe
	off := 0
	for off < len(cuesPayload) {
		id, sz, unk, hdr, ok := readEBMLElementHeader(cuesPayload, off)
		if !ok {
			break
		}
		start := off + hdr
		if unk || start+int(sz) > len(cuesPayload) {
			break
		}
		if id == idCuePoint {
			if kf, kfOK := parseEBMLCuePoint(cuesPayload[start:start+int(sz)], timestampScale, segmentDataOffset); kfOK {
				out = append(out, kf)
			}
		}
		off = start + int(sz)
	}
	return out
}

func parseEBMLCuePoint(p []byte, timestampScale uint64, segmentDataOffset int64) (Keyframe, bool) {
	var cueTime uint64
	var hasTime bool
	var clusterPos uint64
	var hasPos bool

	off := 0
	for off < len(p) {
		id, sz, unk, hdr, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdr
		if unk || start+int(sz) > len(p) {
			break
		}
		payload := p[start : start+int(sz)]
		switch id {
		case idCueTime:
			cueTime = readUintBE(payload)
			hasTime = true
		case idCueTrackPositions:
			if cp, cpOK := parseEBMLCueTrackPositions(payload); cpOK && !hasPos {
				clusterPos = cp
				hasPos = true
			}
		}
		off = start + int(sz)
	}
	if !hasTime || !hasPos {
		return Keyframe{}, false
	}
	return Keyframe{
		TimeMs: float64(cueTime) * float64(timestampScale) / 1e6,
		Offset: segmentDataOffset + int64(clusterPos),
	}, true
}

func parseEBMLCueTrackPositions(p []byte) (uint64, bool) {
	off := 0
	for off < len(p) {
		id, sz, unk, hdr, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdr
		if unk || start+int(sz) > len(p) {
			break
		}
		if id == idCueClusterPosition {
			return readUintBE(p[start : start+int(sz)]), true
		}
		off = start + int(sz)
	}
	return 0, false
}

func parseEBMLDocType(p []byte) string {
	off := 0
	for off < len(p) {
		id, sz, unk, hdr, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdr
		if unk || start+int(sz) > len(p) {
			break
		}
		if id == idDocType {
			return strings.ToLower(readEBMLString(p[start : start+int(sz)]))
		}
		off = start + int(sz)
	}
	return ""
}

func parseEBMLSeekHeadForCues(p []byte) (uint64, bool) {
	off := 0
	for off < len(p) {
		id, sz, unk, hdr, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdr
		if unk || start+int(sz) > len(p) {
			break
		}
		if id == idSeek {
			if pos, found := parseEBMLSeek(p[start : start+int(sz)]); found {
				return pos, true
			}
		}
		off = start + int(sz)
	}
	return 0, false
}

func parseEBMLSeek(p []byte) (uint64, bool) {
	var isCues bool
	var seekPos uint64
	var hasPos bool

	off := 0
	for off < len(p) {
		id, sz, unk, hdr, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdr
		if unk || start+int(sz) > len(p) {
			break
		}
		payload := p[start : start+int(sz)]
		switch id {
		case idSeekID:
			if bytes.Equal(payload, cuesElementIDBytes) {
				isCues = true
			}
		case idSeekPosition:
			seekPos = readUintBE(payload)
			hasPos = true
		}
		off = start + int(sz)
	}
	return seekPos, isCues && hasPos
}

func parseEBMLInfo(p []byte) (timestampScale uint64, duration float64, hasDuration bool) {
	timestampScale = defaultTimestampScaleNS
	off := 0
	for off < len(p) {
		id, sz, unk, hdr, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdr
		if unk || start+int(sz) > len(p) {
			break
		}
		payload := p[start : start+int(sz)]
		switch id {
		case idTimestampScale:
			if v := readUintBE(payload); v > 0 {
				timestampScale = v
			}
		case idDuration:
			if len(payload) == 4 || len(payload) == 8 {
				duration = readFloatBE(payload)
				hasDuration = true
			}
		}
		off = start + int(sz)
	}
	return timestampScale, duration, hasDuration
}

func parseEBMLTracks(p []byte, info *MediaInfo) {
	off := 0
	for off < len(p) {
		id, sz, unk, hdr, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdr
		if unk || start+int(sz) > len(p) {
			break
		}
		if id == idTrackEntry {
			parseEBMLTrackEntry(p[start:start+int(sz)], info)
		}
		off = start + int(sz)
	}
}

func parseEBMLTrackEntry(p []byte, info *MediaInfo) {
	var trackType uint64
	var codecID string
	var lang string
	var langBCP47 string
	var width, height, channels int
	var hdr, dv bool

	off := 0
	for off < len(p) {
		id, sz, unk, hdrSize, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdrSize
		if unk || start+int(sz) > len(p) {
			break
		}
		payload := p[start : start+int(sz)]
		switch id {
		case idTrackType:
			trackType = readUintBE(payload)
		case idCodecID:
			codecID = readEBMLString(payload)
		case idLanguage:
			lang = readEBMLString(payload)
		case idLanguageBCP47:
			langBCP47 = readEBMLString(payload)
		case idVideo:
			width, height, hdr = parseEBMLVideo(payload)
		case idAudio:
			channels = parseEBMLAudio(payload)
		case idBlockAdditionMapping:
			if parseEBMLBlockAdditionMappingIsDV(payload) {
				dv = true
				hdr = true
			}
		}
		off = start + int(sz)
	}

	effectiveLang := langBCP47
	if effectiveLang == "" {
		effectiveLang = lang
	}
	if effectiveLang != "" && strings.ToLower(effectiveLang) != "und" {
		info.Languages = appendUnique(info.Languages, strings.ToLower(effectiveLang))
	}

	switch trackType {
	case 1: // Video
		if info.Width == 0 && width > 0 {
			info.Width = width
		}
		if info.Height == 0 && height > 0 {
			info.Height = height
		}
		if info.VideoCodec == "" && codecID != "" {
			info.VideoCodec = mapEBMLVideoCodec(codecID)
		}
		if hdr {
			info.HDR = true
		}
		if dv {
			info.DolbyVision = true
			info.HDR = true
		}
	case 2: // Audio
		if info.AudioCodec == "" && codecID != "" {
			info.AudioCodec = mapEBMLAudioCodec(codecID)
		}
		if info.AudioChannels == 0 && channels > 0 {
			info.AudioChannels = channels
		}
	}
}

func parseEBMLVideo(p []byte) (width, height int, hdr bool) {
	off := 0
	for off < len(p) {
		id, sz, unk, hdrSize, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdrSize
		if unk || start+int(sz) > len(p) {
			break
		}
		payload := p[start : start+int(sz)]
		switch id {
		case idPixelWidth:
			width = int(readUintBE(payload))
		case idPixelHeight:
			height = int(readUintBE(payload))
		case idColour:
			if parseEBMLColourIsHDR(payload) {
				hdr = true
			}
		}
		off = start + int(sz)
	}
	return width, height, hdr
}

func parseEBMLColourIsHDR(p []byte) bool {
	off := 0
	for off < len(p) {
		id, sz, unk, hdrSize, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdrSize
		if unk || start+int(sz) > len(p) {
			break
		}
		if id == idTransferChars {
			tc := readUintBE(p[start : start+int(sz)])
			if tc == 16 || tc == 18 {
				return true
			}
		}
		off = start + int(sz)
	}
	return false
}

func parseEBMLAudio(p []byte) int {
	off := 0
	for off < len(p) {
		id, sz, unk, hdrSize, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdrSize
		if unk || start+int(sz) > len(p) {
			break
		}
		if id == idChannels {
			return int(readUintBE(p[start : start+int(sz)]))
		}
		off = start + int(sz)
	}
	return 0
}

func parseEBMLBlockAdditionMappingIsDV(p []byte) bool {
	off := 0
	for off < len(p) {
		id, sz, unk, hdrSize, ok := readEBMLElementHeader(p, off)
		if !ok {
			break
		}
		start := off + hdrSize
		if unk || start+int(sz) > len(p) {
			break
		}
		if id == idBlockAddIDType {
			t := readUintBE(p[start : start+int(sz)])
			// FourCC "dvcC" (0x64766343) or "dvvC" (0x64767643)
			if t == 0x64766343 || t == 0x64767643 {
				return true
			}
		}
		off = start + int(sz)
	}
	return false
}

func mapEBMLVideoCodec(codecID string) string {
	switch codecID {
	case "V_MPEG4/ISO/AVC":
		return "h264"
	case "V_MPEGH/ISO/HEVC":
		return "hevc"
	case "V_AV1":
		return "av1"
	case "V_VP9":
		return "vp9"
	case "V_VP8":
		return "vp8"
	case "V_MPEG2":
		return "mpeg2"
	default:
		return codecID
	}
}

func mapEBMLAudioCodec(codecID string) string {
	switch codecID {
	case "A_AAC", "A_AAC/MPEG4/LC", "A_AAC/MPEG4/SBR", "A_AAC/MPEG2/LC":
		return "aac"
	case "A_AC3":
		return "ac3"
	case "A_EAC3":
		return "eac3"
	case "A_TRUEHD":
		return "truehd"
	case "A_DTS", "A_DTS/EXPRESS", "A_DTS/LOSSLESS":
		return "dts"
	case "A_FLAC":
		return "flac"
	case "A_OPUS":
		return "opus"
	case "A_VORBIS":
		return "vorbis"
	case "A_MPEG/L3":
		return "mp3"
	default:
		return codecID
	}
}

// ---------------------------------------------------------------------------
// EBML Low-Level Helpers
// ---------------------------------------------------------------------------

func readEBMLElementHeader(data []byte, off int) (id uint64, size uint64, unknown bool, headerSize int, ok bool) {
	id, idLen, _, idOK := readVINT(data[off:], false)
	if !idOK {
		return 0, 0, false, 0, false
	}
	size, szLen, szUnknown, szOK := readVINT(data[off+idLen:], true)
	if !szOK {
		return 0, 0, false, 0, false
	}
	return id, size, szUnknown, idLen + szLen, true
}

func readVINT(data []byte, maskMarker bool) (val uint64, length int, unknown bool, ok bool) {
	if len(data) == 0 {
		return 0, 0, false, false
	}
	first := data[0]
	if first == 0 {
		return 0, 0, false, false
	}
	length = 1
	mask := byte(0x80)
	for first&mask == 0 {
		length++
		mask >>= 1
		if length > 8 {
			return 0, 0, false, false
		}
	}
	if len(data) < length {
		return 0, 0, false, false
	}

	if maskMarker {
		b0 := first & (mask - 1)
		val = uint64(b0)
		allOnes := b0 == (mask - 1)
		for i := 1; i < length; i++ {
			b := data[i]
			val = (val << 8) | uint64(b)
			if b != 0xFF {
				allOnes = false
			}
		}
		unknown = allOnes
	} else {
		val = uint64(first)
		for i := 1; i < length; i++ {
			val = (val << 8) | uint64(data[i])
		}
	}
	return val, length, unknown, true
}

func readUintBE(b []byte) uint64 {
	var v uint64
	for _, x := range b {
		v = (v << 8) | uint64(x)
	}
	return v
}

func readFloatBE(b []byte) float64 {
	switch len(b) {
	case 4:
		return float64(math.Float32frombits(binary.BigEndian.Uint32(b)))
	case 8:
		return math.Float64frombits(binary.BigEndian.Uint64(b))
	default:
		return 0
	}
}

func readEBMLString(b []byte) string {
	b = bytes.TrimRight(b, "\x00")
	return strings.TrimSpace(string(b))
}

func appendUnique(slice []string, item string) []string {
	for _, existing := range slice {
		if existing == item {
			return slice
		}
	}
	return append(slice, item)
}
