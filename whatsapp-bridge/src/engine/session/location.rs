//! Takes where a photo or video was taken out of the copy People sends of a file that goes as it is
//! (31 Dec: a video phones play, and the Original choice). The copies the app makes carry no
//! metadata at all; a file that goes as it is would carry the phone's position.
//!
//! Rules:
//! * Only the position goes, nothing else: a photo keeps its turn, its date and its colour profile.
//! * In place, so that no offset in the file moves: the bytes are written over as the copy is made
//!   (`uploading::prepare`). The user's own file is never changed.
//!   - JPEG's EXIF: the GPS directory is emptied, its values zeroed.
//!   - MP4 and QuickTime: `©xyz`, `loci` and the `com.apple.quicktime.location.*` items become `free`
//!     boxes of zeros.
//! * Rare places aren't written over (31 Dec review: little use for much code): a PNG's, and XMP's
//!   `exif:GPS…`. Such a file is `Unreadable`, as is one whose structure can't be read safely or of
//!   another kind (WebP, HEIC): the app sends a copy of it instead (SEC-PRIV-11).
//! * Running it again on its own result finds nothing more, so a copy encrypted again later (with its
//!   stored key) gives the same bytes.

use std::io::{Read, Seek, SeekFrom};

/// Bytes written over the file's own at `at`, as its copy is made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Patch {
    pub(crate) at: u64,
    pub(crate) bytes: Vec<u8>,
}

/// The file's structure can't be read safely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Unreadable;

type Found = Result<(), Unreadable>;

/// Larger EXIF, XMP or box contents than this aren't read: a real one is a few KB.
const MOST_READ: u64 = 1 << 20;

/// The patches that take the position out of the file `len` bytes long; none when it says nothing of
/// where it was taken (`pe_where_taken` asks just that). JPEG, PNG, and MP4 or QuickTime.
pub(crate) fn patches(file: &mut (impl Read + Seek), len: u64) -> Result<Vec<Patch>, Unreadable> {
    let head = read_at(file, 0, 12.min(len))?;
    let mut out = Vec::new();
    if head.starts_with(&[0xFF, 0xD8]) {
        jpeg(file, len, &mut out)?;
    } else if head.starts_with(b"\x89PNG\r\n\x1a\n") {
        png(file, len)?;
    } else if head.len() >= 8 && [b"ftyp", b"moov", b"mdat", b"free", b"wide", b"skip"].iter().any(|kind| &head[4..8] == *kind) {
        boxes(file, 0, len, 0, &mut out)?;
    } else {
        return Err(Unreadable);
    }
    out.retain(|patch| !patch.bytes.is_empty());
    out.sort_by_key(|patch| patch.at);
    Ok(out)
}

fn read_at(file: &mut (impl Read + Seek), at: u64, len: u64) -> Result<Vec<u8>, Unreadable> {
    if len > MOST_READ {
        return Err(Unreadable);
    }
    file.seek(SeekFrom::Start(at)).map_err(|_| Unreadable)?;
    let mut bytes = vec![0; len as usize];
    file.read_exact(&mut bytes).map_err(|_| Unreadable)?;
    Ok(bytes)
}

fn u16_be(bytes: &[u8], at: usize) -> Result<u16, Unreadable> {
    bytes.get(at..at + 2).map(|b| u16::from_be_bytes([b[0], b[1]])).ok_or(Unreadable)
}

fn u32_be(bytes: &[u8], at: usize) -> Result<u32, Unreadable> {
    bytes.get(at..at + 4).map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]])).ok_or(Unreadable)
}

/// JPEG: the APP1 segments before the picture, EXIF and XMP.
fn jpeg(file: &mut (impl Read + Seek), len: u64, out: &mut Vec<Patch>) -> Found {
    let mut at = 2u64;
    while at + 4 <= len {
        let head = read_at(file, at, 4)?;
        if head[0] != 0xFF {
            return Err(Unreadable);
        }
        let marker = head[1];
        if marker == 0xFF {
            at += 1;
            continue;
        }
        // Start of the picture or its end: no metadata comes after.
        if marker == 0xDA || marker == 0xD9 {
            return Ok(());
        }
        if (0xD0..=0xD7).contains(&marker) || marker == 0x01 {
            at += 2;
            continue;
        }
        let size = u64::from(u16_be(&head, 2)?);
        if size < 2 || at + 2 + size > len {
            return Err(Unreadable);
        }
        if marker == 0xE1 {
            let body_at = at + 4;
            let body = read_at(file, body_at, size - 2)?;
            if let Some(tiff) = body.strip_prefix(b"Exif\0\0") {
                exif_gps(tiff, body_at + 6, out)?;
            } else if body.starts_with(b"http://ns.adobe.com/") {
                // XMP, or the extended XMP that goes on in further segments.
                xmp_gps(&body)?;
            }
        }
        at += 2 + size;
    }
    Ok(())
}

/// PNG: a place in `eXIf`, or XMP's in an `iTXt` (or one compressed, which can't be read), is rare:
/// such a file is `Unreadable`, and a copy goes.
fn png(file: &mut (impl Read + Seek), len: u64) -> Found {
    let mut at = 8u64;
    while at + 12 <= len {
        let head = read_at(file, at, 8)?;
        let size = u64::from(u32_be(&head, 0)?);
        let kind = &head[4..8];
        if at + 12 + size > len {
            return Err(Unreadable);
        }
        if kind == b"IEND" {
            return Ok(());
        }
        if kind == b"eXIf" {
            let data = read_at(file, at + 8, size)?;
            let mut found = Vec::new();
            exif_gps(data.strip_prefix(b"Exif\0\0").unwrap_or(&data), 0, &mut found)?;
            if !found.is_empty() {
                return Err(Unreadable);
            }
        } else if kind == b"iTXt" {
            let data = read_at(file, at + 8, size)?;
            const KEY: &[u8] = b"XML:com.adobe.xmp\0";
            if data.starts_with(KEY) && data.get(KEY.len()) != Some(&0) {
                return Err(Unreadable);
            }
            xmp_gps(&data)?;
        }
        at += 12 + size;
    }
    Ok(())
}
/// EXIF (`tiff`, which starts at `base` in the file): the GPS directory that IFD0 points to is emptied
/// and its values zeroed; the pointer stays, to a directory with nothing in it.
fn exif_gps(tiff: &[u8], base: u64, out: &mut Vec<Patch>) -> Found {
    let little = match tiff.get(..2) {
        Some(b"II") => true,
        Some(b"MM") => false,
        _ => return Err(Unreadable),
    };
    let u16_at = |at: usize| tiff.get(at..at + 2).map(|b| if little { u16::from_le_bytes([b[0], b[1]]) } else { u16::from_be_bytes([b[0], b[1]]) }).ok_or(Unreadable);
    let u32_at = |at: usize| {
        tiff.get(at..at + 4)
            .map(|b| if little { u32::from_le_bytes([b[0], b[1], b[2], b[3]]) } else { u32::from_be_bytes([b[0], b[1], b[2], b[3]]) })
            .ok_or(Unreadable)
    };
    if u16_at(2)? != 42 {
        return Err(Unreadable);
    }
    let ifd0 = u32_at(4)? as usize;
    let mut gps = None;
    for entry in 0..usize::from(u16_at(ifd0)?) {
        let at = ifd0 + 2 + entry * 12;
        if u16_at(at)? == 0x8825 {
            gps = Some(u32_at(at + 8)? as usize);
        }
    }
    let Some(gps) = gps else { return Ok(()) };
    let count = usize::from(u16_at(gps)?);
    // Emptied already: nothing to say where it was taken, so a copy cleaned once is found clean.
    if count == 0 {
        return Ok(());
    }
    for entry in 0..count {
        let at = gps + 2 + entry * 12;
        let width = match u16_at(at + 2)? {
            1 | 2 | 6 | 7 => 1,
            3 | 8 => 2,
            4 | 9 | 11 => 4,
            5 | 10 | 12 => 8,
            _ => return Err(Unreadable),
        };
        let size = width * u32_at(at + 4)? as usize;
        if size > 4 {
            let value = u32_at(at + 8)? as usize;
            if value.checked_add(size).is_none_or(|end| end > tiff.len()) {
                return Err(Unreadable);
            }
            out.push(Patch { at: base + value as u64, bytes: vec![0; size] });
        }
    }
    // The count, the entries and the next directory's pointer.
    let end = gps + 2 + count * 12 + 4;
    if end > tiff.len() {
        return Err(Unreadable);
    }
    out.push(Patch { at: base + gps as u64, bytes: vec![0; end - gps] });
    Ok(())
}

/// XMP that says where it was taken (`exif:GPS…`) is rare beside EXIF's: it isn't written over, and
/// the file is `Unreadable`, so that a copy goes.
fn xmp_gps(xmp: &[u8]) -> Found {
    if xmp.windows(8).any(|w| w == b"exif:GPS") { Err(Unreadable) } else { Ok(()) }
}
/// MP4 and QuickTime boxes between `from` and `to`: into `moov`, `trak`, `udta` and `meta`, where the
/// position is kept.
fn boxes(file: &mut (impl Read + Seek), from: u64, to: u64, depth: u32, out: &mut Vec<Patch>) -> Found {
    if depth > 8 {
        return Err(Unreadable);
    }
    let mut at = from;
    while at + 8 <= to {
        let head = read_at(file, at, 8)?;
        let mut size = u64::from(u32_be(&head, 0)?);
        let kind = [head[4], head[5], head[6], head[7]];
        let mut header = 8;
        if size == 1 {
            size = u64::from_be_bytes(read_at(file, at + 8, 8)?.try_into().map_err(|_| Unreadable)?);
            header = 16;
        } else if size == 0 {
            size = to - at;
        }
        if size < header || at.checked_add(size).is_none_or(|end| end > to) {
            return Err(Unreadable);
        }
        let (inside, end) = (at + header, at + size);
        match &kind {
            b"moov" | b"trak" | b"udta" => boxes(file, inside, end, depth + 1, out)?,
            b"meta" => meta(file, inside, end, depth, out)?,
            b"\xA9xyz" | b"loci" => blank_box(at, size, header, out)?,
            b"XMP_" => xmp_gps(&read_at(file, inside, end - inside)?)?,
            b"uuid" if size >= header + 16 => {
                const XMP: [u8; 16] = [0xBE, 0x7A, 0xCF, 0xCB, 0x97, 0xA9, 0x42, 0xE8, 0x9C, 0x71, 0x99, 0x94, 0x91, 0xE3, 0xAF, 0xAC];
                if read_at(file, inside, 16)? == XMP {
                    xmp_gps(&read_at(file, inside + 16, end - inside - 16)?)?;
                }
            }
            _ => {}
        }
        at = end;
    }
    Ok(())
}

/// A `meta` box: ISO's has four bytes of version first, QuickTime's doesn't. Its `keys` name the
/// `ilst` items: those of the position become `free`, as do `©xyz` items.
fn meta(file: &mut (impl Read + Seek), inside: u64, end: u64, depth: u32, out: &mut Vec<Patch>) -> Found {
    if end - inside < 8 {
        return Ok(());
    }
    let start = if &read_at(file, inside + 4, 4)? == b"hdlr" { inside } else { inside + 4 };
    let mut children = Vec::new();
    let mut at = start;
    while at + 8 <= end {
        let head = read_at(file, at, 8)?;
        let size = u64::from(u32_be(&head, 0)?);
        if size < 8 || at + size > end {
            return Err(Unreadable);
        }
        children.push(([head[4], head[5], head[6], head[7]], at, size));
        at += size;
    }
    let mut places = Vec::new();
    if let Some((_, keys_at, keys_size)) = children.iter().find(|(kind, _, _)| kind == b"keys") {
        let keys = read_at(file, keys_at + 8, keys_size - 8)?;
        let mut at = 8;
        for index in 1..=u32_be(&keys, 4)? {
            let size = u32_be(&keys, at)? as usize;
            let name = keys.get(at + 8..at + size).ok_or(Unreadable)?;
            if size < 8 {
                return Err(Unreadable);
            }
            if name.starts_with(b"com.apple.quicktime.location") {
                places.push(index.to_be_bytes());
            }
            at += size;
        }
    }
    for (kind, at, size) in &children {
        match kind {
            b"ilst" => {
                let mut item = at + 8;
                while item + 8 <= at + size {
                    let head = read_at(file, item, 8)?;
                    let item_size = u64::from(u32_be(&head, 0)?);
                    let item_kind = [head[4], head[5], head[6], head[7]];
                    if item_size < 8 || item + item_size > at + size {
                        return Err(Unreadable);
                    }
                    if &item_kind == b"\xA9xyz" || places.contains(&item_kind) {
                        blank_box(item, item_size, 8, out)?;
                    }
                    item += item_size;
                }
            }
            b"udta" => boxes(file, at + 8, at + size, depth + 1, out)?,
            b"XMP_" => xmp_gps(&read_at(file, at + 8, size - 8)?)?,
            _ => {}
        }
    }
    Ok(())
}

/// The box at `at` becomes a `free` box of zeros, of the same size.
fn blank_box(at: u64, size: u64, header: u64, out: &mut Vec<Patch>) -> Found {
    if size - header > MOST_READ {
        return Err(Unreadable);
    }
    out.push(Patch { at: at + 4, bytes: b"free".to_vec() });
    out.push(Patch { at: at + header, bytes: vec![0; (size - header) as usize] });
    Ok(())
}

/// Reads `inner` with the patches written over it: the copy People sends.
pub(crate) struct Patched<R> {
    pub(crate) inner: R,
    pub(crate) at: u64,
    pub(crate) patches: Vec<Patch>,
}

impl<R: Read> Read for Patched<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        let (start, end) = (self.at, self.at + n as u64);
        for patch in &self.patches {
            let (from, to) = (patch.at.max(start), (patch.at + patch.bytes.len() as u64).min(end));
            if from < to {
                buf[(from - start) as usize..(to - start) as usize].copy_from_slice(&patch.bytes[(from - patch.at) as usize..(to - patch.at) as usize]);
            }
        }
        self.at = end;
        Ok(n)
    }
}
