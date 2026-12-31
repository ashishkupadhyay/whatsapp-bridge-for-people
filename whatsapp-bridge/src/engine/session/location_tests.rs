//! Where a photo or video was taken comes out of the copy People sends, and nothing else: made-up
//! files of each kind, built here byte by byte (SEC-REL-03). Their places are made up too.

use super::location::{Patched, Unreadable, patches};
use super::uploading::{Clean, part_of, prepare};
use std::io::{Cursor, Read, Seek, SeekFrom};
use whatsapp_rust::wacore::download::MediaType;

const PLACE: &[u8] = b"+12.3456+034.5678/";

/// The parts one after the other.
fn cat(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

fn le16(n: u16) -> [u8; 2] {
    n.to_le_bytes()
}

fn le32(n: u32) -> [u8; 4] {
    n.to_le_bytes()
}

/// An EXIF block (TIFF, little-endian) of 92 bytes: IFD0 at 8 with the turn (6: on its side) and the
/// GPS pointer, the GPS directory at 38 with "N" and a latitude, its three fractions at 68.
fn exif() -> Vec<u8> {
    let mut t = b"II\x2a\x00".to_vec();
    t.extend(le32(8));
    let entry = |t: &mut Vec<u8>, tag: u16, kind: u16, count: u32, value: [u8; 4]| {
        t.extend(le16(tag));
        t.extend(le16(kind));
        t.extend(le32(count));
        t.extend(value);
    };
    t.extend(le16(2));
    entry(&mut t, 0x0112, 3, 1, [6, 0, 0, 0]);
    entry(&mut t, 0x8825, 4, 1, le32(38));
    t.extend(le32(0));
    t.extend(le16(2));
    entry(&mut t, 0x0001, 2, 2, [b'N', 0, 0, 0]);
    entry(&mut t, 0x0002, 5, 3, le32(68));
    t.extend(le32(0));
    for value in [12, 34, 56] {
        t.extend(le32(value));
        t.extend(le32(1));
    }
    assert_eq!(t.len(), 92);
    t
}

/// XMP as a phone's camera writes it, without a place.
const XMP: &str = concat!(
    r#"<x:xmpmeta xmlns:x="adobe:ns:meta/"><rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">"#,
    r#"<rdf:Description xmlns:exif="http://ns.adobe.com/exif/1.0/" exif:DateTimeOriginal="2026-12-31T09:00:00"/></rdf:RDF></x:xmpmeta>"#
);

/// XMP with a place, as a photo editor may write it.
const XMP_PLACE: &str = r#"<x:xmpmeta xmlns:x="adobe:ns:meta/"><rdf:Description exif:GPSLatitude="12,34.5N"/></x:xmpmeta>"#;

/// A JPEG: EXIF and XMP before the picture, then made-up picture bytes. The EXIF block starts at 12.
fn jpeg() -> Vec<u8> {
    jpeg_with(XMP)
}

fn jpeg_with(xmp: &str) -> Vec<u8> {
    let mut j = vec![0xFF, 0xD8];
    let mut app1 = |body: &[u8]| {
        j.extend([0xFF, 0xE1]);
        j.extend(u16::try_from(body.len() + 2).expect("small").to_be_bytes());
        j.extend(body);
    };
    app1(&cat(&[b"Exif\0\0", &exif()]));
    app1(&cat(&[b"http://ns.adobe.com/xap/1.0/\0", xmp.as_bytes()]));
    j.extend([0xFF, 0xDA, 0x00, 0x02]);
    j.extend((0..2_000).map(|n| (n % 200) as u8));
    j.extend([0xFF, 0xD9]);
    j
}

/// A PNG chunk; its CRC isn't read, so zeros stand for it.
fn png_chunk(kind: &[u8; 4], data: &[u8]) -> Vec<u8> {
    cat(&[&u32::try_from(data.len()).expect("small").to_be_bytes(), kind, data, &[0; 4]])
}

fn mp4_box(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
    cat(&[&u32::try_from(body.len() + 8).expect("small").to_be_bytes(), kind, body])
}

/// A QuickTime file: its place in `©xyz` and in `meta` (keys and ilst), a 3GPP `loci` in its track,
/// what else it says beside them, and 1 MB of made-up picture in `mdat`.
fn movie() -> (Vec<u8>, std::ops::Range<usize>) {
    let xyz = mp4_box(b"\xA9xyz", &cat(&[&[0x00, 0x12, 0x15, 0xC7], PLACE]));
    let day = mp4_box(b"\xA9day", b"\x00\x0A\x15\xC72026-12-31");
    let hdlr = mp4_box(b"hdlr", &cat(&[&[0; 8], b"mdta", &[0; 13]]));
    let key = |name: &[u8]| cat(&[&u32::try_from(name.len() + 8).expect("small").to_be_bytes(), b"mdta", name]);
    let keys = mp4_box(
        b"keys",
        &cat(&[&[0; 4], &2u32.to_be_bytes(), &key(b"com.apple.quicktime.location.ISO6709"), &key(b"com.apple.quicktime.make")]),
    );
    let data = |value: &[u8]| mp4_box(b"data", &cat(&[&[0, 0, 0, 1, 0, 0, 0, 0], value]));
    let ilst = mp4_box(b"ilst", &[mp4_box(&1u32.to_be_bytes(), &data(PLACE)), mp4_box(&2u32.to_be_bytes(), &data(b"Made-up make"))].concat());
    let meta = mp4_box(b"meta", &[hdlr, keys, ilst].concat());
    let loci = mp4_box(b"loci", &cat(&[&[0; 6], b"Made-up place\0", &[0; 13]]));
    let trak = mp4_box(b"trak", &mp4_box(b"udta", &loci));
    let moov = mp4_box(b"moov", &[mp4_box(b"udta", &[xyz, day].concat()), meta, trak].concat());
    let ftyp = mp4_box(b"ftyp", b"qt  \0\0\0\0qt  ");
    let picture = mp4_box(b"mdat", &vec![0x5A; 1 << 20]);
    let start = ftyp.len() + moov.len() + 8;
    (([ftyp, moov, picture].concat()), start..start + (1 << 20))
}

/// The copy People sends of `file`.
fn cleaned(file: &[u8]) -> Vec<u8> {
    let found = patches(&mut Cursor::new(file), file.len() as u64).expect("readable");
    let mut out = Vec::new();
    Patched { inner: Cursor::new(file), at: 0, patches: found }.read_to_end(&mut out).expect("read");
    assert_eq!(out.len(), file.len(), "nothing moves");
    out
}

fn has(bytes: &[u8], what: &[u8]) -> bool {
    bytes.windows(what.len()).any(|w| w == what)
}

#[test]
fn a_jpeg_loses_its_place_and_keeps_its_turn_its_date_and_its_picture() {
    let file = jpeg();
    let copy = cleaned(&file);
    let tiff = 12;
    assert_eq!(copy[tiff..tiff + 38], file[tiff..tiff + 38], "the header, the turn and the GPS pointer stay");
    assert!(copy[tiff + 38..tiff + 92].iter().all(|b| *b == 0), "the GPS directory and its values are zeros");
    let text = String::from_utf8_lossy(&copy);
    assert!(text.contains(r#"exif:DateTimeOriginal="2026-12-31T09:00:00""#), "its XMP stays, with its date");
    let picture = file.len() - 2_004;
    assert_eq!(copy[picture..], file[picture..], "the picture isn't touched");
}

/// 31 Dec review: rare places aren't written over; the app sends a copy of such a file (SEC-PRIV-11).
#[test]
fn a_rare_place_makes_the_file_unreadable_and_a_copy_goes() {
    let read = |file: &[u8]| patches(&mut Cursor::new(file), file.len() as u64).err();
    let png = |chunk: Vec<u8>| cat(&[b"\x89PNG\r\n\x1a\n", &png_chunk(b"IHDR", &[0; 13]), &chunk, &png_chunk(b"IEND", &[])]);
    assert_eq!(read(&png(png_chunk(b"eXIf", &exif()))), Some(Unreadable), "a PNG's EXIF place");
    let itxt = |flag: u8, text: &str| png_chunk(b"iTXt", &cat(&[b"XML:com.adobe.xmp\0", &[flag, 0, 0, 0], text.as_bytes()]));
    assert_eq!(read(&png(itxt(0, XMP_PLACE))), Some(Unreadable), "a PNG's XMP place");
    assert_eq!(read(&png(itxt(1, "made-up"))), Some(Unreadable), "compressed XMP can't be read");
    assert_eq!(read(&jpeg_with(XMP_PLACE)), Some(Unreadable), "a JPEG's XMP place");
    let webp = cat(&[b"RIFF", &4u32.to_le_bytes(), b"WEBP"]);
    assert_eq!(read(&webp), Some(Unreadable), "WebP isn't read");

    let plain = png(itxt(0, XMP));
    assert_eq!(cleaned(&plain), plain, "a PNG without a place goes as it is");
}
/// Counts what is read, to show that a video's picture never is.
struct Counting {
    inner: Cursor<Vec<u8>>,
    read: u64,
}

impl Read for Counting {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.read += n as u64;
        Ok(n)
    }
}

impl Seek for Counting {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(to)
    }
}

#[test]
fn a_video_loses_its_place_keeps_the_rest_and_its_picture_is_never_read() {
    let (file, picture) = movie();
    let mut counting = Counting { inner: Cursor::new(file.clone()), read: 0 };
    let found = patches(&mut counting, file.len() as u64).expect("readable");
    assert!(counting.read < 4_096, "a few boxes' headers and small boxes only: {} bytes", counting.read);
    assert!(!found.is_empty());

    let copy = cleaned(&file);
    assert!(!has(&copy, PLACE) && !has(&copy, b"Made-up place") && !has(&copy, b"\xA9xyz"), "every place is gone");
    assert!(has(&copy, b"\xA9day") && has(&copy, b"2026-12-31") && has(&copy, b"Made-up make"), "the rest stays");
    assert_eq!(copy[picture.clone()], file[picture], "the picture isn't touched");
}

#[test]
fn a_cleaned_copy_has_nothing_more_to_clean() {
    for file in [jpeg(), movie().0] {
        let once = cleaned(&file);
        assert_eq!(cleaned(&once), once, "the same bytes again, so a copy encrypted again is the same");
    }
}

#[test]
fn a_file_without_a_place_stays_byte_for_byte() {
    let plain = cat(&[&[0xFF, 0xD8, 0xFF, 0xDA, 0x00, 0x02], &[0x11; 500], &[0xFF, 0xD9]]);
    assert_eq!(cleaned(&plain), plain);
    let movie = [mp4_box(b"ftyp", b"isom\0\0\0\0isom"), mp4_box(b"moov", &mp4_box(b"mvhd", &[0; 100])), mp4_box(b"mdat", &[7; 300])].concat();
    assert_eq!(cleaned(&movie), movie);
}

#[test]
fn a_file_whose_structure_cant_be_read_is_unreadable() {
    let read = |file: &[u8]| patches(&mut Cursor::new(file), file.len() as u64).err();
    assert_eq!(read(b"made-up text, not a picture"), Some(Unreadable));
    assert_eq!(read(&[0xFF, 0xD8, 0xFF, 0xE1, 0xFF, 0xFF, 0, 0]), Some(Unreadable), "a segment past the end");
    assert_eq!(read(&cat(&[&mp4_box(b"ftyp", b"isom\0\0\0\0"), &9_999u32.to_be_bytes(), b"moov"])), Some(Unreadable), "a box past the end");
    let mut gps_past_the_end = jpeg();
    // The GPS pointer: IFD0's second entry, its value at 30 in the EXIF block.
    gps_past_the_end[12 + 30..12 + 34].copy_from_slice(&le32(5_000));
    assert_eq!(read(&gps_past_the_end), Some(Unreadable), "a pointer out of its block");
}

/// The bridge's copy, as `uploading::prepare` makes it from the user's file.
fn copied(name: &str, file: &[u8], media: MediaType, clean: Clean) -> std::io::Result<Vec<u8>> {
    let folder = crate::engine::testing::Folder::new(name);
    let source = folder.0.join("made-up-source");
    std::fs::write(&source, file).expect("source");
    let copy = folder.0.join("copy");
    let made = prepare(&source, Some(&copy), &folder.0.join("out.enc"), media, None, clean);
    let bytes = made.map(|_| std::fs::read(part_of(&copy)).expect("copy"));
    assert_eq!(std::fs::read(&source).expect("source"), file, "the user's own file is never changed");
    if bytes.is_err() {
        assert!(!part_of(&copy).exists() && !folder.0.join("out.enc").exists(), "nothing left behind");
    }
    bytes
}

#[test]
fn a_document_goes_byte_for_byte_with_its_place_and_a_photo_without() {
    let file = jpeg();
    assert_eq!(copied("location-document", &file, MediaType::Document, Clean::No).expect("a document"), file, "a document the user chose stays as it is");
    assert_eq!(copied("location-photo", &file, MediaType::Image, Clean::Must).expect("a photo"), cleaned(&file));
    assert_eq!(copied("location-turned", &file, MediaType::Document, Clean::IfReadable).expect("turned"), cleaned(&file), "one People turned into a document");
}

#[test]
fn a_photo_that_cant_be_read_isnt_sent_and_a_turned_document_goes_as_it_is() {
    let file = b"made-up bytes, not a picture".to_vec();
    let refused = copied("location-unreadable", &file, MediaType::Image, Clean::Must).expect_err("refused");
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData, "the app sends a copy of it instead");
    assert_eq!(copied("location-unreadable-document", &file, MediaType::Document, Clean::IfReadable).expect("goes"), file);
}

/// Counts what a file on disk gives, for the measurement below.
struct CountingFile {
    inner: std::fs::File,
    read: u64,
}

impl Read for CountingFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.read += n as u64;
        Ok(n)
    }
}

impl Seek for CountingFile {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(to)
    }
}

/// The cost of looking for a place in real files (e2 build pass): `PEOPLE_MEASURE_FILES`, paths split by
/// `;`. Prints per file its size, the time, the bytes read and the places found: numbers only.
#[test]
#[ignore = "measures files on this PC; see the comment"]
fn what_looking_for_a_place_costs() {
    let files = std::env::var("PEOPLE_MEASURE_FILES").expect("PEOPLE_MEASURE_FILES");
    for (index, path) in files.split(';').filter(|path| !path.is_empty()).enumerate() {
        let inner = std::fs::File::open(path).expect("the file");
        let len = inner.metadata().expect("its size").len();
        let mut counting = CountingFile { inner, read: 0 };
        let started = std::time::Instant::now();
        let found = patches(&mut counting, len);
        let took = started.elapsed();
        let places = found.as_ref().map_or(-1, |found| found.len() as i64);
        println!("file {index}: {len} bytes, {} us, {} bytes read, places {places}", took.as_micros(), counting.read);
    }
}