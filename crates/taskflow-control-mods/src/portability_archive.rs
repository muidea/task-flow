//! Bounded POSIX ustar + gzip reader/writer for TaskFlow `.tfws.tar.gz` portability bundles.
//!
//! Zero extra Cargo dependencies: reuses `flate2` + `sha2`. Defends against path traversal,
//! absolute paths, backslashes, NUL bytes, symlinks, hardlinks, device/FIFO nodes, duplicate
//! entries, and decompression bombs.

use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use taskflow_proto::{
    PORTABILITY_MAX_DEP_MANIFEST_BYTES, PORTABILITY_MAX_ENTRIES, PORTABILITY_MAX_MANIFEST_BYTES,
    PORTABILITY_MAX_SNAPSHOT_BYTES, PORTABILITY_MAX_UNCOMPRESSED_BYTES, TaskFlowError,
    TaskFlowResult,
};

const TAR_BLOCK: usize = 512;

fn sha256_hex_file(path: &Path) -> TaskFlowResult<(String, u64)> {
    let mut f = File::open(path).map_err(|e| {
        TaskFlowError::Internal(format!("open '{}' for sha256: {e}", path.display()))
    })?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = f.read(&mut buf).map_err(|e| {
            TaskFlowError::Internal(format!("read '{}' for sha256: {e}", path.display()))
        })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    Ok((hex_lower(&hasher.finalize()), total))
}

pub fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn validate_archive_rel_path(raw: &str) -> TaskFlowResult<String> {
    let stripped = raw.trim_end_matches('/');
    if stripped.is_empty()
        || stripped.bytes().any(|b| b < 0x20 || b == 0x7f)
        || stripped.starts_with('/')
        || stripped.contains('\\')
        || stripped.len() > 255
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid archive entry path '{raw}'"
        )));
    }
    for seg in stripped.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." || seg.contains(':') {
            return Err(TaskFlowError::InvalidRequest(format!(
                "unsafe archive entry path '{raw}'"
            )));
        }
    }
    if !Path::new(stripped)
        .components()
        .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "unsafe archive entry path components '{raw}'"
        )));
    }
    Ok(stripped.to_string())
}

fn split_ustar_name_prefix(path: &str) -> TaskFlowResult<(&str, &str)> {
    if path.len() <= 100 {
        return Ok((path, ""));
    }
    if path.len() > 255 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "archive path too long ({} > 255): '{path}'",
            path.len()
        )));
    }
    let min_split = path.len().saturating_sub(100);
    for (idx, ch) in path.char_indices() {
        if ch == '/' && idx >= min_split && idx <= 155 {
            let prefix = &path[..idx];
            let name = &path[idx + 1..];
            if !name.is_empty() && name.len() <= 100 && prefix.len() <= 155 {
                return Ok((name, prefix));
            }
        }
    }
    Err(TaskFlowError::InvalidRequest(format!(
        "archive path cannot fit POSIX ustar header: '{path}'"
    )))
}

fn write_octal(dst: &mut [u8], val: u64) {
    let width = dst.len();
    if width == 0 {
        return;
    }
    let formatted = format!("{:0width$o}", val, width = width - 1);
    let bytes = formatted.as_bytes();
    dst.fill(0);
    if bytes.len() < width {
        dst[..bytes.len()].copy_from_slice(bytes);
    } else {
        dst[..width - 1].copy_from_slice(&bytes[bytes.len() - (width - 1)..]);
    }
}

fn write_ustar_header(
    out: &mut impl Write,
    rel_path: &str,
    size: u64,
    typeflag: u8,
) -> TaskFlowResult<()> {
    let (name, prefix) = split_ustar_name_prefix(rel_path)?;
    let mut hdr = [0u8; TAR_BLOCK];
    hdr[..name.len()].copy_from_slice(name.as_bytes());
    write_octal(
        &mut hdr[100..108],
        if typeflag == b'5' { 0o755 } else { 0o644 },
    );
    write_octal(&mut hdr[108..116], 0);
    write_octal(&mut hdr[116..124], 0);
    write_octal(&mut hdr[124..136], size);
    write_octal(&mut hdr[136..148], 0);
    hdr[148..156].fill(b' ');
    hdr[156] = typeflag;
    hdr[257..263].copy_from_slice(b"ustar\0");
    hdr[263..265].copy_from_slice(b"00");
    if !prefix.is_empty() {
        hdr[345..345 + prefix.len()].copy_from_slice(prefix.as_bytes());
    }
    let chksum: u32 = hdr.iter().map(|&b| b as u32).sum();
    let chksum_str = format!("{chksum:06o}\0 ");
    hdr[148..156].copy_from_slice(chksum_str.as_bytes());
    out.write_all(&hdr)
        .map_err(|e| TaskFlowError::Internal(format!("write tar header '{rel_path}': {e}")))?;
    Ok(())
}

fn pad_tar_block(out: &mut impl Write, size: u64) -> TaskFlowResult<()> {
    let rem = (size as usize) % TAR_BLOCK;
    if rem != 0 {
        let pad = vec![0u8; TAR_BLOCK - rem];
        out.write_all(&pad)
            .map_err(|e| TaskFlowError::Internal(format!("write tar padding: {e}")))?;
    }
    Ok(())
}

pub struct PortabilityBundleWriter {
    out_path: PathBuf,
    encoder: GzEncoder<BufWriter<File>>,
    checksums: BTreeMap<String, String>,
    entry_count: usize,
    uncompressed_bytes: u64,
}

impl PortabilityBundleWriter {
    pub fn create(out_path: &Path) -> TaskFlowResult<Self> {
        if let Some(parent) = out_path.parent() {
            fs::create_dir_all(parent).map_err(|e| {
                TaskFlowError::Internal(format!(
                    "create bundle parent dir '{}': {e}",
                    parent.display()
                ))
            })?;
        }
        let file = File::create(out_path).map_err(|e| {
            TaskFlowError::Internal(format!("create bundle '{}': {e}", out_path.display()))
        })?;
        let encoder = GzEncoder::new(BufWriter::new(file), Compression::default());
        Ok(Self {
            out_path: out_path.to_path_buf(),
            encoder,
            checksums: BTreeMap::new(),
            entry_count: 0,
            uncompressed_bytes: 0,
        })
    }

    pub fn add_bytes(&mut self, raw_rel_path: &str, bytes: &[u8]) -> TaskFlowResult<()> {
        let rel = validate_archive_rel_path(raw_rel_path)?;
        if rel == "checksums.sha256" {
            return Err(TaskFlowError::InvalidRequest(
                "checksums.sha256 is reserved by bundle writer".into(),
            ));
        }
        if self.checksums.contains_key(&rel) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "duplicate archive entry '{rel}'"
            )));
        }
        self.entry_count = self.entry_count.saturating_add(1);
        if self.entry_count > PORTABILITY_MAX_ENTRIES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "bundle entry count exceeds limit ({PORTABILITY_MAX_ENTRIES})"
            )));
        }
        let next_total = self.uncompressed_bytes.saturating_add(bytes.len() as u64);
        if next_total > PORTABILITY_MAX_UNCOMPRESSED_BYTES {
            return Err(TaskFlowError::InvalidRequest(
                "bundle uncompressed size exceeds limit".into(),
            ));
        }
        write_ustar_header(&mut self.encoder, &rel, bytes.len() as u64, b'0')?;
        self.encoder
            .write_all(bytes)
            .map_err(|e| TaskFlowError::Internal(format!("write tar body '{rel}': {e}")))?;
        pad_tar_block(&mut self.encoder, bytes.len() as u64)?;
        let digest = hex_lower(&Sha256::digest(bytes));
        self.checksums.insert(rel, digest);
        self.uncompressed_bytes = next_total;
        Ok(())
    }

    pub fn add_file(&mut self, raw_rel_path: &str, src_path: &Path) -> TaskFlowResult<()> {
        let rel = validate_archive_rel_path(raw_rel_path)?;
        if rel == "checksums.sha256" {
            return Err(TaskFlowError::InvalidRequest(
                "checksums.sha256 is reserved by bundle writer".into(),
            ));
        }
        if self.checksums.contains_key(&rel) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "duplicate archive entry '{rel}'"
            )));
        }
        let meta = fs::symlink_metadata(src_path)
            .map_err(|e| TaskFlowError::Internal(format!("stat '{}': {e}", src_path.display())))?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "refusing to archive non-regular file '{}'",
                src_path.display()
            )));
        }
        let size = meta.len();
        self.entry_count = self.entry_count.saturating_add(1);
        if self.entry_count > PORTABILITY_MAX_ENTRIES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "bundle entry count exceeds limit ({PORTABILITY_MAX_ENTRIES})"
            )));
        }
        let next_total = self.uncompressed_bytes.saturating_add(size);
        if next_total > PORTABILITY_MAX_UNCOMPRESSED_BYTES {
            return Err(TaskFlowError::InvalidRequest(
                "bundle uncompressed size exceeds limit".into(),
            ));
        }
        write_ustar_header(&mut self.encoder, &rel, size, b'0')?;
        let mut src =
            BufReader::new(File::open(src_path).map_err(|e| {
                TaskFlowError::Internal(format!("open '{}': {e}", src_path.display()))
            })?);
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        let mut copied = 0u64;
        loop {
            let n = src.read(&mut buf).map_err(|e| {
                TaskFlowError::Internal(format!("read '{}': {e}", src_path.display()))
            })?;
            if n == 0 {
                break;
            }
            self.encoder
                .write_all(&buf[..n])
                .map_err(|e| TaskFlowError::Internal(format!("write tar stream '{rel}': {e}")))?;
            hasher.update(&buf[..n]);
            copied = copied.saturating_add(n as u64);
        }
        if copied != size {
            return Err(TaskFlowError::Internal(format!(
                "file size changed while archiving '{rel}' ({copied} != {size})"
            )));
        }
        pad_tar_block(&mut self.encoder, size)?;
        self.checksums.insert(rel, hex_lower(&hasher.finalize()));
        self.uncompressed_bytes = next_total;
        Ok(())
    }

    pub fn finish(mut self) -> TaskFlowResult<(String, u64)> {
        let mut manifest_lines = String::new();
        for (path, digest) in &self.checksums {
            manifest_lines.push_str(&format!("{digest}  {path}\n"));
        }
        let chk_bytes = manifest_lines.as_bytes();
        write_ustar_header(
            &mut self.encoder,
            "checksums.sha256",
            chk_bytes.len() as u64,
            b'0',
        )?;
        self.encoder
            .write_all(chk_bytes)
            .map_err(|e| TaskFlowError::Internal(format!("write checksums.sha256: {e}")))?;
        pad_tar_block(&mut self.encoder, chk_bytes.len() as u64)?;
        // Two 512-byte zero blocks terminate POSIX tar archive
        let trailer = [0u8; TAR_BLOCK * 2];
        self.encoder
            .write_all(&trailer)
            .map_err(|e| TaskFlowError::Internal(format!("write tar trailer: {e}")))?;
        let mut bw = self
            .encoder
            .finish()
            .map_err(|e| TaskFlowError::Internal(format!("finish gzip bundle: {e}")))?;
        bw.flush()
            .map_err(|e| TaskFlowError::Internal(format!("flush bundle file: {e}")))?;
        drop(bw);
        sha256_hex_file(&self.out_path)
    }
}

fn parse_cstr(bytes: &[u8]) -> TaskFlowResult<&str> {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    std::str::from_utf8(&bytes[..end])
        .map_err(|_| TaskFlowError::InvalidRequest("non-UTF8 tar header field".into()))
}

fn parse_octal(bytes: &[u8]) -> TaskFlowResult<u64> {
    let s = parse_cstr(bytes)?.trim();
    if s.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(s, 8)
        .map_err(|_| TaskFlowError::InvalidRequest(format!("invalid octal tar field '{s}'")))
}

fn read_exact_or_eof(r: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
    let mut read_so_far = 0usize;
    while read_so_far < buf.len() {
        let n = r.read(&mut buf[read_so_far..])?;
        if n == 0 {
            if read_so_far == 0 {
                return Ok(false);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated tar header",
            ));
        }
        read_so_far += n;
    }
    Ok(true)
}

#[derive(Debug, Clone)]
pub struct ExtractedPortabilityBundle {
    pub files: BTreeMap<String, String>, // rel_path -> sha256 hex
    pub uncompressed_bytes: u64,
}

fn extract_inner(
    bundle_path: &Path,
    dest_dir: &Path,
    max_uncompressed_bytes: u64,
    max_entries: usize,
) -> TaskFlowResult<ExtractedPortabilityBundle> {
    fs::create_dir_all(dest_dir).map_err(|e| {
        TaskFlowError::Internal(format!("create extract dir '{}': {e}", dest_dir.display()))
    })?;
    let file = File::open(bundle_path)
        .map_err(|e| TaskFlowError::InvalidRequest(format!("open bundle failed: {e}")))?;
    let gz = GzDecoder::new(BufReader::new(file));
    let mut reader = gz.take(max_uncompressed_bytes.saturating_add(1));

    let mut hdr = [0u8; TAR_BLOCK];
    let mut total_uncompressed = 0u64;
    let mut seen_paths = HashSet::new();
    let mut actual_files: BTreeMap<String, String> = BTreeMap::new();
    let mut checksums_raw: Option<String> = None;
    let mut entry_count = 0usize;

    loop {
        let has_hdr = read_exact_or_eof(&mut reader, &mut hdr)
            .map_err(|e| TaskFlowError::InvalidRequest(format!("corrupt tar stream: {e}")))?;
        if !has_hdr {
            break;
        }
        if hdr.iter().all(|&b| b == 0) {
            break;
        }
        total_uncompressed = total_uncompressed.saturating_add(TAR_BLOCK as u64);
        if total_uncompressed > max_uncompressed_bytes {
            return Err(TaskFlowError::InvalidRequest(
                "bundle uncompressed size exceeds limit (possible decompression bomb)".into(),
            ));
        }

        // Verify tar header checksum
        let expected_chk = parse_octal(&hdr[148..156])?;
        let mut unsigned_sum = 0u64;
        for (i, &b) in hdr.iter().enumerate() {
            unsigned_sum += if (148..156).contains(&i) {
                b' ' as u64
            } else {
                b as u64
            };
        }
        if unsigned_sum != expected_chk {
            return Err(TaskFlowError::InvalidRequest(
                "invalid tar header checksum".into(),
            ));
        }

        let typeflag = hdr[156];
        if !matches!(typeflag, b'0' | 0 | b'5') {
            return Err(TaskFlowError::InvalidRequest(format!(
                "unsupported/forbidden tar entry type '{typeflag}' (links, devices, PAX extensions are rejected)"
            )));
        }

        let name_part = parse_cstr(&hdr[..100])?;
        let prefix_part = parse_cstr(&hdr[345..500])?;
        let raw_path = if prefix_part.is_empty() {
            name_part.to_string()
        } else {
            format!("{prefix_part}/{name_part}")
        };
        let rel = validate_archive_rel_path(&raw_path)?;
        if !seen_paths.insert(rel.clone()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "duplicate archive entry '{rel}'"
            )));
        }

        entry_count = entry_count.saturating_add(1);
        if entry_count > max_entries {
            return Err(TaskFlowError::InvalidRequest(format!(
                "archive entry count exceeds limit ({max_entries})"
            )));
        }

        let size = parse_octal(&hdr[124..136])?;
        let pad_len = if size % (TAR_BLOCK as u64) == 0 {
            0
        } else {
            (TAR_BLOCK as u64) - (size % (TAR_BLOCK as u64))
        };
        let next_total = total_uncompressed
            .saturating_add(size)
            .saturating_add(pad_len);
        if next_total > max_uncompressed_bytes {
            return Err(TaskFlowError::InvalidRequest(
                "bundle uncompressed size exceeds limit (possible decompression bomb)".into(),
            ));
        }

        // Enforce per-JSON size caps
        if rel == "manifest.json" && size > PORTABILITY_MAX_MANIFEST_BYTES as u64 {
            return Err(TaskFlowError::InvalidRequest(
                "manifest.json exceeds 64 KiB cap".into(),
            ));
        }
        if rel == "dependency_manifest.json" && size > PORTABILITY_MAX_DEP_MANIFEST_BYTES as u64 {
            return Err(TaskFlowError::InvalidRequest(
                "dependency_manifest.json exceeds 1 MiB cap".into(),
            ));
        }
        if rel == "workspace_snapshot.json" && size > PORTABILITY_MAX_SNAPSHOT_BYTES as u64 {
            return Err(TaskFlowError::InvalidRequest(
                "workspace_snapshot.json exceeds 128 MiB cap".into(),
            ));
        }

        let target_path = dest_dir.join(&rel);
        if typeflag == b'5' {
            if size != 0 {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "directory entry '{rel}' must have zero size"
                )));
            }
            fs::create_dir_all(&target_path).map_err(|e| {
                TaskFlowError::Internal(format!("create dir '{}': {e}", target_path.display()))
            })?;
            continue;
        }

        if let Some(parent) = target_path.parent() {
            fs::create_dir_all(parent).map_err(|e| {
                TaskFlowError::Internal(format!("create parent '{}': {e}", parent.display()))
            })?;
        }
        let mut out_file = BufWriter::new(File::create(&target_path).map_err(|e| {
            TaskFlowError::Internal(format!("create file '{}': {e}", target_path.display()))
        })?);
        let mut hasher = Sha256::new();
        let mut remaining = size;
        let mut buf = [0u8; 64 * 1024];
        while remaining > 0 {
            let to_read = remaining.min(buf.len() as u64) as usize;
            reader.read_exact(&mut buf[..to_read]).map_err(|e| {
                TaskFlowError::InvalidRequest(format!("truncated tar entry '{rel}': {e}"))
            })?;
            out_file.write_all(&buf[..to_read]).map_err(|e| {
                TaskFlowError::Internal(format!("write file '{}': {e}", target_path.display()))
            })?;
            hasher.update(&buf[..to_read]);
            remaining -= to_read as u64;
        }
        out_file.flush().map_err(|e| {
            TaskFlowError::Internal(format!("flush file '{}': {e}", target_path.display()))
        })?;
        drop(out_file);

        if pad_len > 0 {
            let mut pad = vec![0u8; pad_len as usize];
            reader.read_exact(&mut pad).map_err(|e| {
                TaskFlowError::InvalidRequest(format!("truncated tar padding for '{rel}': {e}"))
            })?;
        }
        total_uncompressed = next_total;

        if rel == "checksums.sha256" {
            if size > 4 * 1024 * 1024 {
                return Err(TaskFlowError::InvalidRequest(
                    "checksums.sha256 exceeds size limit".into(),
                ));
            }
            let content = fs::read_to_string(&target_path).map_err(|_| {
                TaskFlowError::InvalidRequest("checksums.sha256 is not valid UTF-8".into())
            })?;
            checksums_raw = Some(content);
        } else {
            actual_files.insert(rel, hex_lower(&hasher.finalize()));
        }
    }

    // Enforce 1-to-1 SHA-256 verification against checksums.sha256
    let chk_text = checksums_raw.ok_or_else(|| {
        TaskFlowError::InvalidRequest("bundle missing required checksums.sha256".into())
    })?;
    let mut expected_files: BTreeMap<String, String> = BTreeMap::new();
    for line in chk_text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((digest, path_part)) = trimmed.split_once("  ") else {
            return Err(TaskFlowError::InvalidRequest(format!(
                "malformed checksums.sha256 line '{trimmed}'"
            )));
        };
        let digest = digest.trim().to_ascii_lowercase();
        let rel = validate_archive_rel_path(path_part.trim())?;
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid sha256 digest in checksums.sha256 for '{rel}'"
            )));
        }
        if expected_files.insert(rel.clone(), digest).is_some() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "duplicate checksums.sha256 entry '{rel}'"
            )));
        }
    }
    if expected_files.len() != actual_files.len() {
        return Err(TaskFlowError::InvalidRequest(
            "checksums.sha256 entry count mismatch with extracted files".into(),
        ));
    }
    for (rel, expected_sha) in &expected_files {
        let Some(actual_sha) = actual_files.get(rel) else {
            return Err(TaskFlowError::InvalidRequest(format!(
                "bundle missing file listed in checksums.sha256: '{rel}'"
            )));
        };
        if actual_sha != expected_sha {
            return Err(TaskFlowError::InvalidRequest(format!(
                "SHA-256 mismatch for bundle file '{rel}'"
            )));
        }
    }

    Ok(ExtractedPortabilityBundle {
        files: actual_files,
        uncompressed_bytes: total_uncompressed,
    })
}

pub fn extract_portability_bundle_safely(
    bundle_path: &Path,
    dest_dir: &Path,
    max_uncompressed_bytes: u64,
    max_entries: usize,
) -> TaskFlowResult<ExtractedPortabilityBundle> {
    let res = extract_inner(bundle_path, dest_dir, max_uncompressed_bytes, max_entries);
    if res.is_err() {
        let _ = fs::remove_dir_all(dest_dir);
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn write_custom_tar_gz(path: &Path, entries: &[(&str, u8, &[u8])]) {
        let f = File::create(path).unwrap();
        let mut enc = GzEncoder::new(f, Compression::default());
        for &(name, typeflag, data) in entries {
            let mut hdr = [0u8; TAR_BLOCK];
            hdr[..name.len()].copy_from_slice(name.as_bytes());
            write_octal(&mut hdr[100..108], 0o644);
            write_octal(&mut hdr[124..136], data.len() as u64);
            hdr[148..156].fill(b' ');
            hdr[156] = typeflag;
            hdr[257..263].copy_from_slice(b"ustar\0");
            hdr[263..265].copy_from_slice(b"00");
            let chk: u32 = hdr.iter().map(|&b| b as u32).sum();
            let s = format!("{chk:06o}\0 ");
            hdr[148..156].copy_from_slice(s.as_bytes());
            enc.write_all(&hdr).unwrap();
            enc.write_all(data).unwrap();
            pad_tar_block(&mut enc, data.len() as u64).unwrap();
        }
        enc.write_all(&[0u8; TAR_BLOCK * 2]).unwrap();
        enc.finish().unwrap();
    }

    #[test]
    fn roundtrip_and_security_rejections() {
        let dir = TempDir::new().unwrap();
        let bundle = dir.path().join("ok.tfws.tar.gz");
        let mut w = PortabilityBundleWriter::create(&bundle).unwrap();
        w.add_bytes("manifest.json", br#"{"ok":true}"#).unwrap();
        w.add_bytes("attachments/DRF-1/hello.txt", b"hello world")
            .unwrap();
        let (sha, size) = w.finish().unwrap();
        assert_eq!(sha.len(), 64);
        assert!(size > 0);

        let out_ok = dir.path().join("out-ok");
        let ext = extract_portability_bundle_safely(
            &bundle,
            &out_ok,
            PORTABILITY_MAX_UNCOMPRESSED_BYTES,
            PORTABILITY_MAX_ENTRIES,
        )
        .unwrap();
        assert_eq!(ext.files.len(), 2);
        assert_eq!(
            fs::read_to_string(out_ok.join("attachments/DRF-1/hello.txt")).unwrap(),
            "hello world"
        );

        // Path traversal rejected & dest cleaned
        let bad_trav = dir.path().join("trav.tar.gz");
        write_custom_tar_gz(&bad_trav, &[("../evil", b'0', b"x")]);
        let out_trav = dir.path().join("out-trav");
        assert!(extract_portability_bundle_safely(&bad_trav, &out_trav, 1024 * 1024, 16).is_err());
        assert!(!out_trav.exists());

        // Windows drive-letter prefix, colon, and ASCII control chars rejected (F-06)
        for bad_rel in [
            "C:evil.txt",
            "C:Users/x.txt",
            "sub/file:stream",
            "a\x01b",
            "a\nb",
            "a\rb",
            "a\tb",
        ] {
            assert!(
                validate_archive_rel_path(bad_rel).is_err(),
                "expected validate_archive_rel_path to reject {bad_rel:?}"
            );
        }
        let bad_drive = dir.path().join("drive.tar.gz");
        write_custom_tar_gz(&bad_drive, &[("C:evil.txt", b'0', b"x")]);
        let out_drive = dir.path().join("out-drive");
        assert!(
            extract_portability_bundle_safely(&bad_drive, &out_drive, 1024 * 1024, 16).is_err()
        );
        assert!(!out_drive.exists());

        // Symlink rejected
        let bad_sym = dir.path().join("sym.tar.gz");
        write_custom_tar_gz(&bad_sym, &[("link", b'2', b"")]);
        let out_sym = dir.path().join("out-sym");
        assert!(extract_portability_bundle_safely(&bad_sym, &out_sym, 1024 * 1024, 16).is_err());
        assert!(!out_sym.exists());

        // Duplicate entry rejected
        let bad_dup = dir.path().join("dup.tar.gz");
        write_custom_tar_gz(&bad_dup, &[("a.txt", b'0', b"1"), ("a.txt", b'0', b"2")]);
        let out_dup = dir.path().join("out-dup");
        assert!(extract_portability_bundle_safely(&bad_dup, &out_dup, 1024 * 1024, 16).is_err());

        // Missing checksums.sha256 rejected
        let bad_nochksum = dir.path().join("nochksum.tar.gz");
        write_custom_tar_gz(&bad_nochksum, &[("a.txt", b'0', b"1")]);
        let out_nc = dir.path().join("out-nc");
        assert!(
            extract_portability_bundle_safely(&bad_nochksum, &out_nc, 1024 * 1024, 16).is_err()
        );

        // Tampered checksum rejected
        let bad_sha = dir.path().join("badsha.tar.gz");
        let fake_chk = format!("{}  a.txt\n", "0".repeat(64));
        write_custom_tar_gz(
            &bad_sha,
            &[
                ("a.txt", b'0', b"tampered"),
                ("checksums.sha256", b'0', fake_chk.as_bytes()),
            ],
        );
        let out_bs = dir.path().join("out-bs");
        assert!(extract_portability_bundle_safely(&bad_sha, &out_bs, 1024 * 1024, 16).is_err());
        assert!(!out_bs.exists());

        // Decompression bomb cap rejected
        let big = vec![b'A'; 4096];
        let bomb = dir.path().join("bomb.tar.gz");
        let mut bw = PortabilityBundleWriter::create(&bomb).unwrap();
        bw.add_bytes("big.bin", &big).unwrap();
        bw.finish().unwrap();
        let out_bomb = dir.path().join("out-bomb");
        assert!(extract_portability_bundle_safely(&bomb, &out_bomb, 2048, 16).is_err());
        assert!(!out_bomb.exists());
    }
}
