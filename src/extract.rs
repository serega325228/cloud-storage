use std::{env, fs, os::unix::fs::PermissionsExt, path::Path, process::Stdio, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    task::spawn_blocking,
    time::timeout,
};

use crate::files::MAX_INDEX_BYTES;

const TEXT_LIMIT: usize = 1024 * 1024;
const CONVERSION_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
enum Format {
    Plain,
    Markdown,
    Docx,
    Pdf,
    Png,
    Jpeg,
    Tiff,
    Bmp,
    Webp,
}

impl Format {
    fn from_name(name: &str) -> Option<Self> {
        let extension = Path::new(name).extension()?.to_str()?;
        [
            ("txt", Self::Plain),
            ("md", Self::Markdown),
            ("markdown", Self::Markdown),
            ("docx", Self::Docx),
            ("pdf", Self::Pdf),
            ("png", Self::Png),
            ("jpg", Self::Jpeg),
            ("jpeg", Self::Jpeg),
            ("tif", Self::Tiff),
            ("tiff", Self::Tiff),
            ("bmp", Self::Bmp),
            ("webp", Self::Webp),
        ]
        .into_iter()
        .find_map(|(ext, format)| extension.eq_ignore_ascii_case(ext).then_some(format))
    }

    fn ocr(self) -> bool {
        matches!(
            self,
            Self::Png | Self::Jpeg | Self::Tiff | Self::Bmp | Self::Webp
        )
    }

    // Pin the parser rather than letting an upload select any of Xberg's
    // supported formats. Only the converter decodes images and opens archives.
    fn validated_mime(self, data: &[u8]) -> Result<&'static str> {
        ensure!(!data.is_empty(), "empty document");
        ensure!(
            data.len() <= MAX_INDEX_BYTES as usize,
            "document exceeds 32 MiB"
        );
        if self.ocr() {
            ensure!(data.len() >= 12, "incomplete image header");
        }
        Ok(match self {
            Self::Plain | Self::Markdown => {
                ensure!(data.len() <= TEXT_LIMIT, "text exceeds 1 MiB");
                // Xberg accepts lossy UTF-8. Reject binary or empty text first.
                let text = str::from_utf8(data).context("expected UTF-8 text")?;
                ensure!(
                    text.chars().any(|c| !separator(c)),
                    "no readable text found"
                );
                if matches!(self, Self::Plain) {
                    "text/plain"
                } else {
                    "text/markdown"
                }
            }
            Self::Docx if data.starts_with(b"PK\x03\x04") => {
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            }
            Self::Pdf if data.starts_with(b"%PDF-") => "application/pdf",
            Self::Png if data.starts_with(b"\x89PNG\r\n\x1a\n") => "image/png",
            Self::Jpeg if data.starts_with(b"\xff\xd8\xff") => "image/jpeg",
            Self::Tiff if data.starts_with(b"II*\0") || data.starts_with(b"MM\0*") => "image/tiff",
            Self::Bmp if data.starts_with(b"BM") && data[6..10] == [0; 4] => "image/bmp",
            Self::Webp if data.starts_with(b"RIFF") && data[8..].starts_with(b"WEBPVP8") => {
                "image/webp"
            }
            _ => bail!("content does not match document format"),
        })
    }
}

pub(crate) fn method(name: &str) -> Option<&'static str> {
    Some(if Format::from_name(name)?.ocr() {
        "ocr"
    } else {
        "text"
    })
}

pub(crate) async fn extract(name: &str, data: Vec<u8>) -> Result<String> {
    let format = Format::from_name(name).context("unsupported document format")?;
    let (dir, mime) = spawn_blocking(move || prepare(format, data)).await??;
    let output = convert(dir.path(), mime, format.ocr()).await?;
    spawn_blocking(move || normalize(&output)).await?
}

fn prepare(format: Format, mut data: Vec<u8>) -> Result<(TempDir, &'static str)> {
    let mime = format.validated_mime(&data)?;
    if matches!(format, Format::Markdown) {
        // Markdown parsers can replace NUL with a visible replacement character.
        for byte in &mut data {
            if *byte == 0 {
                *byte = b' ';
            }
        }
    }
    let dir = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    fs::write(dir.path().join("input"), data)?;
    Ok((dir, mime))
}

fn valid_language(language: &str) -> bool {
    language.len() <= 255
        && language.split('+').all(|code| {
            !code.is_empty() && code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
}

// Only the primary document is eligible for indexing, not its attachments.
const EXTRACTION_CONFIG: &str = r#"{
    "use_cache": false,
    "max_archive_depth": 0,
    "max_embedded_file_bytes": 0,
    "images": {"extract_images": false},
    "enable_quality_processing": false,
    "strict_parse": true,
    "security_limits": {"max_archive_size": 67108864, "max_pages": 1024},
    "concurrency": {"max_threads": 1}
}"#;

async fn convert(dir: &Path, mime: &str, ocr: bool) -> Result<Vec<u8>> {
    // prlimit execs the CLI in place, so cancellation kills the converter itself.
    let mut command = Command::new("/usr/bin/prlimit");
    command
        .args([
            "--as=536870912",
            "--core=0",
            "--fsize=67108864",
            "--",
            "/usr/local/bin/xberg",
            "extract",
            "--no-config-discovery",
            "--config-json",
            EXTRACTION_CONFIG,
            "--format",
            "text",
            "--content-format",
            "plain",
            "--mime-type",
            mime,
            "input",
        ])
        .current_dir(dir)
        .env_clear()
        .env("HOME", dir)
        .env("TMPDIR", dir)
        .env("XBERG_CACHE_DIR", dir)
        .env("MALLOC_ARENA_MAX", "2")
        .env("TOKIO_WORKER_THREADS", "1")
        .env("RAYON_NUM_THREADS", "1")
        .env("OMP_THREAD_LIMIT", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if ocr {
        let language = env::var("OCR_LANG").unwrap_or_else(|_| "eng".into());
        ensure!(valid_language(&language), "invalid OCR language");
        // Do not let the converter download missing language models at runtime.
        let tessdata = Path::new("/usr/share/tesseract-ocr/5/tessdata");
        for code in language.split('+') {
            ensure!(
                tessdata.join(format!("{code}.traineddata")).is_file(),
                "missing OCR language data"
            );
        }
        command.env("TESSDATA_PREFIX", tessdata).args([
            "--ocr",
            "true",
            "--ocr-backend",
            "tesseract",
            "--ocr-language",
            &language,
        ]);
    } else {
        command.args(["--disable-ocr", "true"]);
    }
    let mut child = command
        .spawn()
        .context("could not start Xberg via prlimit")?;
    let stdout = child.stdout.take().context("missing converter stdout")?;
    let result = timeout(CONVERSION_TIMEOUT, async {
        let output = read_output(stdout).await?;
        let status = child.wait().await?;
        ensure!(status.success(), "Xberg failed ({status})");
        Ok(output)
    })
    .await
    .context("Xberg timed out")
    .and_then(|result| result);
    if result.is_err() && child.id().is_some() {
        child.kill().await?;
    }
    result
}

async fn read_output(stdout: impl AsyncRead + Unpin) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    stdout
        .take(TEXT_LIMIT as u64 + 1)
        .read_to_end(&mut output)
        .await?;
    ensure!(output.len() <= TEXT_LIMIT, "text exceeds 1 MiB");
    Ok(output)
}

fn separator(ch: char) -> bool {
    ch.is_whitespace() || ch.is_control() || ch == '\u{feff}'
}

fn normalize(output: &[u8]) -> Result<String> {
    let text = str::from_utf8(output).context("expected UTF-8 text")?;
    let mut value = String::with_capacity(text.len());
    for (i, line) in text.trim_matches(separator).lines().enumerate() {
        if i != 0 {
            value.push('\n');
        }
        for (j, word) in line
            .split(separator)
            .filter(|word| !word.is_empty())
            .enumerate()
        {
            if j != 0 {
                value.push(' ');
            }
            value.push_str(word);
        }
    }
    ensure!(!value.is_empty(), "no readable text found");
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_by_final_extension_and_rejects_ocr_file_lists() {
        assert_eq!(method("photo.txt.JpEg"), Some("ocr"));
        assert_eq!(method("notes.MARKDOWN"), Some("text"));
        assert_eq!(method("photo.png.exe"), None);
        assert_eq!(method("pdf"), None);
        for name in ["a.png", "a.jpg", "a.tif", "a.bmp", "a.webp"] {
            let format = Format::from_name(name).unwrap();
            assert!(format.validated_mime(b"/tmp/another-user.png\n").is_err());
        }
    }

    #[test]
    fn rejects_mismatched_and_incomplete_document_headers() {
        let png = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR";
        assert!(Format::Png.validated_mime(&png[..8]).is_err());
        assert!(Format::Jpeg.validated_mime(png).is_err());
        assert!(
            Format::Webp
                .validated_mime(b"RIFF\0\0\0\0WAVEfmt ")
                .is_err()
        );
        assert!(
            Format::Bmp
                .validated_mime(b"BM/another-user.png\n")
                .is_err()
        );
        assert!(Format::Docx.validated_mime(b"%PDF-1.7\n").is_err());
        assert!(Format::Pdf.validated_mime(b"PK\x03\x04").is_err());
    }

    #[test]
    fn accepts_language_combinations_but_not_paths_or_arguments() {
        assert!(valid_language("eng+chi_sim"));
        for language in [
            "",
            "eng+",
            "--config",
            "../eng",
            "eng\nfra",
            "eng+/tmp/model",
        ] {
            assert!(!valid_language(language));
        }
    }

    #[test]
    fn normalizes_unicode_and_rejects_unreadable_text() {
        let input = "\u{feff}  Caf\u{e9}\r\n\t世界\0данные\u{a0}";
        assert_eq!(normalize(input.as_bytes()).unwrap(), "Café\n世界 данные");
        let multiline = "e\u{301}\n\n日本語";
        assert_eq!(normalize(multiline.as_bytes()).unwrap(), multiline);
        for unreadable in [&[][..], &[0xff], b"\t\n\0 "] {
            assert!(Format::Plain.validated_mime(unreadable).is_err());
            assert!(Format::Markdown.validated_mime(unreadable).is_err());
            assert!(normalize(unreadable).is_err());
        }
    }

    #[tokio::test]
    async fn enforces_byte_limits_without_returning_truncated_text() {
        let mut data = vec![b'x'; TEXT_LIMIT - 1];
        data.extend_from_slice("é".as_bytes());
        assert!(read_output(data.as_slice()).await.is_err());
        assert!(Format::Plain.validated_mime(&data).is_err());
        data.truncate(TEXT_LIMIT - 1);
        data.push(b'y');
        assert_eq!(read_output(data.as_slice()).await.unwrap(), data);
    }
}
