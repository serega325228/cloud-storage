use std::{
    env,
    io::{Cursor, Read},
    path::Path,
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use quick_xml::{Reader, escape::resolve_xml_entity, events::Event};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
    task::spawn_blocking,
    time::timeout,
};
use zip::ZipArchive;

const TEXT_LIMIT: usize = 1024 * 1024;
const XML_LIMIT: usize = 8 * TEXT_LIMIT;
const CONVERSION_TIMEOUT: Duration = Duration::from_secs(60);

enum Format {
    Plain,
    Docx,
    Pdf,
    Image,
}

fn format(name: &str) -> Option<Format> {
    let extension = Path::new(name).extension()?.to_str()?;
    let matches = |ext: &str| extension.eq_ignore_ascii_case(ext);
    if ["txt", "md", "markdown"].into_iter().any(matches) {
        Some(Format::Plain)
    } else if matches("docx") {
        Some(Format::Docx)
    } else if matches("pdf") {
        Some(Format::Pdf)
    } else if ["png", "jpg", "jpeg", "tif", "tiff", "bmp", "webp"]
        .into_iter()
        .any(matches)
    {
        Some(Format::Image)
    } else {
        None
    }
}

pub(crate) fn method(name: &str) -> Option<&'static str> {
    match format(name)? {
        Format::Image => Some("ocr"),
        _ => Some("text"),
    }
}

pub(crate) async fn extract(name: &str, data: Vec<u8>) -> Result<String> {
    let format = format(name).context("unsupported document format")?;
    let data = match format {
        Format::Pdf => convert("pdftotext", &["-enc", "UTF-8", "-", "-"], data).await?,
        Format::Image => {
            ensure!(is_image(&data), "unsupported image content");
            let lang = env::var("OCR_LANG").unwrap_or_else(|_| "eng".into());
            convert("tesseract", &["stdin", "stdout", "-l", &lang], data).await?
        }
        _ => data,
    };
    spawn_blocking(move || {
        let mut text = IndexText::default();
        if matches!(format, Format::Docx) {
            read_docx(&data, &mut text)?;
        } else {
            ensure!(data.len() <= TEXT_LIMIT, "text exceeds 1 MiB");
            text.append(str::from_utf8(&data).context("expected UTF-8 text")?)?;
        }
        ensure!(!text.value.is_empty(), "no readable text found");
        Ok(text.value)
    })
    .await?
}

// Tesseract treats unrecognized input as a list of local filenames, even on stdin.
fn is_image(data: &[u8]) -> bool {
    data.len() >= 12
        && (data.starts_with(b"\x89PNG\r\n\x1a\n")
            || data.starts_with(b"\xff\xd8\xff")
            || data.starts_with(b"II*\0")
            || data.starts_with(b"MM\0*")
            || data.starts_with(b"BM")
            || (data.starts_with(b"RIFF") && &data[8..12] == b"WEBP"))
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

async fn convert(tool: &str, args: &[&str], data: Vec<u8>) -> Result<Vec<u8>> {
    // prlimit execs the converter in place, so cancellation kills the converter itself.
    let mut child = Command::new("/usr/bin/prlimit")
        .args(["--as=536870912", "--core=0", "--", tool])
        .args(args)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("OMP_THREAD_LIMIT", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("could not start {tool} via prlimit"))?;
    let mut stdin = child.stdin.take().context("missing converter stdin")?;
    let stdout = child.stdout.take().context("missing converter stdout")?;
    let result = timeout(CONVERSION_TIMEOUT, async {
        // Drop stdin as soon as the write completes: both tools need EOF.
        let (_, output) = tokio::try_join!(
            async move {
                stdin
                    .write_all(&data)
                    .await
                    .context("writing converter input")
            },
            read_output(stdout),
        )?;
        let status = child.wait().await?;
        ensure!(status.success(), "{tool} failed ({status})");
        Ok(output)
    })
    .await
    .with_context(|| format!("{tool} timed out"))
    .and_then(|result| result);
    if result.is_err() && child.id().is_some() {
        child.kill().await?;
    }
    result
}

// Runs can split a word. Only insert a separator when the source supplies one.
#[derive(Default)]
struct IndexText {
    value: String,
    space: bool,
}

impl IndexText {
    fn append(&mut self, fragment: &str) -> Result<()> {
        fragment.chars().try_for_each(|ch| self.push(ch))
    }

    fn push(&mut self, ch: char) -> Result<()> {
        if ch.is_whitespace() || ch.is_control() || ch == '\u{feff}' {
            self.space = !self.value.is_empty();
        } else {
            ensure!(
                self.value.len() + usize::from(self.space) + ch.len_utf8() <= TEXT_LIMIT,
                "text exceeds 1 MiB"
            );
            if self.space {
                self.value.push(' ');
                self.space = false;
            }
            self.value.push(ch);
        }
        Ok(())
    }
}

fn read_docx(data: &[u8], text: &mut IndexText) -> Result<()> {
    let mut archive = ZipArchive::new(Cursor::new(data))?;
    let document = archive.by_name("word/document.xml")?;
    ensure!(
        document.size() <= XML_LIMIT as u64,
        "DOCX XML exceeds 8 MiB"
    );
    // Do not trust the uncompressed size in the ZIP directory.
    let mut xml = String::new();
    document
        .take(XML_LIMIT as u64 + 1)
        .read_to_string(&mut xml)?;
    ensure!(xml.len() <= XML_LIMIT, "DOCX XML exceeds 8 MiB");

    let mut reader = Reader::from_str(&xml);
    reader.config_mut().expand_empty_elements = true;
    let mut depth = 0;
    let mut in_text = false;
    loop {
        match reader.read_event()? {
            Event::Start(tag) => {
                depth += 1;
                ensure!(depth <= 256, "DOCX XML nesting too deep");
                match tag.local_name().as_ref() {
                    b"t" => in_text = true,
                    b"p" | b"tab" | b"br" | b"cr" => text.push(' ')?,
                    _ => {}
                }
            }
            Event::End(tag) => {
                depth -= 1;
                if tag.local_name().as_ref() == b"t" {
                    in_text = false;
                }
            }
            Event::Text(value) if in_text => text.append(&value.decode()?)?,
            Event::CData(value) if in_text => text.append(&value.decode()?)?,
            Event::GeneralRef(reference) if in_text => {
                if let Some(ch) = reference.resolve_char_ref()? {
                    text.push(ch)?;
                } else {
                    let entity = reference.decode()?;
                    text.append(resolve_xml_entity(&entity).context("unknown DOCX entity")?)?;
                }
            }
            Event::DocType(_) => bail!("DOCTYPE is not supported in DOCX"),
            Event::Eof => {
                ensure!(depth == 0, "incomplete DOCX XML");
                return Ok(());
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

    fn archive(path: &str, xml: &str) -> Vec<u8> {
        let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
        let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        zip.start_file(path, options).unwrap();
        zip.write_all(xml.as_bytes()).unwrap();
        zip.finish().unwrap().into_inner()
    }

    #[test]
    fn routes_by_final_extension_and_rejects_ocr_file_lists() {
        assert_eq!(method("photo.txt.JpEg"), Some("ocr"));
        assert_eq!(method("notes.MARKDOWN"), Some("text"));
        assert_eq!(method("photo.png.exe"), None);
        assert_eq!(method("pdf"), None);
        assert!(!is_image(b"/tmp/another-user.png\n"));
    }

    #[tokio::test]
    async fn normalizes_unicode_and_rejects_unreadable_text() {
        let input = "\u{feff}  Caf\u{e9}\r\n\t世界\0данные\u{a0}";
        assert_eq!(
            extract("a.Md", input.into()).await.unwrap(),
            "Café 世界 данные"
        );
        assert!(extract("b.txt", vec![0xff]).await.is_err());
        assert!(extract("c.txt", b"\t\n\0 ".to_vec()).await.is_err());
    }

    #[tokio::test]
    async fn joins_runs_and_decodes_entities_without_indexing_field_codes() {
        let xml = r#"<w:document xmlns:w="urn:test"><w:body>
            <w:p><w:r><w:t>caf</w:t></w:r><w:r><w:t>é &amp; &#x4E16;&#30028;</w:t>
            <w:tab/><w:t><![CDATA[<raw>]]></w:t><w:br/><w:t>line</w:t></w:r></w:p>
            <w:p><w:instrText>hidden</w:instrText><w:t>next</w:t></w:p>
            </w:body></w:document>"#;
        let data = archive("word/document.xml", xml);
        assert_eq!(
            extract("a.DOCX", data).await.unwrap(),
            "café & 世界 <raw> line next"
        );
    }

    #[tokio::test]
    async fn rejects_invalid_or_misplaced_document_xml() {
        let data = archive("../word/document.xml", "<t>outside</t>");
        assert!(extract("a.docx", data).await.is_err());
        for xml in [
            "<t>partial",
            "<t>&unknown;</t>",
            "<!DOCTYPE t><t>unsafe</t>",
        ] {
            let data = archive("word/document.xml", xml);
            assert!(extract("b.docx", data).await.is_err());
        }
    }

    #[tokio::test]
    async fn enforces_byte_limits_without_returning_truncated_text() {
        let data = vec![b'x'; TEXT_LIMIT + 1];
        assert!(read_output(data.as_slice()).await.is_err());
        assert!(extract("a.txt", data).await.is_err());
        let xml = format!("<t>{}é</t>", "x".repeat(TEXT_LIMIT - 1));
        assert!(
            extract("b.docx", archive("word/document.xml", &xml))
                .await
                .is_err()
        );
        let xml = format!("<t>small</t><!--{}-->", " ".repeat(XML_LIMIT));
        assert!(
            extract("c.docx", archive("word/document.xml", &xml))
                .await
                .is_err()
        );
    }
}
