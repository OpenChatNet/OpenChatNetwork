//! The exported recovery-phrase file (V1.1-A §6.3): UTF-8 plain text,
//! owner-only, written beside the target as a temp file and renamed.
//! Error values are code-like reasons only: never the phrase.

use std::fs;
use std::io::{self, Write};
use std::path::Path;

/// Fixed bilingual header from spec §6.3, three lines, each newline-ended.
const HEADER: &str = include_str!("recovery_phrase_header.txt");

pub fn render(phrase: &str) -> Result<String, &'static str> {
    let words: Vec<&str> = phrase.split_whitespace().collect();
    if words.len() != 24 {
        return Err("not_24_words");
    }
    let mut out = String::from(HEADER);
    out.push('\n');
    for (index, word) in words.iter().enumerate() {
        out.push_str(&format!("{:2}  {}\n", index + 1, word));
    }
    out.push('\n');
    out.push_str(&words.join(" "));
    out.push('\n');
    Ok(out)
}

pub fn write(target: &Path, phrase: &str) -> Result<(), &'static str> {
    let text = render(phrase)?;
    let mut tmp = target.to_path_buf();
    let name = target
        .file_name()
        .ok_or("no_file_name")?
        .to_string_lossy()
        .into_owned();
    tmp.set_file_name(format!(".{name}.ocn-tmp"));

    if let Err(err) = write_new_private(&tmp, text.as_bytes()) {
        // A temp file this call did not create is somebody else's: leave it.
        if err.kind() != io::ErrorKind::AlreadyExists {
            let _ = fs::remove_file(&tmp);
        }
        return Err(reason(err));
    }
    if let Err(err) = fs::rename(&tmp, target) {
        let _ = fs::remove_file(&tmp);
        return Err(reason(err));
    }
    Ok(())
}

fn reason(err: io::Error) -> &'static str {
    match err.kind() {
        io::ErrorKind::NotFound => "directory_missing",
        io::ErrorKind::PermissionDenied => "permission_denied",
        io::ErrorKind::AlreadyExists => "stale_temp_file",
        _ => "io_error",
    }
}

/// `create_new` so a symlink or leftover at the temp path is never
/// followed or truncated; mode is fixed at creation, not fixed up after.
#[cfg(unix)]
fn write_new_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    // Flush before the rename so a power loss cannot leave the exported
    // file empty while the export was reported as done.
    file.sync_all()
}

#[cfg(not(unix))]
fn write_new_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = fs::OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Standard BIP-39 24-word test vector; public, not a secret.
    const PHRASE: &str = "abandon abandon abandon abandon abandon abandon abandon \
                          abandon abandon abandon abandon abandon abandon abandon \
                          abandon abandon abandon abandon abandon abandon abandon \
                          abandon abandon art";

    #[test]
    fn render_lists_24_numbered_words_then_the_plain_phrase() {
        let text = render(PHRASE).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 30, "3 header lines, a blank, 24 words, a blank, the phrase");
        assert!(lines[0].ends_with("Recovery Phrase"), "{}", lines[0]);
        assert!(lines[2].starts_with("Anyone with this file"), "{}", lines[2]);
        assert_eq!(lines[3], "");
        assert_eq!(lines[4], " 1  abandon");
        assert_eq!(lines[27], "24  art");
        assert_eq!(lines[28], "");
        assert_eq!(lines[29], PHRASE);
        assert_eq!(render("abandon art").unwrap_err(), "not_24_words");
    }

    #[test]
    fn write_creates_an_owner_only_file_and_replaces_an_existing_one() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("ocn-recovery-phrase.txt");
        write(&target, PHRASE).unwrap();

        assert_eq!(fs::read_to_string(&target).unwrap(), render(PHRASE).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "owner read/write only (§6.3)");
        }
        // The save dialog owns overwrite confirmation; a second export
        // replaces the file instead of failing.
        write(&target, PHRASE).unwrap();
        let names = entries(&dir);
        assert_eq!(names, vec!["ocn-recovery-phrase.txt"], "no temp file left");
    }

    #[test]
    fn write_failure_leaves_no_file_behind() {
        let dir = tempfile::tempdir().unwrap();

        // The target is a directory: the temp file is written, the rename
        // fails, and the temp file is removed again.
        let blocked = dir.path().join("phrase.txt");
        fs::create_dir(&blocked).unwrap();
        assert!(write(&blocked, PHRASE).is_err());

        // A missing parent directory: nothing is created.
        assert_eq!(
            write(&dir.path().join("nope").join("phrase.txt"), PHRASE).unwrap_err(),
            "directory_missing"
        );

        // A leftover temp file is reported and left alone, never overwritten.
        let target = dir.path().join("target.txt");
        fs::write(dir.path().join(".target.txt.ocn-tmp"), "stale").unwrap();
        assert_eq!(write(&target, PHRASE).unwrap_err(), "stale_temp_file");
        assert!(!target.exists());

        let mut names = entries(&dir);
        names.sort();
        assert_eq!(names, vec![".target.txt.ocn-tmp", "phrase.txt"]);
    }

    fn entries(dir: &tempfile::TempDir) -> Vec<String> {
        let mut names: Vec<String> = dir
            .path()
            .read_dir()
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }
}
