// SPDX-License-Identifier: AGPL-3.0-only

//! `galt publish` as a streamer starts it, with nothing else but a place where nothing else runs.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};

const ALONE: [&str; 5] = [
    "publish",
    "--no-relay",
    "--bind=127.0.0.1:0",
    "--rtmp=127.0.0.1:0",
    "--seconds=0",
];

/// What it says to people, and what to programs.
fn publish(home: &Path, more: &[&str]) -> anyhow::Result<(String, Vec<String>)> {
    let mut galt = Command::new(env!("CARGO_BIN_EXE_galt"));
    galt.args(ALONE).args(more).env_clear().env("HOME", home);
    let mut process = galt.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
    let (mut text, out) = (String::new(), process.stdout.take());
    process.stderr.take().unwrap().read_to_string(&mut text)?;
    let links = BufReader::new(out.unwrap())
        .lines()
        .collect::<Result<_, _>>()?;
    process.wait()?;
    Ok((text, links))
}

fn after<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    text.split_once(name)?.1.split_whitespace().next()
}

#[test]
fn a_streamer_enters_the_key_once_and_hears_what_does_not_fit() -> anyhow::Result<()> {
    let home = std::env::temp_dir().join(format!("galt-first-run-{}", std::process::id()));
    std::fs::create_dir(&home)?;
    let (first, links) = publish(&home, &[])?;
    let key = after(&first, "Stream Key:").expect("OBS needs one");
    assert!(
        matches!(&links[..], [link] if link.starts_with("galt:")),
        "{links:?}"
    );
    let (second, _) = publish(&home, &[])?;
    assert_eq!(after(&second, "Stream Key:"), Some(key));
    let (other, _) = publish(&home, &["--new-channel"])?;
    assert_ne!(after(&other, "Stream Key:"), Some(key));
    for more in ["--upload-kbit=4000", "--bitrate=12000000"] {
        let (refused, links) = publish(&home, &[more])?;
        assert!(
            refused.contains("too small for this stream") && links.is_empty(),
            "{refused}"
        );
    }
    std::fs::remove_dir_all(&home)?;
    Ok(())
}

/// Such a link would never work, not even once the server is back.
#[test]
fn no_link_goes_out_while_the_server_is_down() -> anyhow::Result<()> {
    let mut galt = Command::new(env!("CARGO_BIN_EXE_galt"));
    galt.args(["publish", "--test-signal", "--new-channel"]);
    // Nobody answers there: the name leads nowhere by definition.
    galt.args(["--bind=127.0.0.1:0", "--server=server.invalid"]);
    let mut process = galt.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
    let mut says = BufReader::new(process.stderr.take().unwrap()).lines();
    let waits = says.find(|line| line.as_ref().is_ok_and(|line| line.contains("No answer from server.invalid")));
    std::thread::sleep(std::time::Duration::from_secs(2));
    process.kill()?;
    let mut links = String::new();
    process.stdout.take().unwrap().read_to_string(&mut links)?;
    process.wait()?;
    assert!(waits.is_some() && links.is_empty(), "{links}");
    Ok(())
}

#[test]
fn a_link_need_not_be_part_of_a_command() -> anyhow::Result<()> {
    let mut galt = Command::new(env!("CARGO_BIN_EXE_galt"));
    let galt = galt
        .arg("watch")
        .stdin(Stdio::piped())
        .stderr(Stdio::piped());
    let mut process = galt.spawn()?;
    process
        .stdin
        .take()
        .unwrap()
        .write_all(b"'; echo oh no\n")?;
    let ended = process.wait_with_output()?;
    let text = String::from_utf8(ended.stderr)?;
    assert!(!ended.status.success());
    assert_eq!(text.matches("Paste the link").count(), 2, "{text}");
    assert!(!text.contains("oh no"), "{text}");
    Ok(())
}
