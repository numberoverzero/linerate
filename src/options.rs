use std::{collections::HashMap, io, path::PathBuf};

pub struct Options {
    pub log: PathBuf,
    pub listen: String,
    pub window_mib: usize,
    pub replay_slots: usize,
}

fn help() {
    println!(
        "All four options are required.
Try this command locally.

linerate --log data --listen 127.0.0.1:7410 --window-mib 32 --replay-slots 16

--log           Dedicated directory for {} MiB segments
--listen        TCP address or unix:PATH (Unix only)
--window-mib    Shared live window in MiB
--replay-slots  Maximum concurrent historical readers and disk seeks

Use positive integers for sizes and counts. MiB = 1,048,576 bytes.",
        linerate::SEGMENT_BYTES >> 20
    );
}

pub fn parse() -> io::Result<Option<Options>> {
    const FLAGS: [&str; 4] = ["--log", "--listen", "--window-mib", "--replay-slots"];
    let mut options = HashMap::new();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        if matches!(flag.as_str(), "-h" | "--help") {
            help();
            return Ok(None);
        }
        if !FLAGS.contains(&flag.as_str()) {
            return Err(io::Error::other(format!(
                "unknown option {flag}, see --help"
            )));
        }
        if options.contains_key(&flag) {
            return Err(io::Error::other(format!("duplicate option {flag}")));
        }
        let value = args
            .next()
            .filter(|s| !s.is_empty() && !s.starts_with("--") && s != "-h")
            .ok_or_else(|| io::Error::other(format!("missing value for {flag}")))?;
        options.insert(flag, value);
    }
    let missing: Vec<_> = FLAGS
        .into_iter()
        .filter(|&name| !options.contains_key(name))
        .collect();
    if !missing.is_empty() {
        return Err(io::Error::other(format!(
            "missing {}. See --help for suggested values",
            missing.join(", ")
        )));
    }

    let positive = |flag: &str| {
        options[flag]
            .parse::<usize>()
            .ok()
            .filter(|&n| n > 0)
            .ok_or_else(|| io::Error::other(format!("invalid {flag}, expected a positive integer")))
    };
    Ok(Some(Options {
        log: PathBuf::from(&options["--log"]),
        listen: options["--listen"].clone(),
        window_mib: positive("--window-mib")?,
        replay_slots: positive("--replay-slots")?,
    }))
}
