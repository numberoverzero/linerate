mod options;

fn main() -> std::io::Result<()> {
    if let Some(opts) = options::parse()? {
        linerate::serve(&opts.log, &opts.listen, opts.window_mib, opts.replay_slots)?;
    }
    Ok(())
}
