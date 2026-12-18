//! Build a publisher index from trusted local data. For a batch, concatenate
//! the files in v1 order including padding, or supply this stream on stdin.
//! Pass a second output path for SKI2 with separately fetchable pages.
//! Transport the printed SHA-256 over the application's authenticated channel.
use seikai_stream::{build_index, build_paged_index, Metadata, MAX_INFO};
use std::{
    env,
    fs::{self, File},
    io::{self, BufReader, BufWriter, Read, Write},
    path::Path,
    process::ExitCode,
};

// Write only new files. On an input mismatch or failed write, discard the
// incomplete artifacts created by this invocation.
struct Output<'a> {
    path: &'a Path,
    file: File,
    complete: bool,
}

impl<'a> Output<'a> {
    fn create(path: &'a Path) -> io::Result<Self> {
        Ok(Self {
            path,
            file: File::create_new(path)?,
            complete: false,
        })
    }
}

impl Drop for Output<'_> {
    fn drop(&mut self) {
        if !self.complete {
            let _ = fs::remove_file(self.path);
        }
    }
}

fn run() -> io::Result<()> {
    let args: Vec<_> = env::args_os().collect();
    if !(4..=5).contains(&args.len()) {
        return Err(io::Error::other(
            "usage: seikai-index INPUT.torrent PAYLOAD|- OUTPUT.ski [OUTPUT.pages]",
        ));
    }
    let mut torrent = Vec::new();
    File::open(&args[1])?
        .take(2 * MAX_INFO as u64 + 1)
        .read_to_end(&mut torrent)?;
    let meta = Metadata::from_torrent(&torrent)?;
    let source: Box<dyn Read> = if args[2] == "-" {
        Box::new(io::stdin().lock())
    } else {
        Box::new(BufReader::new(File::open(&args[2])?))
    };
    let mut root = Output::create(Path::new(&args[3]))?;
    let mut pages = args
        .get(4)
        .map(|p| Output::create(Path::new(p)))
        .transpose()?;
    let (index, pin) = if let Some(out) = pages.as_mut() {
        let mut writer = BufWriter::new(&out.file);
        let built = build_paged_index(&meta, source, &mut writer)?;
        writer.flush()?;
        out.file.sync_all()?;
        built
    } else {
        build_index(&meta, source)?
    };
    root.file.write_all(&index)?;
    root.file.sync_all()?;
    root.complete = true;
    if let Some(out) = pages.as_mut() {
        out.complete = true;
    }
    for byte in pin {
        print!("{byte:02x}");
    }
    println!();
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("seikai-index: {e}");
            ExitCode::FAILURE
        }
    }
}
