//! Foreground driver for a single small Linux guest. No scheduler, service,
//! sockets, network, or preinstalled Rust toolchain on the guest.
#![forbid(unsafe_code)]
use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const CHECKS: &[(&str, &str, &str)] = &[
    ("pages", "alder", "page::tests::seeded_pages"),
    ("redo", "alder", "redo::tests::seeded_redo"),
    (
        "restarts",
        "alder",
        "storage::tests::campaign::seeded_restarts",
    ),
    ("transactions", "model", "seeded_transactions"),
    ("records", "records", "seeded_records"),
    (
        "faults",
        "alder",
        "public_faults::mixed_histories_survive_crashes_and_failures",
    ),
    (
        "beside",
        "alder",
        "overlapped::stress::everything_beside_overlapped_checkpoints",
    ),
    (
        "teams",
        "alder",
        "commit::teams::cooperative_publication_and_splitting_recover_exact_prefixes",
    ),
    ("kills", "process", "interrupt_once"),
    ("ledger", "soak", "mixed_lifecycle_soak"),
];

const CASE_LIMIT: Duration = Duration::from_secs(300);
const DISK_GAP: Duration = Duration::from_secs(600);
const USAGE: &str =
    "usage: ./run smoke [SEED] | start HOURS SEED [DISK_SEED] | resume HOURS | replay CHECK SEED";

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

// Always drain the child, even if the failure printed an enormous model.
// Keep the tail with the failing assertion and the final test count.
fn tail(mut pipe: io::PipeReader) -> io::Result<Vec<u8>> {
    const LIMIT: usize = 128 << 10;
    let mut out = Vec::new();
    let mut buf = [0; 8192];
    loop {
        let n = pipe.read(&mut buf)?;
        if n == 0 {
            return Ok(out);
        }
        if out.len() + n > LIMIT {
            out.drain(..out.len() + n - LIMIT);
        }
        out.extend_from_slice(&buf[..n]);
    }
}

fn run(check: &str, seed: u64, work: &Path) -> io::Result<String> {
    let &(_, bin, test) = CHECKS
        .iter()
        .find(|c| c.0 == check)
        .ok_or_else(|| invalid("unknown check, see README.md"))?;
    let (reader, out) = io::pipe()?;
    let mut child = Command::new(env::current_dir()?.join("bin").join(bin))
        .current_dir(work)
        .env_clear()
        .env("ALDER_TEST_DIR", work)
        .env("ALDER_SEED", seed.to_string())
        .env("ALDER_PROCESS_SEED", seed.to_string())
        .env("ALDER_SOAK_SEED", seed.to_string())
        .env("ALDER_SOAK_WORKERS", "2")
        .env("ALDER_SOAK_ROUNDS", "3")
        .env("ALDER_SOAK_OPS", "24")
        .env("ALDER_SOAK_PACE_US", "100000")
        .env("ALDER_SOAK_DURABLE_PCT", "10")
        .args([
            "--exact",
            test,
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .stdin(Stdio::null())
        .stdout(out.try_clone()?)
        .stderr(out)
        .spawn()?;
    let drain = thread::spawn(move || tail(reader));
    let start = Instant::now();
    let status = loop {
        if let Some(s) = child.try_wait()? {
            break Some(s);
        }
        if start.elapsed() >= CASE_LIMIT {
            let _ = child.kill();
            child.wait()?;
            break None;
        }
        thread::sleep(Duration::from_millis(25));
    };
    let log = drain
        .join()
        .map_err(|_| io::Error::other("failed to capture output"))??;
    let text = String::from_utf8_lossy(&log);
    // libtest exits successfully even when the requested test does not exist.
    let passed = text
        .lines()
        .any(|line| line.starts_with("test result: ok. 1 passed; 0 failed; 0 ignored;"));
    if !passed || !status.is_some_and(|s| s.success()) {
        let reason = status.map_or("timeout".into(), |s| s.to_string());
        return Err(io::Error::other(format!("{reason}\n{text}")));
    }
    Ok(format!(
        "{check} seed {seed} passed in {:.2}s",
        start.elapsed().as_secs_f64()
    ))
}

fn number(s: &str) -> io::Result<u64> {
    s.parse().map_err(|_| invalid(USAGE))
}

fn deadline(s: &str) -> io::Result<Instant> {
    let minutes = if let Some(n) = s.strip_suffix('m') {
        number(n)?
    } else {
        number(s)?.saturating_mul(60)
    };
    if !(1..=60 * 24 * 366).contains(&minutes) {
        return Err(invalid("choose a duration from 1m to 8784 hours"));
    }
    Ok(Instant::now() + Duration::from_secs(minutes * 60))
}

#[derive(Clone, Copy)]
struct State {
    seed: u64,
    cycles: u64,
    disk: u64,
}

// A killed runner must never leave a half-written checkpoint in place of
// the last completed cycle. Keep the temporary file beside the destination
// so the rename is atomic. A stale temporary file can always be overwritten.
fn replace(work: &Path, name: &str, data: &str) -> io::Result<()> {
    let tmp = work.join(format!("{name}.new"));
    let mut file = File::create(&tmp)?;
    file.write_all(data.as_bytes())?;
    file.sync_all()?;
    fs::rename(tmp, work.join(name))?;
    File::open(work)?.sync_all()
}

impl State {
    fn load(work: &Path, revision: &str) -> io::Result<Self> {
        let state = fs::read_to_string(work.join("next"))?;
        match state.split_whitespace().collect::<Vec<_>>().as_slice() {
            [_, _, _, saved] if *saved != revision => {
                Err(invalid("resume with the original kit revision"))
            }
            [seed, cycles, disk, _] => Ok(Self {
                seed: number(seed)?,
                cycles: number(cycles)?,
                disk: number(disk)?,
            }),
            _ => Err(invalid("malformed progress file")),
        }
    }

    fn save(self, work: &Path, revision: &str) -> io::Result<()> {
        replace(
            work,
            "next",
            &format!("{} {} {} {revision}\n", self.seed, self.cycles, self.disk),
        )
    }
}

fn main() -> io::Result<()> {
    let _lock = File::open(".")?;
    _lock
        .try_lock()
        .map_err(|_| io::Error::other("use one local copy per run"))?;
    let args: Vec<_> = env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let rev = fs::read_to_string("revision")?;
    let revision = rev.trim();
    let mut work = env::current_dir()?.join("work");
    let (until, only, mut state) = match args.as_slice() {
        ["resume", duration] => (
            Some(deadline(duration)?),
            None,
            State::load(&work, revision)?,
        ),
        ["start", duration, seed] | ["start", duration, seed, _] => {
            let until = deadline(duration)?;
            let state = State {
                seed: number(seed)?,
                cycles: 0,
                disk: number(args.get(3).unwrap_or(seed))?,
            };
            if work.try_exists()? {
                return Err(invalid(
                    "existing run, use ./run resume HOURS or a fresh copy",
                ));
            }
            (Some(until), None, state)
        }
        ["smoke"] | ["smoke", _] | ["replay", _, _] => {
            let seed = if args.len() == 1 {
                4161216
            } else {
                number(args[args.len() - 1])?
            };
            let only = (args[0] == "replay").then(|| args[1]);
            if only.is_some_and(|name| !CHECKS.iter().any(|c| c.0 == name)) {
                return Err(invalid("unknown check, see README.md"));
            }
            work.set_file_name("trial");
            (
                None,
                only,
                State {
                    seed,
                    cycles: 0,
                    disk: seed,
                },
            )
        }
        _ => return Err(invalid(USAGE)),
    };
    if work.join("FAILED").try_exists()? {
        return Err(invalid(
            "preserve the failed directory and use a fresh copy",
        ));
    }
    fs::create_dir_all(&work)?;
    File::open(".")?.sync_all()?;
    if until.is_some() {
        state.save(&work, revision)?;
    }
    let mut disk_at = Instant::now();
    let mut report_at = Instant::now();
    println!(
        "Alder {revision} at model seed {} and disk seed {}. Scratch {}",
        state.seed,
        state.disk,
        work.display()
    );
    'campaign: loop {
        let disk = Instant::now() >= disk_at;
        for &(check, _, _) in CHECKS {
            let periodic = matches!(check, "teams" | "kills" | "ledger");
            if only.is_some_and(|selected| check != selected) || periodic && !disk {
                continue;
            }
            let seed = if periodic { state.disk } else { state.seed };
            let start = Instant::now();
            if until.is_some_and(|end| start >= end) {
                break 'campaign;
            }
            match run(check, seed, &work) {
                Ok(info) if until.is_none() => println!("{info}"),
                Ok(_) => (),
                Err(e) => {
                    let msg = format!("Reproduce with ./run replay {check} {seed}");
                    replace(&work, "FAILED", &format!("{msg}\n{e}\n"))?;
                    return Err(io::Error::other(format!(
                        "{msg}. See {}/FAILED",
                        work.display()
                    )));
                }
            }
            if let Some(end) = until {
                // Pace wall time, including waits within the child. The
                // guest's CPU quota is independent of this duty cycle.
                thread::sleep(
                    (start.elapsed() * 9).min(end.saturating_duration_since(Instant::now())),
                );
            }
        }
        if until.is_none() {
            break;
        }
        if disk {
            disk_at = Instant::now() + DISK_GAP;
            state.disk = state.disk.wrapping_add(1);
        }
        state.seed = state.seed.wrapping_add(1);
        state.cycles = state.cycles.saturating_add(1);
        state.save(&work, revision)?;
        if Instant::now() >= report_at {
            println!("{} complete cycles. Next seed {}", state.cycles, state.seed);
            report_at = Instant::now() + Duration::from_secs(900);
        }
    }
    if until.is_some() {
        println!(
            "Stopped at a test boundary. {} complete cycles. Next seed {}",
            state.cycles, state.seed
        );
    }
    Ok(())
}
