//! YouTube tracks: `yt-dlp` finds them and their audio URL, `ffmpeg` decodes the
//! stream to PCM, and `StreamSource` hands it to `rodio`.
//!
//! Everything slow runs on a worker thread. The audio thread never waits: while
//! nothing has arrived yet, `StreamSource` plays silence that doesn't count as
//! playback time.

use rodio::{ChannelCount, Sample, SampleRate, Source};
use serde_json::Value;
use std::{
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
    process::{Child, ChildStdout, Command, ExitStatus, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{sync_channel, Receiver, SyncSender, TryRecvError, TrySendError},
        Arc, Mutex, MutexGuard, PoisonError,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

const WATCH: &str = "https://www.youtube.com/watch?v=";
const RESULTS: usize = 15;
const RATE: u32 = 48_000;
const CHANNELS: u16 = 2;
/// 0.1 s of audio per chunk, 20 s buffered: enough to ride out a fresh URL lookup.
const CHUNK_FRAMES: usize = RATE as usize / 10;
const BUFFERED_CHUNKS: usize = 200;
/// Skipping or seeking quickly only starts programs for the last request.
const DEBOUNCE: Duration = Duration::from_millis(200);
/// A stream ending further than this from the track's end was cut off.
const END_SLACK: Duration = Duration::from_secs(5);
/// Fresh URLs tried in a row before giving up (they expire, and get refused partway).
const MAX_RETRIES: u32 = 2;

// ───── track identity ─────

/// A YouTube track is stored everywhere as its watch URL, in place of a file path.
pub fn track_path(id: &str) -> Option<PathBuf> {
    let valid = id.len() == 11
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    valid.then(|| PathBuf::from(format!("{WATCH}{id}")))
}

/// The video id of a path made by [`track_path`]; `None` for a file.
pub fn track_id(path: &Path) -> Option<&str> {
    path.to_str()?.strip_prefix(WATCH)
}

/// One line of printable text: titles go to the terminal and the config file.
pub fn clean(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .trim()
        .to_string()
}

// ───── external programs ─────

/// Command line prefixes of the two programs (tests swap in shell snippets).
#[derive(Clone)]
struct Tools {
    yt_dlp: Vec<String>,
    ffmpeg: Vec<String>,
}

impl Default for Tools {
    fn default() -> Self {
        Self {
            yt_dlp: vec!["yt-dlp".into()],
            ffmpeg: vec!["ffmpeg".into()],
        }
    }
}

fn command(prefix: &[String]) -> Command {
    let mut c = Command::new(&prefix[0]);
    c.args(&prefix[1..]);
    c
}

/// The program a worker is waiting on, so that whoever drops the job can end it.
#[derive(Default)]
struct Job {
    cancelled: bool,
    child: Option<Child>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Start `cmd`. Its stderr is collected on the side so it can never fill up and block.
fn spawn(job: &Mutex<Job>, cmd: &mut Command) -> Result<(ChildStdout, JoinHandle<String>), String> {
    let mut job = lock(job);
    if job.cancelled {
        return Err("cancelled".into());
    }
    let name = cmd.get_program().to_string_lossy().into_owned();
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| match e.kind() {
            ErrorKind::NotFound => format!("{name} is not installed"),
            _ => format!("{name}: {e}"),
        })?;
    let stdout = child.stdout.take().ok_or("no stdout")?;
    let mut stderr = child.stderr.take().ok_or("no stderr")?;
    job.child = Some(child);
    let said = thread::spawn(move || {
        let mut bytes = vec![];
        let _ = stderr.read_to_end(&mut bytes);
        let text = String::from_utf8_lossy(&bytes);
        let last = text.lines().rev().find(|l| !l.trim().is_empty());
        clean(last.unwrap_or("").trim_start_matches("ERROR: "))
    });
    Ok((stdout, said))
}

/// Collect the program started by [`spawn`], once its output has ended.
fn finish(job: &Mutex<Job>, said: JoinHandle<String>) -> Result<(), String> {
    // Taken out first: waiting under the lock would hold up whoever drops the stream.
    let child = lock(job).child.take();
    let status: Option<ExitStatus> = child.and_then(|mut c| c.wait().ok());
    let said = said.join().unwrap_or_default();
    match status {
        Some(s) if s.success() => Ok(()),
        _ if said.is_empty() => Err("stream interrupted".into()),
        _ => Err(said),
    }
}

/// Run `yt-dlp` and parse the JSON object on each line it prints.
fn ask_yt_dlp(job: &Mutex<Job>, tools: &Tools, args: &[&str]) -> Result<Vec<Value>, String> {
    let mut cmd = command(&tools.yt_dlp);
    cmd.args(["--no-warnings", "--no-playlist", "--socket-timeout", "15"])
        .args(args);
    let (mut stdout, said) = spawn(job, &mut cmd)?;
    let mut bytes = vec![];
    let read = stdout.read_to_end(&mut bytes);
    finish(job, said)?;
    read.map_err(|e| e.to_string())?;
    Ok(bytes
        .split(|&b| b == b'\n')
        .filter_map(|line| serde_json::from_slice(line).ok())
        .collect())
}

fn duration_of(v: &Value) -> Option<Duration> {
    let secs = v["duration"].as_f64().filter(|&s| s > 0.0)?;
    Duration::try_from_secs_f64(secs).ok()
}

// ───── search ─────

#[derive(Clone, Debug, PartialEq)]
pub struct Found {
    pub path: PathBuf,
    pub title: String,
    /// `None` for a live stream.
    pub duration: Option<Duration>,
}

pub type Answer = Result<Vec<Found>, String>;

/// Search YouTube in the background; the answer arrives on the receiver.
pub fn search(query: &str) -> Receiver<Answer> {
    search_with(Tools::default(), query)
}

fn search_with(tools: Tools, query: &str) -> Receiver<Answer> {
    let (tx, rx) = sync_channel(1);
    let target = format!("ytsearch{RESULTS}:{query}");
    thread::spawn(move || {
        let args = ["--flat-playlist", "-j", "--", &target];
        let rows = ask_yt_dlp(&Mutex::default(), &tools, &args);
        let _ = tx.send(rows.map(|rows| rows.iter().filter_map(found).collect()));
    });
    rx
}

fn found(v: &Value) -> Option<Found> {
    Some(Found {
        path: track_path(v["id"].as_str()?)?,
        title: clean(v["title"].as_str()?),
        duration: duration_of(v),
    })
}

// ───── playback ─────

/// What `yt-dlp` says is needed to read a video's audio.
#[derive(Clone, Debug, PartialEq)]
struct Media {
    url: String,
    user_agent: Option<String>,
    total: Option<Duration>,
    live: bool,
}

fn media(v: &Value) -> Option<Media> {
    let url = v["url"].as_str().filter(|u| u.starts_with("https://"))?;
    Some(Media {
        url: url.to_owned(),
        user_agent: v["http_headers"]["User-Agent"].as_str().map(clean),
        total: duration_of(v),
        live: v["is_live"] == true,
    })
}

/// What the worker, the audio thread and the UI share about one stream.
#[derive(Default)]
struct Shared {
    job: Mutex<Job>,
    media: Mutex<Option<Media>>,
    error: Mutex<Option<String>>,
    /// Where in the track this stream started.
    base: Mutex<Duration>,
    played_frames: AtomicU64,
    /// Audio has been handed out and is keeping up.
    flowing: AtomicBool,
}

impl Shared {
    fn cancelled(&self) -> bool {
        lock(&self.job).cancelled
    }
}

/// Handle on a playing stream. Dropping it ends the download.
pub struct Stream {
    shared: Arc<Shared>,
    path: PathBuf,
    tools: Tools,
}

impl Stream {
    /// Start streaming `path` (see [`track_path`]) from `at`.
    pub fn open(path: &Path, at: Duration) -> (Self, StreamSource) {
        Self::start(path.to_path_buf(), at, None, Tools::default())
    }

    /// The same track from `to`, without looking its URL up again.
    pub fn reopen(&self, to: Duration) -> (Self, StreamSource) {
        let media = lock(&self.shared.media).clone();
        Self::start(self.path.clone(), to, media, self.tools.clone())
    }

    fn start(
        path: PathBuf,
        at: Duration,
        media: Option<Media>,
        tools: Tools,
    ) -> (Self, StreamSource) {
        let shared = Arc::new(Shared {
            media: Mutex::new(media),
            base: Mutex::new(at),
            ..Shared::default()
        });
        let (tx, rx) = sync_channel(BUFFERED_CHUNKS);
        let worker = (shared.clone(), path.clone(), tools.clone());
        thread::spawn(move || {
            let (shared, path, tools) = worker;
            thread::sleep(DEBOUNCE);
            // `tx` goes last: once the source sees the end, the error is there to read.
            if let Err(e) = pump(&shared, &tools, &path, &tx) {
                *lock(&shared.error) = Some(e);
            }
        });
        let source = StreamSource {
            shared: shared.clone(),
            rx,
            chunk: vec![].into_iter(),
        };
        let stream = Self {
            shared,
            path,
            tools,
        };
        (stream, source)
    }

    pub fn position(&self) -> Duration {
        let frames = self.shared.played_frames.load(Ordering::Relaxed);
        *lock(&self.shared.base) + frames_time(frames)
    }

    /// Track length, once known (never for a live stream).
    pub fn total(&self) -> Option<Duration> {
        lock(&self.shared.media).as_ref()?.total
    }

    pub fn is_live(&self) -> bool {
        lock(&self.shared.media).as_ref().is_some_and(|m| m.live)
    }

    pub fn is_loading(&self) -> bool {
        !self.shared.flowing.load(Ordering::Relaxed)
    }

    pub fn error(&self) -> Option<String> {
        lock(&self.shared.error).clone()
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let mut job = lock(&self.shared.job);
        job.cancelled = true;
        if let Some(child) = job.child.as_mut() {
            let _ = child.kill();
        }
    }
}

fn frames_time(frames: u64) -> Duration {
    Duration::from_secs_f64(frames as f64 / f64::from(RATE))
}

/// Feed `tx` until the track ends, getting a fresh URL when the stream is cut off.
fn pump(
    shared: &Shared,
    tools: &Tools,
    path: &Path,
    tx: &SyncSender<Vec<f32>>,
) -> Result<(), String> {
    let mut at = *lock(&shared.base);
    let mut failures = 0;
    loop {
        let known = lock(&shared.media).clone();
        let media = match known {
            Some(m) => m,
            None => {
                let m = resolve(shared, tools, path)?;
                *lock(&shared.media) = Some(m.clone());
                m
            }
        };
        if media.live && !at.is_zero() {
            // A broadcast only plays from now on.
            at = Duration::ZERO;
            *lock(&shared.base) = at;
        }
        let (sent, result) = decode(shared, tools, &media, at, tx);
        if shared.cancelled() {
            return Ok(());
        }
        at += sent;
        let at_end = !sent.is_zero() && media.total.is_some_and(|t| at + END_SLACK >= t);
        if at_end || (result.is_ok() && (media.total.is_none() || sent.is_zero())) {
            return Ok(());
        }
        if sent > END_SLACK {
            failures = 0;
        }
        failures += 1;
        if failures > MAX_RETRIES {
            return Err(result.err().unwrap_or("stream interrupted".into()));
        }
        *lock(&shared.media) = None;
    }
}

fn resolve(shared: &Shared, tools: &Tools, path: &Path) -> Result<Media, String> {
    let url = path.to_string_lossy();
    // Live streams often have no audio-only format: take a small picture along.
    let format = "bestaudio/best[height<=480]/best";
    let rows = ask_yt_dlp(&shared.job, tools, &["-f", format, "-j", "--", &url])?;
    rows.iter()
        .find_map(media)
        .ok_or_else(|| "no audio stream".into())
}

/// Decode `media` from `at` into `tx`. Returns how much was sent, and how it ended.
fn decode(
    shared: &Shared,
    tools: &Tools,
    media: &Media,
    at: Duration,
    tx: &SyncSender<Vec<f32>>,
) -> (Duration, Result<(), String>) {
    let mut cmd = command(&tools.ffmpeg);
    cmd.args(["-nostdin", "-v", "error"]);
    cmd.args(["-reconnect", "1", "-reconnect_streamed", "1"]);
    cmd.args(["-reconnect_delay_max", "5", "-rw_timeout", "15000000"]);
    if let Some(ua) = &media.user_agent {
        cmd.args(["-user_agent", ua]);
    }
    if !at.is_zero() {
        cmd.args(["-ss", &format!("{:.3}", at.as_secs_f64())]);
    }
    cmd.args(["-i", &media.url, "-vn", "-f", "f32le"]);
    cmd.args(["-ac", &CHANNELS.to_string(), "-ar", &RATE.to_string()]);
    cmd.arg("pipe:1");

    let (mut stdout, said) = match spawn(&shared.job, &mut cmd) {
        Ok(started) => started,
        Err(e) => return (Duration::ZERO, Err(e)),
    };
    let frame_bytes = usize::from(CHANNELS) * size_of::<f32>();
    let mut frames = 0u64;
    loop {
        let mut bytes = Vec::with_capacity(CHUNK_FRAMES * frame_bytes);
        let limit = (CHUNK_FRAMES * frame_bytes) as u64;
        let read = stdout.by_ref().take(limit).read_to_end(&mut bytes);
        bytes.truncate(bytes.len() / frame_bytes * frame_bytes);
        if read.is_err() || bytes.is_empty() {
            break;
        }
        frames += (bytes.len() / frame_bytes) as u64;
        let samples = bytes
            .as_chunks()
            .0
            .iter()
            .map(|b| f32::from_le_bytes(*b))
            .collect();
        if !send(shared, tx, samples) {
            break;
        }
    }
    drop(stdout);
    (frames_time(frames), finish(&shared.job, said))
}

/// Hand `samples` over, waiting for room. False once nobody wants them any more.
fn send(shared: &Shared, tx: &SyncSender<Vec<f32>>, mut samples: Vec<f32>) -> bool {
    loop {
        match tx.try_send(samples) {
            Ok(()) => return true,
            Err(TrySendError::Disconnected(_)) => {
                lock(&shared.job).cancelled = true;
                return false;
            }
            Err(TrySendError::Full(back)) if !shared.cancelled() => samples = back,
            Err(TrySendError::Full(_)) => return false,
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// The audio of a [`Stream`], for `rodio`.
pub struct StreamSource {
    shared: Arc<Shared>,
    rx: Receiver<Vec<f32>>,
    chunk: std::vec::IntoIter<f32>,
}

impl Iterator for StreamSource {
    type Item = Sample;

    fn next(&mut self) -> Option<Sample> {
        loop {
            if let Some(s) = self.chunk.next() {
                return Some(s);
            }
            let samples = match self.rx.try_recv() {
                Ok(samples) => {
                    let frames = samples.len() as u64 / u64::from(CHANNELS);
                    self.shared
                        .played_frames
                        .fetch_add(frames, Ordering::Relaxed);
                    self.shared.flowing.store(true, Ordering::Relaxed);
                    samples
                }
                Err(TryRecvError::Empty) => {
                    self.shared.flowing.store(false, Ordering::Relaxed);
                    vec![0.0; 256 * usize::from(CHANNELS)]
                }
                Err(TryRecvError::Disconnected) => return None,
            };
            self.chunk = samples.into_iter();
        }
    }
}

impl Source for StreamSource {
    fn current_span_len(&self) -> Option<usize> {
        None
    }
    fn channels(&self) -> ChannelCount {
        ChannelCount::new(CHANNELS).expect("non-zero")
    }
    fn sample_rate(&self) -> SampleRate {
        SampleRate::new(RATE).expect("non-zero")
    }
    fn total_duration(&self) -> Option<Duration> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    const ID: &str = "dQw4w9WgXcQ";

    #[test]
    fn only_real_video_ids_make_a_track_path() {
        let path = track_path(ID).unwrap();
        assert_eq!(track_id(&path), Some(ID));
        for bad in ["", "short", "dQw4w9WgXc\n", "dQw4w9WgXc|", "dQw4w9WgXcQQ"] {
            assert_eq!(track_path(bad), None, "{bad:?}");
        }
        assert_eq!(track_id(Path::new("/music/a.mp3")), None);
    }

    #[test]
    fn titles_cannot_carry_line_breaks_or_escapes() {
        assert_eq!(clean(" a\nfav=/x\u{1b}[31m\t"), "a fav=/x [31m");
    }

    #[test]
    fn a_stream_url_must_be_https() {
        assert!(media(&serde_json::json!({"url": "https://a/b"})).is_some());
        for bad in ["file:///etc/passwd", "-i", "concat:/a|/b"] {
            assert_eq!(media(&serde_json::json!({ "url": bad })), None);
        }
    }

    /// Stand-ins for the two programs, as shell snippets.
    #[cfg(unix)]
    fn tools(yt_dlp: &str, ffmpeg: &str) -> Tools {
        let sh = |s: &str| ["sh", "-c", s, "fake"].map(String::from).to_vec();
        Tools {
            yt_dlp: sh(yt_dlp),
            ffmpeg: sh(ffmpeg),
        }
    }

    #[cfg(unix)]
    fn open(tools: Tools, at: u64) -> (Stream, StreamSource) {
        let path = track_path(ID).unwrap();
        Stream::start(path, Duration::from_secs(at), None, tools)
    }

    /// Play to the end as the audio thread would, without the real-time pacing.
    #[cfg(unix)]
    fn drain(source: &mut StreamSource) {
        let start = Instant::now();
        while source.next().is_some() {
            if source.shared.flowing.load(Ordering::Relaxed) {
                continue;
            }
            assert!(start.elapsed() < Duration::from_secs(20), "never ended");
            thread::sleep(Duration::from_micros(50));
        }
    }

    #[cfg(unix)]
    const SONG: &str = r#"echo '{"url":"https://x/a","duration":30}'"#;
    /// 384000 bytes a second of f32 stereo at 48 kHz.
    #[cfg(unix)]
    const ALL_30_S: &str = "head -c 11520000 /dev/zero";

    #[cfg(unix)]
    #[test]
    fn search_keeps_valid_rows_only() {
        let rows = r#"printf '%s\n' '{"id":"dQw4w9WgXcQ","title":"A\nB","duration":212.0}'
            echo '{"id":"UCchannel","title":"not a video"}'
            echo 'noise'
            echo '{"id":"jfKfPfyJRdk","title":"Radio","duration":null}'"#;
        let got = search_with(tools(rows, ""), "q").recv().unwrap().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].title, "A B");
        assert_eq!(got[0].duration, Some(Duration::from_secs(212)));
        assert_eq!(got[1].duration, None);
    }

    #[cfg(unix)]
    #[test]
    fn search_reports_why_it_failed() {
        let t = tools("echo 'ERROR: no network' >&2; exit 1", "");
        assert_eq!(
            search_with(t, "q").recv().unwrap(),
            Err("no network".into())
        );
        let missing = Tools {
            yt_dlp: vec!["no-such-program-here".into()],
            ..Tools::default()
        };
        assert_eq!(
            search_with(missing, "q").recv().unwrap(),
            Err("no-such-program-here is not installed".into())
        );
    }

    #[cfg(unix)]
    #[test]
    fn silence_while_loading_is_not_playback_time() {
        let (stream, mut source) = open(tools(SONG, ALL_30_S), 0);
        assert_eq!(source.next(), Some(0.0));
        assert!(stream.is_loading());
        assert_eq!(stream.position(), Duration::ZERO);
        drain(&mut source);
        assert_eq!(stream.position(), Duration::from_secs(30));
        assert_eq!(stream.total(), Some(Duration::from_secs(30)));
        assert_eq!(stream.error(), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_stream_cut_off_goes_on_from_where_it_stopped() {
        // The first run gives 10 s and dies; the next is asked to start there.
        let cut = r#"case "$*" in
            *"-ss 10.000"*) head -c 7680000 /dev/zero ;;
            *-ss*) exit 9 ;;
            *) head -c 3840000 /dev/zero; exit 1 ;;
        esac"#;
        let (stream, mut source) = open(tools(SONG, cut), 0);
        drain(&mut source);
        assert_eq!(stream.error(), None);
        assert_eq!(stream.position(), Duration::from_secs(30));
    }

    #[cfg(unix)]
    #[test]
    fn a_stream_that_keeps_failing_gives_up_with_the_reason() {
        let t = tools(SONG, "echo '403 Forbidden' >&2; exit 1");
        let (stream, mut source) = open(t, 0);
        drain(&mut source);
        assert_eq!(stream.error(), Some("403 Forbidden".into()));
    }

    #[cfg(unix)]
    #[test]
    fn seeking_reuses_the_url_and_starts_there() {
        let (mut stream, mut source) = open(tools(SONG, ALL_30_S), 0);
        drain(&mut source);
        // A second look-up would now fail.
        stream.tools = tools(
            "exit 1",
            r#"case "$*" in *"-ss 25.000"*) head -c 1920000 /dev/zero;; *) exit 9;; esac"#,
        );
        let (stream, mut source) = stream.reopen(Duration::from_secs(25));
        assert_eq!(stream.position(), Duration::from_secs(25));
        drain(&mut source);
        assert_eq!(stream.error(), None);
        assert_eq!(stream.position(), Duration::from_secs(30));
    }

    #[cfg(unix)]
    #[test]
    fn a_live_stream_ignores_the_saved_position() {
        let live = r#"echo '{"url":"https://x/a.m3u8","duration":null,"is_live":true}'"#;
        let t = tools(
            live,
            r#"case "$*" in *-ss*) exit 9;; *) head -c 384000 /dev/zero;; esac"#,
        );
        let (stream, mut source) = open(t, 500);
        drain(&mut source);
        assert!(stream.is_live());
        assert_eq!(stream.error(), None);
        assert_eq!(stream.position(), Duration::from_secs(1));
    }

    #[cfg(unix)]
    #[test]
    fn dropping_the_stream_ends_its_program() {
        let (stream, mut source) = open(tools(SONG, "exec cat /dev/zero"), 0);
        let start = Instant::now();
        while stream.is_loading() {
            assert!(start.elapsed() < Duration::from_secs(10));
            source.next();
            thread::sleep(Duration::from_micros(50));
        }
        let shared = stream.shared.clone();
        let pid = lock(&shared.job).child.as_ref().unwrap().id();
        drop(stream);
        while Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
        {
            assert!(start.elapsed() < Duration::from_secs(10), "still running");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The real thing. Needs the network, `yt-dlp` and `ffmpeg`:
    /// `cargo test -- --ignored real_youtube`
    #[test]
    #[ignore = "needs the network, yt-dlp and ffmpeg"]
    fn real_youtube_search_play_and_seek() {
        let hear = |stream: &Stream, source: &mut StreamSource, from: Duration| {
            let start = Instant::now();
            let mut loud = 0;
            while stream.position() < from + Duration::from_secs(3) {
                assert!(start.elapsed() < Duration::from_secs(40), "too slow");
                match source.next() {
                    Some(s) if s.abs() > 0.01 => loud += 1,
                    Some(_) => {}
                    None => panic!("ended early: {:?}", stream.error()),
                }
                if stream.is_loading() {
                    thread::sleep(Duration::from_micros(50));
                }
            }
            assert!(loud > 10_000, "only silence");
            start.elapsed()
        };
        let results = search("rick astley never gonna give you up");
        let results = results.recv().unwrap().unwrap();
        let song = results.iter().find(|f| f.duration.is_some()).unwrap();
        let (stream, mut source) = Stream::open(&song.path, Duration::ZERO);
        println!("start {:?}", hear(&stream, &mut source, Duration::ZERO));
        assert!(stream.total().unwrap() > Duration::from_secs(60));
        let to = Duration::from_secs(60);
        let (stream, mut source) = stream.reopen(to);
        println!("seek {:?}", hear(&stream, &mut source, to));
    }

    #[test]
    #[ignore = "needs the network, yt-dlp and ffmpeg"]
    fn real_youtube_live_stream() {
        // Lofi Girl's permanent broadcast, or whichever one the search finds live.
        let results = search("lofi hip hop radio live 24/7").recv().unwrap();
        let live = results.unwrap().into_iter().find(|f| f.duration.is_none());
        let live = live.expect("a live result");
        let (stream, mut source) = Stream::open(&live.path, Duration::from_secs(99));
        let start = Instant::now();
        while stream.position() < Duration::from_secs(3) || stream.is_loading() {
            assert!(start.elapsed() < Duration::from_secs(45), "too slow");
            assert!(source.next().is_some(), "ended: {:?}", stream.error());
            if stream.is_loading() {
                thread::sleep(Duration::from_micros(50));
            }
        }
        assert!(stream.is_live());
        assert_eq!(stream.total(), None);
    }
}
