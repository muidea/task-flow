use portable_pty::{CommandBuilder, MasterPty, PtySize, native_pty_system};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};
use taskflow_proto::{ExecutionDriverMode, OutputStreamChannel, TaskFlowError, TaskFlowResult};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::{Mutex, mpsc},
};

#[derive(Debug, Clone)]
pub enum RawProcessOutput {
    Chunk(OutputStreamChannel, Vec<u8>),
    SystemNote(String),
    Exited(Option<i32>),
}

#[derive(Debug, Clone)]
pub struct SpawnProcessSpec {
    pub command_line: String,
    pub cwd: std::path::PathBuf,
    pub env: BTreeMap<String, String>,
    pub driver_mode: ExecutionDriverMode,
    pub cols: u16,
    pub rows: u16,
}

enum DriverBackend {
    Pty {
        master: Arc<StdMutex<Option<Box<dyn MasterPty + Send>>>>,
        writer: Arc<StdMutex<Option<Box<dyn Write + Send>>>>,
        killer: StdMutex<Box<dyn portable_pty::ChildKiller + Send + Sync>>,
    },
    Piped {
        stdin: Mutex<Option<tokio::process::ChildStdin>>,
    },
}

pub struct ProcessHandle {
    pub pid: Option<u32>,
    pub used_pty: bool,
    pub suppress_echo_until: Arc<StdMutex<Option<Instant>>>,
    backend: DriverBackend,
    #[cfg(windows)]
    _job_guard: Option<JobObjectGuard>,
}

impl ProcessHandle {
    pub async fn spawn(
        spec: SpawnProcessSpec,
    ) -> TaskFlowResult<(Self, mpsc::UnboundedReceiver<RawProcessOutput>)> {
        let suppress_echo_until = Arc::new(StdMutex::new(None));
        let (tx, rx) = mpsc::unbounded_channel();

        if spec.driver_mode == ExecutionDriverMode::PtyConsole {
            match spawn_with_pty(&spec, tx.clone(), suppress_echo_until.clone()) {
                Ok(handle) => return Ok((handle, rx)),
                Err(err) => {
                    let _ = tx.send(RawProcessOutput::SystemNote(format!(
                        "PTY/ConPTY unavailable ({err}); downgraded to Stdio::piped()"
                    )));
                }
            }
        }

        let handle = spawn_piped(&spec, tx, suppress_echo_until)?;
        Ok((handle, rx))
    }

    pub async fn write_stdin(
        &self,
        bytes: &[u8],
        close_eof: bool,
        mask_echo: bool,
    ) -> TaskFlowResult<()> {
        if mask_echo {
            if let Ok(mut g) = self.suppress_echo_until.lock() {
                *g = Some(Instant::now() + Duration::from_millis(200));
            }
        }
        match &self.backend {
            DriverBackend::Pty { writer, .. } => {
                let mut guard = writer
                    .lock()
                    .map_err(|_| TaskFlowError::Internal("pty writer lock poisoned".into()))?;
                let Some(ref mut w) = *guard else {
                    return Err(TaskFlowError::Conflict("pty stdin already closed".into()));
                };
                w.write_all(bytes)
                    .map_err(|e| TaskFlowError::Internal(format!("pty write failed: {e}")))?;
                if close_eof {
                    let _ = w.write_all(&[0x04]);
                }
                let _ = w.flush();
                Ok(())
            }
            DriverBackend::Piped { stdin } => {
                let mut guard = stdin.lock().await;
                if let Some(ref mut sin) = *guard {
                    sin.write_all(bytes)
                        .await
                        .map_err(|e| TaskFlowError::Internal(format!("stdin write failed: {e}")))?;
                    let _ = sin.flush().await;
                    if close_eof {
                        let _ = sin.shutdown().await;
                        guard.take();
                    }
                    Ok(())
                } else {
                    Err(TaskFlowError::Conflict("stdin already closed".into()))
                }
            }
        }
    }

    pub fn resize(&self, cols: u16, rows: u16) -> TaskFlowResult<()> {
        match &self.backend {
            DriverBackend::Pty { master, .. } => {
                let guard = master
                    .lock()
                    .map_err(|_| TaskFlowError::Internal("pty master lock poisoned".into()))?;
                let Some(ref m) = *guard else {
                    return Ok(());
                };
                m.resize(PtySize {
                    rows: rows.max(4),
                    cols: cols.max(20),
                    pixel_width: 0,
                    pixel_height: 0,
                })
                .map_err(|e| TaskFlowError::Internal(format!("pty resize failed: {e}")))
            }
            DriverBackend::Piped { .. } => Ok(()),
        }
    }

    pub async fn interrupt(&self) {
        match &self.backend {
            DriverBackend::Pty { writer, .. } => {
                if let Ok(mut guard) = writer.lock() {
                    if let Some(ref mut w) = *guard {
                        let _ = w.write_all(&[0x03]);
                        let _ = w.flush();
                    }
                }
            }
            DriverBackend::Piped { .. } => {
                if let Some(pid) = self.pid {
                    send_sigterm_group(pid).await;
                }
            }
        }
    }

    pub async fn terminate_tree(&self) {
        if let DriverBackend::Pty { killer, .. } = &self.backend {
            if let Ok(mut k) = killer.lock() {
                let _ = k.kill();
            }
        }
        if let Some(pid) = self.pid {
            send_sigterm_group(pid).await;
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            send_sigkill_group(pid).await;
        }
    }
}

fn spawn_with_pty(
    spec: &SpawnProcessSpec,
    tx: mpsc::UnboundedSender<RawProcessOutput>,
    suppress_echo_until: Arc<StdMutex<Option<Instant>>>,
) -> Result<ProcessHandle, String> {
    let pty_system = native_pty_system();
    let pair = pty_system
        .openpty(PtySize {
            rows: spec.rows.max(24),
            cols: spec.cols.max(80),
            pixel_width: 0,
            pixel_height: 0,
        })
        .map_err(|e| e.to_string())?;

    let cmd = build_pty_command(&spec.command_line, &spec.cwd, &spec.env);
    let mut child = pair
        .slave
        .spawn_command(cmd)
        .map_err(|e| format!("pty spawn failed: {e}"))?;
    drop(pair.slave);

    let pid = child.process_id();
    #[cfg(windows)]
    let job_guard = pid.and_then(JobObjectGuard::attach_pid);

    let mut reader = pair
        .master
        .try_clone_reader()
        .map_err(|e| format!("pty reader clone failed: {e}"))?;
    let writer = pair
        .master
        .take_writer()
        .map_err(|e| format!("pty take writer failed: {e}"))?;
    let killer = child.clone_killer();

    let (read_done_tx, read_done_rx) = std::sync::mpsc::channel::<()>();
    let tx_read = tx.clone();
    let echo_flag = suppress_echo_until.clone();
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let suppressing = echo_flag
                        .lock()
                        .ok()
                        .and_then(|mut g| {
                            if let Some(deadline) = *g {
                                if Instant::now() <= deadline {
                                    if buf[..n].contains(&b'\n') || buf[..n].contains(&b'\r') {
                                        *g = None;
                                    }
                                    return Some(true);
                                }
                                *g = None;
                            }
                            None
                        })
                        .unwrap_or(false);
                    if !suppressing {
                        let _ = tx_read.send(RawProcessOutput::Chunk(
                            OutputStreamChannel::Stdout,
                            buf[..n].to_vec(),
                        ));
                    }
                }
                Err(_) => break,
            }
        }
        let _ = read_done_tx.send(());
    });

    let master_shared = Arc::new(StdMutex::new(Some(pair.master)));
    let writer_shared = Arc::new(StdMutex::new(Some(writer)));
    let master_wait = master_shared.clone();
    let writer_wait = writer_shared.clone();
    std::thread::spawn(move || {
        let code = child.wait().ok().map(|st| st.exit_code() as i32);
        // On Windows ConPTY, reader.read() does not observe EOF while the
        // master/writer handles stay alive in ProcessHandle; close them if the
        // reader does not naturally finish, then drain any flushed bytes.
        let initial_wait = if cfg!(windows) {
            Duration::from_millis(150)
        } else {
            Duration::from_secs(2)
        };
        if read_done_rx.recv_timeout(initial_wait).is_err() {
            if let Ok(mut wg) = writer_wait.lock() {
                let _ = wg.take();
            }
            if let Ok(mut mg) = master_wait.lock() {
                let _ = mg.take();
            }
            if cfg!(windows) {
                let _ = read_done_rx.recv_timeout(Duration::from_secs(2));
            }
        }
        let _ = tx.send(RawProcessOutput::Exited(code));
    });

    Ok(ProcessHandle {
        pid,
        used_pty: true,
        suppress_echo_until,
        backend: DriverBackend::Pty {
            master: master_shared,
            writer: writer_shared,
            killer: StdMutex::new(killer),
        },
        #[cfg(windows)]
        _job_guard: job_guard,
    })
}

fn spawn_piped(
    spec: &SpawnProcessSpec,
    tx: mpsc::UnboundedSender<RawProcessOutput>,
    suppress_echo_until: Arc<StdMutex<Option<Instant>>>,
) -> TaskFlowResult<ProcessHandle> {
    let mut cmd = build_tokio_shell_command(&spec.command_line, &spec.cwd, &spec.env);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    #[cfg(unix)]
    unsafe {
        unsafe extern "C" {
            fn setsid() -> i32;
        }
        cmd.pre_exec(|| {
            let _ = setsid();
            Ok(())
        });
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| TaskFlowError::Internal(format!("spawn piped child failed: {e}")))?;

    let pid = child.id();
    #[cfg(windows)]
    let job_guard = pid.and_then(JobObjectGuard::attach_pid);

    let stdin = child.stdin.take();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    let mut out_join = None;
    if let Some(mut out) = stdout {
        let tx_out = tx.clone();
        out_join = Some(tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                match out.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let _ = tx_out.send(RawProcessOutput::Chunk(
                            OutputStreamChannel::Stdout,
                            buf[..n].to_vec(),
                        ));
                    }
                }
            }
        }));
    }

    let mut err_join = None;
    if let Some(mut err) = stderr {
        let tx_err = tx.clone();
        err_join = Some(tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                match err.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let _ = tx_err.send(RawProcessOutput::Chunk(
                            OutputStreamChannel::Stderr,
                            buf[..n].to_vec(),
                        ));
                    }
                }
            }
        }));
    }

    tokio::spawn(async move {
        let code = child.wait().await.ok().and_then(|st| st.code());
        if let Some(j) = out_join {
            let _ = j.await;
        }
        if let Some(j) = err_join {
            let _ = j.await;
        }
        let _ = tx.send(RawProcessOutput::Exited(code));
    });

    Ok(ProcessHandle {
        pid,
        used_pty: false,
        suppress_echo_until,
        backend: DriverBackend::Piped {
            stdin: Mutex::new(stdin),
        },
        #[cfg(windows)]
        _job_guard: job_guard,
    })
}

fn build_pty_command(
    command_line: &str,
    cwd: &Path,
    env: &BTreeMap<String, String>,
) -> CommandBuilder {
    #[cfg(windows)]
    let mut cmd = {
        let mut c = CommandBuilder::new("cmd");
        c.args(["/C", command_line]);
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = CommandBuilder::new("sh");
        c.args(["-c", command_line]);
        c
    };
    cmd.cwd(cwd);
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

pub fn build_tokio_shell_command(
    command_line: &str,
    cwd: &Path,
    env: &BTreeMap<String, String>,
) -> Command {
    #[cfg(windows)]
    let mut cmd = {
        let mut c = Command::new("cmd");
        c.args(["/C", command_line]);
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = Command::new("sh");
        c.args(["-c", command_line]);
        c
    };
    cmd.current_dir(cwd);
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

pub async fn send_sigterm_group(pid: u32) {
    #[cfg(unix)]
    {
        let pgid = format!("-{pid}");
        let _ = Command::new("kill")
            .args(["-s", "TERM", "--", &pgid])
            .output()
            .await;
    }
    #[cfg(windows)]
    {
        let _ = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T"])
            .output()
            .await;
    }
}

pub async fn send_sigkill_group(pid: u32) {
    #[cfg(unix)]
    {
        let pgid = format!("-{pid}");
        let _ = Command::new("kill")
            .args(["-s", "KILL", "--", &pgid])
            .output()
            .await;
    }
    #[cfg(windows)]
    {
        let _ = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .output()
            .await;
    }
}

#[cfg(windows)]
pub struct JobObjectGuard {
    handle: isize,
}

#[cfg(windows)]
impl JobObjectGuard {
    pub fn attach_pid(pid: u32) -> Option<Self> {
        use std::ffi::c_void;
        use std::ptr::null;

        #[allow(dead_code)]
        #[repr(C)]
        struct IoCounters {
            read_operation_count: u64,
            write_operation_count: u64,
            other_operation_count: u64,
            read_transfer_count: u64,
            write_transfer_count: u64,
            other_transfer_count: u64,
        }

        #[allow(dead_code)]
        #[repr(C)]
        struct BasicLimitInfo {
            per_process_user_time_limit: i64,
            per_job_user_time_limit: i64,
            limit_flags: u32,
            minimum_working_set_size: usize,
            maximum_working_set_size: usize,
            active_process_limit: u32,
            affinity: usize,
            priority_class: u32,
            scheduling_class: u32,
        }

        #[allow(dead_code)]
        #[repr(C)]
        struct ExtendedLimitInfo {
            basic_limit_information: BasicLimitInfo,
            io_info: IoCounters,
            process_memory_limit: usize,
            job_memory_limit: usize,
            peak_process_memory_used: usize,
            peak_job_memory_used: usize,
        }

        const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;
        const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
        const PROCESS_SET_QUOTA: u32 = 0x0100;
        const PROCESS_TERMINATE: u32 = 0x0001;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateJobObjectW(security_attrs: *const c_void, name: *const u16) -> isize;
            fn SetInformationJobObject(
                job: isize,
                info_class: i32,
                info: *const c_void,
                info_len: u32,
            ) -> i32;
            fn AssignProcessToJobObject(job: isize, process: isize) -> i32;
            fn OpenProcess(access: u32, inherit: i32, pid: u32) -> isize;
            fn CloseHandle(handle: isize) -> i32;
        }

        unsafe {
            let job = CreateJobObjectW(null(), null());
            if job == 0 {
                return None;
            }
            let mut info: ExtendedLimitInfo = std::mem::zeroed();
            info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let ok_info = SetInformationJobObject(
                job,
                JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                (&raw const info).cast::<c_void>(),
                std::mem::size_of::<ExtendedLimitInfo>() as u32,
            );
            if ok_info == 0 {
                let _ = CloseHandle(job);
                return None;
            }
            let proc_h = OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid);
            if proc_h == 0 {
                let _ = CloseHandle(job);
                return None;
            }
            let assigned = AssignProcessToJobObject(job, proc_h);
            let _ = CloseHandle(proc_h);
            if assigned == 0 {
                let _ = CloseHandle(job);
                return None;
            }
            Some(Self { handle: job })
        }
    }
}

#[cfg(windows)]
impl Drop for JobObjectGuard {
    fn drop(&mut self) {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CloseHandle(handle: isize) -> i32;
        }
        unsafe {
            let _ = CloseHandle(self.handle);
        }
    }
}
