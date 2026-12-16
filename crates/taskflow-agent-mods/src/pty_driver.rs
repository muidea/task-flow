#[cfg(not(windows))]
use portable_pty::{CommandBuilder, MasterPty, PtySize, native_pty_system};
#[cfg(not(windows))]
use std::io::Read;
use std::{
    collections::BTreeMap,
    io::Write,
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

pub(crate) const PTY_SCRUB_ENV_KEYS: [&str; 7] = [
    "TASKFLOW_DATA_DIR",
    "TASKFLOW_DATA_LAYOUT",
    "TASKFLOW_DATA_REPOS_FILE",
    "TASKFLOW_DATA_REPO_URL",
    "TASKFLOW_DATA_BRANCH",
    "TASKFLOW_RESOURCES_FILE",
    "TASKFLOW_SSH_CONFIG",
];

#[cfg_attr(not(windows), allow(dead_code))]
fn merge_pty_env_pairs<I>(
    base: I,
    extra: &BTreeMap<String, String>,
) -> Vec<(std::ffi::OsString, std::ffi::OsString)>
where
    I: IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
{
    let mut merged: BTreeMap<String, (std::ffi::OsString, std::ffi::OsString)> = BTreeMap::new();
    for (k, v) in base {
        let fold = k.to_string_lossy().to_ascii_uppercase();
        if PTY_SCRUB_ENV_KEYS.contains(&fold.as_str()) {
            continue;
        }
        merged.insert(fold, (k, v));
    }
    for (k, v) in extra {
        let fold = k.to_ascii_uppercase();
        merged.insert(
            fold,
            (std::ffi::OsString::from(k), std::ffi::OsString::from(v)),
        );
    }
    merged.into_values().collect()
}

enum DriverBackend {
    #[cfg(not(windows))]
    Pty {
        master: Arc<StdMutex<Option<Box<dyn MasterPty + Send>>>>,
        writer: Arc<StdMutex<Option<Box<dyn Write + Send>>>>,
        killer: StdMutex<Box<dyn portable_pty::ChildKiller + Send + Sync>>,
    },
    #[cfg(windows)]
    WinConPty {
        con: Arc<StdMutex<Option<win_conpty::WinPseudoConsole>>>,
        writer: Arc<StdMutex<Option<std::fs::File>>>,
    },
    Piped {
        stdin: Mutex<Option<tokio::process::ChildStdin>>,
    },
}

/// Returns `true` when closing PTY stdin requires appending a single `0x04` (Ctrl+D) byte.
/// Prevents double-writing `0x04` when callers pass both `\u0004` in `bytes` and `close_eof=true`.
fn should_append_pty_eof_byte(bytes: &[u8], close_eof: bool) -> bool {
    close_eof && !bytes.ends_with(&[0x04])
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
            #[cfg(not(windows))]
            let pty_res = spawn_with_pty(&spec, tx.clone(), suppress_echo_until.clone());
            #[cfg(windows)]
            let pty_res =
                win_conpty::spawn_with_pty(&spec, tx.clone(), suppress_echo_until.clone());

            match pty_res {
                Ok(handle) => return Ok((handle, rx)),
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        command = %spec.command_line,
                        "PTY/ConPTY unavailable; downgrading to Stdio::piped()"
                    );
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
            #[cfg(not(windows))]
            DriverBackend::Pty { writer, .. } => {
                let mut guard = writer
                    .lock()
                    .map_err(|_| TaskFlowError::Internal("pty writer lock poisoned".into()))?;
                let Some(ref mut w) = *guard else {
                    return Err(TaskFlowError::Conflict("pty stdin already closed".into()));
                };
                if !bytes.is_empty() {
                    w.write_all(bytes)
                        .map_err(|e| TaskFlowError::Internal(format!("pty write failed: {e}")))?;
                }
                if should_append_pty_eof_byte(bytes, close_eof) {
                    w.write_all(&[0x04]).map_err(|e| {
                        TaskFlowError::Internal(format!("pty eof write failed: {e}"))
                    })?;
                }
                let _ = w.flush();
                Ok(())
            }
            #[cfg(windows)]
            DriverBackend::WinConPty { writer, .. } => {
                let mut guard = writer
                    .lock()
                    .map_err(|_| TaskFlowError::Internal("conpty writer lock poisoned".into()))?;
                let Some(ref mut w) = *guard else {
                    return Err(TaskFlowError::Conflict("pty stdin already closed".into()));
                };
                if !bytes.is_empty() {
                    w.write_all(bytes)
                        .map_err(|e| TaskFlowError::Internal(format!("pty write failed: {e}")))?;
                }
                if should_append_pty_eof_byte(bytes, close_eof) {
                    w.write_all(&[0x04]).map_err(|e| {
                        TaskFlowError::Internal(format!("conpty eof write failed: {e}"))
                    })?;
                }
                let _ = w.flush();
                Ok(())
            }
            DriverBackend::Piped { stdin } => {
                let mut guard = stdin.lock().await;
                if let Some(ref mut sin) = *guard {
                    if !bytes.is_empty() && !(close_eof && bytes == b"\x04") {
                        sin.write_all(bytes).await.map_err(|e| {
                            TaskFlowError::Internal(format!("stdin write failed: {e}"))
                        })?;
                        sin.flush().await.map_err(|e| {
                            TaskFlowError::Internal(format!("stdin flush failed: {e}"))
                        })?;
                    }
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
            #[cfg(not(windows))]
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
            #[cfg(windows)]
            DriverBackend::WinConPty { con, .. } => {
                let guard = con
                    .lock()
                    .map_err(|_| TaskFlowError::Internal("conpty lock poisoned".into()))?;
                let Some(ref c) = *guard else {
                    return Ok(());
                };
                c.resize(cols, rows)
            }
            DriverBackend::Piped { .. } => Ok(()),
        }
    }

    pub async fn interrupt(&self) {
        match &self.backend {
            #[cfg(not(windows))]
            DriverBackend::Pty { writer, .. } => {
                if let Ok(mut guard) = writer.lock() {
                    if let Some(ref mut w) = *guard {
                        let _ = w.write_all(&[0x03]);
                        let _ = w.flush();
                    }
                }
            }
            #[cfg(windows)]
            DriverBackend::WinConPty { writer, .. } => {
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
        #[cfg(not(windows))]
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

fn should_suppress_echo(echo_flag: &StdMutex<Option<Instant>>, chunk: &[u8]) -> bool {
    echo_flag
        .lock()
        .ok()
        .and_then(|mut g| {
            if let Some(deadline) = *g {
                if Instant::now() <= deadline {
                    if chunk.contains(&b'\n') || chunk.contains(&b'\r') {
                        *g = None;
                    }
                    return Some(true);
                }
                *g = None;
            }
            None
        })
        .unwrap_or(false)
}

#[cfg(not(windows))]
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
                    if !should_suppress_echo(&echo_flag, &buf[..n]) {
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
        if read_done_rx.recv_timeout(Duration::from_secs(2)).is_err() {
            if let Ok(mut wg) = writer_wait.lock() {
                let _ = wg.take();
            }
            if let Ok(mut mg) = master_wait.lock() {
                let _ = mg.take();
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
    })
}

#[cfg(windows)]
mod win_conpty {
    use super::{
        DriverBackend, JobObjectGuard, ProcessHandle, RawProcessOutput, SpawnProcessSpec,
        should_suppress_echo,
    };
    use std::{
        collections::BTreeMap,
        ffi::{OsString, c_char, c_void},
        io::Read,
        os::windows::ffi::OsStrExt,
        os::windows::io::FromRawHandle,
        ptr::{null, null_mut},
        sync::{Arc, Mutex as StdMutex},
        time::{Duration, Instant},
    };
    use taskflow_proto::{OutputStreamChannel, TaskFlowError, TaskFlowResult};
    use tokio::sync::mpsc;

    type Hpcon = isize;
    type CreatePseudoConsoleFn =
        unsafe extern "system" fn(Coord, isize, isize, u32, *mut Hpcon) -> i32;
    type ResizePseudoConsoleFn = unsafe extern "system" fn(Hpcon, Coord) -> i32;
    type ClosePseudoConsoleFn = unsafe extern "system" fn(Hpcon);

    const PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE: usize = 0x0002_0016;
    const STARTF_USESTDHANDLES: u32 = 0x0000_0100;
    const INVALID_HANDLE_VALUE: isize = -1;
    const EXTENDED_STARTUPINFO_PRESENT: u32 = 0x0008_0000;
    const CREATE_UNICODE_ENVIRONMENT: u32 = 0x0000_0400;
    const INFINITE: u32 = 0xFFFF_FFFF;
    const STILL_ACTIVE: u32 = 259;

    #[repr(C)]
    #[derive(Copy, Clone)]
    struct Coord {
        x: i16,
        y: i16,
    }

    #[repr(C)]
    struct StartupInfoW {
        cb: u32,
        lp_reserved: *mut u16,
        lp_desktop: *mut u16,
        lp_title: *mut u16,
        dw_x: u32,
        dw_y: u32,
        dw_x_size: u32,
        dw_y_size: u32,
        dw_x_count_chars: u32,
        dw_y_count_chars: u32,
        dw_fill_attribute: u32,
        dw_flags: u32,
        w_show_window: u16,
        cb_reserved2: u16,
        lp_reserved2: *mut u8,
        h_std_input: isize,
        h_std_output: isize,
        h_std_error: isize,
    }

    #[repr(C)]
    struct StartupInfoExW {
        startup_info: StartupInfoW,
        lp_attribute_list: *mut c_void,
    }

    #[repr(C)]
    struct ProcessInformation {
        h_process: isize,
        h_thread: isize,
        dw_process_id: u32,
        dw_thread_id: u32,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetModuleHandleW(lp_module_name: *const u16) -> isize;
        fn GetProcAddress(h_module: isize, lp_proc_name: *const c_char) -> *const c_void;
        fn CreatePipe(
            h_read_pipe: *mut isize,
            h_write_pipe: *mut isize,
            lp_pipe_attributes: *const c_void,
            n_size: u32,
        ) -> i32;
        fn InitializeProcThreadAttributeList(
            lp_attribute_list: *mut c_void,
            dw_attribute_count: u32,
            dw_flags: u32,
            lp_size: *mut usize,
        ) -> i32;
        fn UpdateProcThreadAttribute(
            lp_attribute_list: *mut c_void,
            dw_flags: u32,
            attribute: usize,
            lp_value: *mut c_void,
            cb_size: usize,
            lp_previous_value: *mut c_void,
            lp_return_size: *mut usize,
        ) -> i32;
        fn DeleteProcThreadAttributeList(lp_attribute_list: *mut c_void);
        fn CreateProcessW(
            lp_application_name: *const u16,
            lp_command_line: *mut u16,
            lp_process_attributes: *const c_void,
            lp_thread_attributes: *const c_void,
            b_inherit_handles: i32,
            dw_creation_flags: u32,
            lp_environment: *const c_void,
            lp_current_directory: *const u16,
            lp_startup_info: *mut StartupInfoW,
            lp_process_information: *mut ProcessInformation,
        ) -> i32;
        fn WaitForSingleObject(h_handle: isize, dw_milliseconds: u32) -> u32;
        fn GetExitCodeProcess(h_process: isize, lp_exit_code: *mut u32) -> i32;
        fn CloseHandle(h_object: isize) -> i32;
    }

    struct ConPtyApis {
        create: CreatePseudoConsoleFn,
        resize: ResizePseudoConsoleFn,
        close: ClosePseudoConsoleFn,
    }

    fn load_conpty_apis() -> Result<ConPtyApis, String> {
        let kernel32_w: Vec<u16> = "kernel32.dll\0".encode_utf16().collect();
        let module = unsafe { GetModuleHandleW(kernel32_w.as_ptr()) };
        if module == 0 {
            return Err("kernel32.dll handle unavailable".into());
        }

        let create_ptr = unsafe { GetProcAddress(module, c"CreatePseudoConsole".as_ptr()) };
        let resize_ptr = unsafe { GetProcAddress(module, c"ResizePseudoConsole".as_ptr()) };
        let close_ptr = unsafe { GetProcAddress(module, c"ClosePseudoConsole".as_ptr()) };
        if create_ptr.is_null() || resize_ptr.is_null() || close_ptr.is_null() {
            return Err("ConPTY APIs not exported by kernel32.dll".into());
        }

        unsafe {
            Ok(ConPtyApis {
                create: std::mem::transmute::<*const c_void, CreatePseudoConsoleFn>(create_ptr),
                resize: std::mem::transmute::<*const c_void, ResizePseudoConsoleFn>(resize_ptr),
                close: std::mem::transmute::<*const c_void, ClosePseudoConsoleFn>(close_ptr),
            })
        }
    }

    pub(super) struct WinPseudoConsole {
        hpc: Hpcon,
        resize_fn: ResizePseudoConsoleFn,
        close_fn: ClosePseudoConsoleFn,
    }

    impl WinPseudoConsole {
        pub(super) fn resize(&self, cols: u16, rows: u16) -> TaskFlowResult<()> {
            let size = Coord {
                x: cols.clamp(20, i16::MAX as u16) as i16,
                y: rows.clamp(4, i16::MAX as u16) as i16,
            };
            let hr = unsafe { (self.resize_fn)(self.hpc, size) };
            if hr != 0 {
                return Err(TaskFlowError::Internal(format!(
                    "ResizePseudoConsole failed: HRESULT 0x{:08x}",
                    hr as u32
                )));
            }
            Ok(())
        }
    }

    impl Drop for WinPseudoConsole {
        fn drop(&mut self) {
            if self.hpc != 0 {
                unsafe { (self.close_fn)(self.hpc) };
                self.hpc = 0;
            }
        }
    }

    struct OwnedWinHandle(isize);

    impl OwnedWinHandle {
        fn raw(&self) -> isize {
            self.0
        }

        fn into_raw(mut self) -> isize {
            let raw = self.0;
            self.0 = 0;
            raw
        }
    }

    impl Drop for OwnedWinHandle {
        fn drop(&mut self) {
            if self.0 != 0 && self.0 != INVALID_HANDLE_VALUE {
                unsafe { CloseHandle(self.0) };
                self.0 = 0;
            }
        }
    }

    struct ProcThreadAttrList {
        buf: Vec<usize>,
        initialized: bool,
    }

    impl ProcThreadAttrList {
        fn with_pseudoconsole(hpc: Hpcon) -> Result<Self, String> {
            let mut bytes_required: usize = 0;
            unsafe {
                InitializeProcThreadAttributeList(null_mut(), 1, 0, &raw mut bytes_required);
            }
            if bytes_required == 0 {
                return Err(format!(
                    "InitializeProcThreadAttributeList size query failed: {}",
                    std::io::Error::last_os_error()
                ));
            }
            let words = bytes_required.div_ceil(std::mem::size_of::<usize>());
            let mut buf = vec![0usize; words];
            let list_ptr = buf.as_mut_ptr().cast::<c_void>();
            let ok_init = unsafe {
                InitializeProcThreadAttributeList(list_ptr, 1, 0, &raw mut bytes_required)
            };
            if ok_init == 0 {
                return Err(format!(
                    "InitializeProcThreadAttributeList failed: {}",
                    std::io::Error::last_os_error()
                ));
            }
            let mut list = Self {
                buf,
                initialized: true,
            };
            let ok_upd = unsafe {
                UpdateProcThreadAttribute(
                    list.as_mut_ptr(),
                    0,
                    PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE,
                    hpc as *mut c_void,
                    std::mem::size_of::<Hpcon>(),
                    null_mut(),
                    null_mut(),
                )
            };
            if ok_upd == 0 {
                return Err(format!(
                    "UpdateProcThreadAttribute failed: {}",
                    std::io::Error::last_os_error()
                ));
            }
            Ok(list)
        }

        fn as_mut_ptr(&mut self) -> *mut c_void {
            self.buf.as_mut_ptr().cast::<c_void>()
        }
    }

    impl Drop for ProcThreadAttrList {
        fn drop(&mut self) {
            if self.initialized {
                unsafe { DeleteProcThreadAttributeList(self.as_mut_ptr()) };
                self.initialized = false;
            }
        }
    }

    fn create_pipe_pair() -> Result<(OwnedWinHandle, OwnedWinHandle), String> {
        let mut read_h: isize = 0;
        let mut write_h: isize = 0;
        let ok = unsafe { CreatePipe(&raw mut read_h, &raw mut write_h, null(), 0) };
        if ok == 0 {
            return Err(format!(
                "CreatePipe failed: {}",
                std::io::Error::last_os_error()
            ));
        }
        Ok((OwnedWinHandle(read_h), OwnedWinHandle(write_h)))
    }

    fn build_cmd_cmdline(command_line: &str) -> Vec<u16> {
        let comspec = std::env::var_os("COMSPEC")
            .or_else(|| std::env::var_os("ComSpec"))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| OsString::from("cmd.exe"));
        let comspec_str = comspec.to_string_lossy();
        let trimmed = comspec_str.trim();
        let quoted_comspec =
            if trimmed.contains(' ') && !(trimmed.starts_with('"') && trimmed.ends_with('"')) {
                format!("\"{trimmed}\"")
            } else {
                trimmed.to_string()
            };
        let full = format!("{quoted_comspec} /S /C \"{command_line}\"");
        let mut wide: Vec<u16> = full.encode_utf16().collect();
        wide.push(0);
        wide
    }

    fn build_unicode_env_block(extra: &BTreeMap<String, String>) -> Vec<u16> {
        let pairs = super::merge_pty_env_pairs(std::env::vars_os(), extra);

        let mut block = Vec::new();
        for (k, v) in pairs {
            block.extend(k.encode_wide());
            block.push(b'=' as u16);
            block.extend(v.encode_wide());
            block.push(0);
        }
        if block.is_empty() {
            block.push(0);
        }
        block.push(0);
        block
    }

    pub(super) fn spawn_with_pty(
        spec: &SpawnProcessSpec,
        tx: mpsc::UnboundedSender<RawProcessOutput>,
        suppress_echo_until: Arc<StdMutex<Option<Instant>>>,
    ) -> Result<ProcessHandle, String> {
        let apis = load_conpty_apis()?;
        let (in_read, in_write) = create_pipe_pair()?;
        let (out_read, out_write) = create_pipe_pair()?;

        let size = Coord {
            x: spec.cols.clamp(80, i16::MAX as u16) as i16,
            y: spec.rows.clamp(24, i16::MAX as u16) as i16,
        };
        let mut hpc: Hpcon = 0;
        // dwFlags = 0 avoids PSEUDOCONSOLE_INHERIT_CURSOR (ESC[6n] DSR stall in headless services).
        let hr = unsafe { (apis.create)(size, in_read.raw(), out_write.raw(), 0, &raw mut hpc) };
        if hr != 0 || hpc == 0 {
            return Err(format!(
                "CreatePseudoConsole failed: HRESULT 0x{:08x}",
                hr as u32
            ));
        }

        let con = WinPseudoConsole {
            hpc,
            resize_fn: apis.resize,
            close_fn: apis.close,
        };
        // Close parent copies of the ConPTY-side pipe ends immediately.
        drop(in_read);
        drop(out_write);

        let mut attr_list = ProcThreadAttrList::with_pseudoconsole(con.hpc)?;
        let mut si: StartupInfoExW = unsafe { std::mem::zeroed() };
        si.startup_info.cb = std::mem::size_of::<StartupInfoExW>() as u32;
        si.startup_info.dw_flags = STARTF_USESTDHANDLES;
        si.startup_info.h_std_input = INVALID_HANDLE_VALUE;
        si.startup_info.h_std_output = INVALID_HANDLE_VALUE;
        si.startup_info.h_std_error = INVALID_HANDLE_VALUE;
        si.lp_attribute_list = attr_list.as_mut_ptr();

        let mut cmdline = build_cmd_cmdline(&spec.command_line);
        let env_block = build_unicode_env_block(&spec.env);
        let cwd_norm = spec.cwd.to_string_lossy().replace('/', "\\");
        let mut cwd_wide: Vec<u16> = cwd_norm.encode_utf16().collect();
        cwd_wide.push(0);

        let mut pi: ProcessInformation = unsafe { std::mem::zeroed() };
        let ok_spawn = unsafe {
            CreateProcessW(
                null(),
                cmdline.as_mut_ptr(),
                null(),
                null(),
                0,
                EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT,
                env_block.as_ptr().cast::<c_void>(),
                cwd_wide.as_ptr(),
                &raw mut si.startup_info,
                &raw mut pi,
            )
        };
        if ok_spawn == 0 {
            return Err(format!(
                "CreateProcessW in {:?} failed: {}",
                spec.cwd,
                std::io::Error::last_os_error()
            ));
        }

        if pi.h_thread != 0 {
            unsafe { CloseHandle(pi.h_thread) };
        }
        let proc_handle = pi.h_process;
        let pid = (pi.dw_process_id != 0).then_some(pi.dw_process_id);
        let job_guard = pid.and_then(JobObjectGuard::attach_pid);

        let mut reader =
            unsafe { std::fs::File::from_raw_handle(out_read.into_raw() as *mut c_void) };
        let writer = unsafe { std::fs::File::from_raw_handle(in_write.into_raw() as *mut c_void) };

        let (read_done_tx, read_done_rx) = std::sync::mpsc::channel::<()>();
        let tx_read = tx.clone();
        let echo_flag = suppress_echo_until.clone();
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        if !should_suppress_echo(&echo_flag, &buf[..n]) {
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

        let con_shared = Arc::new(StdMutex::new(Some(con)));
        let writer_shared = Arc::new(StdMutex::new(Some(writer)));
        let con_wait = con_shared.clone();
        let writer_wait = writer_shared.clone();
        std::thread::spawn(move || {
            let exit_code = unsafe {
                WaitForSingleObject(proc_handle, INFINITE);
                let mut status: u32 = 0;
                let ok_exit = GetExitCodeProcess(proc_handle, &raw mut status);
                let _ = CloseHandle(proc_handle);
                if ok_exit != 0 && status != STILL_ACTIVE {
                    Some(status as i32)
                } else {
                    None
                }
            };
            if read_done_rx
                .recv_timeout(Duration::from_millis(50))
                .is_err()
            {
                if let Ok(mut wg) = writer_wait.lock() {
                    let _ = wg.take();
                }
                if let Ok(mut cg) = con_wait.lock() {
                    if let Some(con) = cg.take() {
                        std::thread::spawn(move || drop(con));
                    }
                }
                let _ = read_done_rx.recv_timeout(Duration::from_secs(3));
            }
            let _ = tx.send(RawProcessOutput::Exited(exit_code));
        });

        Ok(ProcessHandle {
            pid,
            used_pty: true,
            suppress_echo_until,
            backend: DriverBackend::WinConPty {
                con: con_shared,
                writer: writer_shared,
            },
            _job_guard: job_guard,
        })
    }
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

#[cfg(not(windows))]
fn build_pty_command(
    command_line: &str,
    cwd: &Path,
    env: &BTreeMap<String, String>,
) -> CommandBuilder {
    let mut cmd = CommandBuilder::new("sh");
    cmd.args(["-c", command_line]);
    cmd.cwd(cwd);
    for key in PTY_SCRUB_ENV_KEYS {
        if !env.contains_key(key) {
            cmd.env_remove(key);
        }
    }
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
        use std::os::windows::process::CommandExt;
        let comspec = std::env::var_os("COMSPEC")
            .or_else(|| std::env::var_os("ComSpec"))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| std::ffi::OsString::from("cmd.exe"));
        let mut std_cmd = std::process::Command::new(comspec);
        std_cmd.raw_arg(format!("/S /C \"{command_line}\""));
        Command::from(std_cmd)
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = Command::new("sh");
        c.args(["-c", command_line]);
        c
    };
    cmd.current_dir(cwd);
    for key in PTY_SCRUB_ENV_KEYS {
        if !env.contains_key(key) {
            cmd.env_remove(key);
        }
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

pub async fn send_sigterm_group(pid: u32) {
    #[cfg(unix)]
    {
        if pid <= 1 {
            return;
        }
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
        if pid <= 1 {
            return;
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    #[test]
    fn merge_pty_env_pairs_strips_stale_taskflow_data_env_for_multi_repo() {
        let base = vec![
            (OsString::from("PATH"), OsString::from("/usr/bin")),
            (
                OsString::from("taskflow_data_dir"),
                OsString::from("/stale/root"),
            ),
            (
                OsString::from("TASKFLOW_DATA_REPO_URL"),
                OsString::from("https://stale.example/repo.git"),
            ),
            (
                OsString::from("TASKFLOW_DATA_BRANCH"),
                OsString::from("stale-branch"),
            ),
            (
                OsString::from("TASKFLOW_DATA_REPOS_FILE"),
                OsString::from("/stale/repos.json"),
            ),
            (
                OsString::from("TASKFLOW_RESOURCES_FILE"),
                OsString::from("/stale/resources.json"),
            ),
            (
                OsString::from("TASKFLOW_SSH_CONFIG"),
                OsString::from("/stale/ssh_config"),
            ),
            (
                OsString::from("TASKFLOW_DATA_LAYOUT"),
                OsString::from("SINGLE_ROOT"),
            ),
        ];
        let mut extra = BTreeMap::new();
        extra.insert("TASKFLOW_DATA_LAYOUT".into(), "MULTI_SUBDIR".into());
        extra.insert(
            "TASKFLOW_DATA_REPOS_FILE".into(),
            "/new/data_repos.json".into(),
        );
        extra.insert("CUSTOM_VAR".into(), "ok".into());

        let merged: BTreeMap<String, String> = merge_pty_env_pairs(base, &extra)
            .into_iter()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.to_string_lossy().into_owned(),
                )
            })
            .collect();

        assert_eq!(merged.get("PATH").map(String::as_str), Some("/usr/bin"));
        assert_eq!(merged.get("CUSTOM_VAR").map(String::as_str), Some("ok"));
        assert_eq!(
            merged.get("TASKFLOW_DATA_LAYOUT").map(String::as_str),
            Some("MULTI_SUBDIR")
        );
        assert_eq!(
            merged.get("TASKFLOW_DATA_REPOS_FILE").map(String::as_str),
            Some("/new/data_repos.json")
        );
        assert!(!merged.contains_key("taskflow_data_dir"));
        assert!(!merged.contains_key("TASKFLOW_DATA_DIR"));
        assert!(!merged.contains_key("TASKFLOW_DATA_REPO_URL"));
        assert!(!merged.contains_key("TASKFLOW_DATA_BRANCH"));
        assert!(!merged.contains_key("TASKFLOW_RESOURCES_FILE"));
        assert!(!merged.contains_key("TASKFLOW_SSH_CONFIG"));
    }

    #[test]
    fn should_append_pty_eof_byte_avoids_duplicate_ctrl_d() {
        assert!(super::should_append_pty_eof_byte(b"", true));
        assert!(super::should_append_pty_eof_byte(b"exit\n", true));
        assert!(!super::should_append_pty_eof_byte(b"\x04", true));
        assert!(!super::should_append_pty_eof_byte(b"ls\x04", true));
        assert!(!super::should_append_pty_eof_byte(b"", false));
        assert!(!super::should_append_pty_eof_byte(b"\x04", false));
    }

    #[tokio::test]
    async fn piped_write_stdin_skips_literal_eof_byte_and_errors_after_close() {
        #[cfg(not(windows))]
        let echo_cmd = "cat";
        #[cfg(windows)]
        let echo_cmd = "cmd /C findstr .*";

        let (handle, mut rx) = super::ProcessHandle::spawn(super::SpawnProcessSpec {
            command_line: echo_cmd.to_string(),
            cwd: std::env::temp_dir(),
            env: BTreeMap::new(),
            driver_mode: taskflow_proto::ExecutionDriverMode::StructuredIpc,
            cols: 80,
            rows: 24,
        })
        .await
        .expect("spawn piped process");

        handle
            .write_stdin(b"\x04", true, false)
            .await
            .expect("EOF close on piped stdin succeeds cleanly");

        let mut received = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(250), rx.recv()).await {
                Ok(Some(super::RawProcessOutput::Chunk(_, bytes))) => {
                    received.extend_from_slice(&bytes);
                }
                Ok(Some(super::RawProcessOutput::Exited(_))) | Ok(None) => break,
                _ => {}
            }
        }
        assert!(
            !received.contains(&0x04),
            "piped close_eof must not forward literal 0x04 byte: {:?}",
            received
        );
        let err = handle.write_stdin(b"more", false, false).await.unwrap_err();
        assert!(matches!(err, taskflow_proto::TaskFlowError::Conflict(_)));

        // Writing after piped child has exited propagates an I/O Internal error (no silent Ok).
        #[cfg(not(windows))]
        let exit_cmd = "sh -c \"exit 0\"";
        #[cfg(windows)]
        let exit_cmd = "cmd /C exit 0";
        let (broken_handle, mut broken_rx) = super::ProcessHandle::spawn(super::SpawnProcessSpec {
            command_line: exit_cmd.to_string(),
            cwd: std::env::temp_dir(),
            env: BTreeMap::new(),
            driver_mode: taskflow_proto::ExecutionDriverMode::StructuredIpc,
            cols: 80,
            rows: 24,
        })
        .await
        .expect("spawn short-lived piped process");
        let exit_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < exit_deadline {
            if matches!(
                tokio::time::timeout(Duration::from_millis(200), broken_rx.recv()).await,
                Ok(Some(super::RawProcessOutput::Exited(_))) | Ok(None)
            ) {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        let payload = vec![b'x'; 4096];
        let mut observed_err = None;
        for _ in 0..8 {
            match broken_handle.write_stdin(&payload, false, false).await {
                Err(e) => {
                    observed_err = Some(e);
                    break;
                }
                Ok(()) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
        assert!(
            matches!(
                observed_err,
                Some(taskflow_proto::TaskFlowError::Internal(_))
            ),
            "writing to exited piped child must fail with Internal error: {:?}",
            observed_err
        );
    }
}
