#[cfg(windows)]
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
mod win_impl {
    use std::{
        ffi::c_void,
        future::Future,
        pin::Pin,
        sync::{Arc, OnceLock},
    };
    use tokio::sync::Notify;

    type BOOL = i32;
    type DWORD = u32;
    type HANDLE = *mut c_void;

    const SERVICE_WIN32_OWN_PROCESS: DWORD = 0x0000_0010;
    const SERVICE_START_PENDING: DWORD = 0x0000_0002;
    const SERVICE_STOP_PENDING: DWORD = 0x0000_0003;
    const SERVICE_RUNNING: DWORD = 0x0000_0004;
    const SERVICE_STOPPED: DWORD = 0x0000_0001;
    const SERVICE_ACCEPT_STOP: DWORD = 0x0000_0001;
    const SERVICE_ACCEPT_SHUTDOWN: DWORD = 0x0000_0004;
    const SERVICE_CONTROL_STOP: DWORD = 0x0000_0001;
    const SERVICE_CONTROL_INTERROGATE: DWORD = 0x0000_0004;
    const SERVICE_CONTROL_SHUTDOWN: DWORD = 0x0000_0005;
    const NO_ERROR: DWORD = 0;

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct SERVICE_STATUS {
        dw_service_type: DWORD,
        dw_current_state: DWORD,
        dw_controls_accepted: DWORD,
        dw_win32_exit_code: DWORD,
        dw_service_specific_exit_code: DWORD,
        dw_check_point: DWORD,
        dw_wait_hint: DWORD,
    }

    #[repr(C)]
    struct SERVICE_TABLE_ENTRYW {
        lp_service_name: *const u16,
        lp_service_proc: Option<unsafe extern "system" fn(DWORD, *mut *mut u16)>,
    }

    type HandlerExProc = unsafe extern "system" fn(DWORD, DWORD, *mut c_void, *mut c_void) -> DWORD;

    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn StartServiceCtrlDispatcherW(lp_service_start_table: *const SERVICE_TABLE_ENTRYW)
        -> BOOL;
        fn RegisterServiceCtrlHandlerExW(
            lp_service_name: *const u16,
            lp_handler_proc: HandlerExProc,
            lp_context: *mut c_void,
        ) -> HANDLE;
        fn SetServiceStatus(
            h_service_status: HANDLE,
            lp_service_status: *const SERVICE_STATUS,
        ) -> BOOL;
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetLastError() -> DWORD;
    }

    pub type ServiceReadyCallback = Box<dyn FnOnce() + Send>;

    struct PendingSvc {
        service_name: String,
        runner: Box<
            dyn FnOnce(
                    Arc<Notify>,
                    ServiceReadyCallback,
                ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
                + Send,
        >,
    }

    struct GlobalSlot {
        pending: std::sync::Mutex<Option<PendingSvc>>,
        result: std::sync::Mutex<Option<Result<(), String>>>,
        status_handle: std::sync::atomic::AtomicUsize,
        stop_notify: std::sync::Mutex<Option<Arc<Notify>>>,
    }

    static SLOT: OnceLock<GlobalSlot> = OnceLock::new();

    fn slot() -> &'static GlobalSlot {
        SLOT.get_or_init(|| GlobalSlot {
            pending: std::sync::Mutex::new(None),
            result: std::sync::Mutex::new(None),
            status_handle: std::sync::atomic::AtomicUsize::new(0),
            stop_notify: std::sync::Mutex::new(None),
        })
    }

    fn to_wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    fn set_status(handle: HANDLE, state: DWORD, exit_code: DWORD, wait_hint: DWORD) {
        if handle.is_null() {
            return;
        }
        let controls = if state == SERVICE_RUNNING {
            SERVICE_ACCEPT_STOP | SERVICE_ACCEPT_SHUTDOWN
        } else {
            0
        };
        let status = SERVICE_STATUS {
            dw_service_type: SERVICE_WIN32_OWN_PROCESS,
            dw_current_state: state,
            dw_controls_accepted: controls,
            dw_win32_exit_code: exit_code,
            dw_service_specific_exit_code: 0,
            dw_check_point: 0,
            dw_wait_hint: wait_hint,
        };
        unsafe {
            let _ = SetServiceStatus(handle, &status);
        }
    }

    unsafe extern "system" fn ctrl_handler(
        dw_control: DWORD,
        _dw_event_type: DWORD,
        _lp_event_data: *mut c_void,
        _lp_context: *mut c_void,
    ) -> DWORD {
        let handle = slot()
            .status_handle
            .load(std::sync::atomic::Ordering::SeqCst) as HANDLE;
        match dw_control {
            SERVICE_CONTROL_STOP | SERVICE_CONTROL_SHUTDOWN => {
                set_status(handle, SERVICE_STOP_PENDING, NO_ERROR, 30_000);
                if let Some(notify) = slot().stop_notify.lock().unwrap().as_ref() {
                    notify.notify_waiters();
                }
                NO_ERROR
            }
            SERVICE_CONTROL_INTERROGATE => NO_ERROR,
            _ => NO_ERROR,
        }
    }

    unsafe extern "system" fn service_main(_argc: DWORD, _argv: *mut *mut u16) {
        let Some(pending) = slot().pending.lock().unwrap().take() else {
            return;
        };
        let wide_name = to_wide(&pending.service_name);
        let handle = unsafe {
            RegisterServiceCtrlHandlerExW(wide_name.as_ptr(), ctrl_handler, std::ptr::null_mut())
        };
        if handle.is_null() {
            let err = unsafe { GetLastError() };
            *slot().result.lock().unwrap() = Some(Err(format!(
                "RegisterServiceCtrlHandlerExW failed: Win32 error {err}"
            )));
            return;
        }
        slot()
            .status_handle
            .store(handle as usize, std::sync::atomic::Ordering::SeqCst);
        set_status(handle, SERVICE_START_PENDING, NO_ERROR, 15_000);

        let notify = Arc::new(Notify::new());
        *slot().stop_notify.lock().unwrap() = Some(notify.clone());

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build();
        let outcome = match rt {
            Ok(runtime) => {
                let handle_raw = handle as usize;
                let mark_running: ServiceReadyCallback = Box::new(move || {
                    set_status(handle_raw as HANDLE, SERVICE_RUNNING, NO_ERROR, 0);
                });
                runtime.block_on((pending.runner)(notify, mark_running))
            }
            Err(e) => Err(format!("tokio runtime init failed: {e}")),
        };

        let exit_code = if outcome.is_ok() { NO_ERROR } else { 1 };
        set_status(handle, SERVICE_STOPPED, exit_code, 0);
        *slot().result.lock().unwrap() = Some(outcome);
    }

    pub fn run_as_windows_service<F, Fut>(service_name: &str, runner: F) -> Result<(), String>
    where
        F: FnOnce(Arc<Notify>, ServiceReadyCallback) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        *slot().pending.lock().unwrap() = Some(PendingSvc {
            service_name: service_name.to_string(),
            runner: Box::new(move |n, ready| Box::pin(runner(n, ready))),
        });

        let wide_name = to_wide(service_name);
        let table = [
            SERVICE_TABLE_ENTRYW {
                lp_service_name: wide_name.as_ptr(),
                lp_service_proc: Some(service_main),
            },
            SERVICE_TABLE_ENTRYW {
                lp_service_name: std::ptr::null(),
                lp_service_proc: None,
            },
        ];

        let ok = unsafe { StartServiceCtrlDispatcherW(table.as_ptr()) };
        if ok == 0 {
            let err = unsafe { GetLastError() };
            return Err(format!(
                "StartServiceCtrlDispatcherW failed (Win32 error {err}); ensure process is started by Windows SCM when passing --service"
            ));
        }

        slot().result.lock().unwrap().take().unwrap_or(Ok(()))
    }
}

#[cfg(not(windows))]
mod win_impl {
    use std::{future::Future, sync::Arc};
    use tokio::sync::Notify;

    pub type ServiceReadyCallback = Box<dyn FnOnce() + Send>;

    pub fn run_as_windows_service<F, Fut>(_service_name: &str, _runner: F) -> Result<(), String>
    where
        F: FnOnce(Arc<Notify>, ServiceReadyCallback) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        Err("--service Windows SCM mode is only supported on Windows".to_string())
    }
}

pub use win_impl::{ServiceReadyCallback, run_as_windows_service};
