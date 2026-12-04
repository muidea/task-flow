use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

fn find_windows_kit_rc(arch: &str) -> Option<PathBuf> {
    if let Ok(status) = Command::new("rc.exe").arg("/?").output()
        && status.status.success()
    {
        return Some(PathBuf::from("rc.exe"));
    }

    let kit_arch = match arch {
        "aarch64" => "arm64",
        "x86" => "x86",
        _ => "x64",
    };

    for env_key in ["ProgramFiles(x86)", "ProgramFiles"] {
        let Some(base) = env::var_os(env_key) else {
            continue;
        };
        let kits_bin = Path::new(&base).join("Windows Kits").join("10").join("bin");
        let Ok(entries) = fs::read_dir(&kits_bin) else {
            continue;
        };
        let mut versions: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        versions.sort();
        for ver_dir in versions.into_iter().rev() {
            let candidate = ver_dir.join(kit_arch).join("rc.exe");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

fn main() {
    println!("cargo:rerun-if-changed=../../frontend/favicon.ico");

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    if target_os != "windows" || target_env != "msvc" {
        return;
    }

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let ico_path = manifest_dir
        .join("..")
        .join("..")
        .join("frontend")
        .join("favicon.ico");
    let ico_abs = fs::canonicalize(&ico_path).unwrap_or(ico_path);
    if !ico_abs.is_file() {
        println!(
            "cargo:warning=TaskFlow Windows icon missing at {}, skipping resource embed",
            ico_abs.display()
        );
        return;
    }

    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_else(|_| "x86_64".to_string());
    let Some(rc_exe) = find_windows_kit_rc(&arch) else {
        println!("cargo:warning=Windows SDK rc.exe not found; skipping executable icon embed");
        return;
    };

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let rc_file = out_dir.join("taskflow.rc");
    let res_file = out_dir.join("taskflow.res");
    let ico_escaped = ico_abs
        .to_string_lossy()
        .trim_start_matches(r"\\?\")
        .replace('\\', "/");
    if let Err(err) = fs::write(&rc_file, format!("1 ICON \"{ico_escaped}\"\n")) {
        println!("cargo:warning=Failed writing {}: {err}", rc_file.display());
        return;
    }

    match Command::new(&rc_exe)
        .arg("/nologo")
        .arg("/fo")
        .arg(&res_file)
        .arg(&rc_file)
        .status()
    {
        Ok(status) if status.success() && res_file.is_file() => {
            println!(
                "cargo:rustc-link-arg-bin=taskflow-control={}",
                res_file.display()
            );
        }
        Ok(status) => {
            println!("cargo:warning=rc.exe exited with {status}; skipping executable icon embed");
        }
        Err(err) => {
            println!("cargo:warning=Failed invoking rc.exe: {err}");
        }
    }
}
