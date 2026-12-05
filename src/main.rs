#[allow(dead_code)]
mod net;

use net::{DEFAULT_PORT, DEFAULT_REGISTRY_PATH, DEFAULT_SERVER_CONFIG_PATH, NetServer, PROTOCOL_VERSION, ServerConfig};
use std::path::PathBuf;
use std::io::{self, BufRead};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::Duration;

fn parse_port() -> Result<u16, String> {
    let mut args = std::env::args().skip(1);
    let mut port = DEFAULT_PORT;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-p" | "--port" => {
                let val = args
                    .next()
                    .ok_or_else(|| format!("{arg} parametresi için port numarası gerekli"))?;
                port = val
                    .parse::<u16>()
                    .map_err(|_| format!("Geçersiz port numarası: {val}"))?;
            }
            "-h" | "--help" => {
                println!("KORA Dedicated Server");
                println!("Kullanım: kora-server [--port <PORT>]");
                println!("Varsayılan port: {DEFAULT_PORT}");
                std::process::exit(0);
            }
            other => {
                return Err(format!("Bilinmeyen argüman: {other} (--help ile yardımı görün)"));
            }
        }
    }

    Ok(port)
}

fn main() {
    let mut cfg = ServerConfig::load_or_create(DEFAULT_SERVER_CONFIG_PATH);
    if std::env::args().any(|a| a == "-p" || a == "--port" || a == "-h" || a == "--help") {
        match parse_port() {
            Ok(p) => cfg.port = p,
            Err(err) => {
                eprintln!("Hata: {err}");
                std::process::exit(2);
            }
        }
    }

    let mut server = match NetServer::start_with_config(cfg.clone(), Some(PathBuf::from(DEFAULT_REGISTRY_PATH))) {
        Ok(srv) => srv,
        Err(err) => {
            eprintln!("Sunucu başlatılamadı: {err}");
            std::process::exit(1);
        }
    };

    println!("KORA Dedicated Server dinlemede: {}", server.bind_addr);
    println!(
        "Sunucu: '{}' | Harita: '{}' | Max: {} | Şifre: {} | Liste: {} | Sürüm: v{}",
        cfg.server_name,
        cfg.map_name,
        cfg.max_players,
        if cfg.require_password { "Gerekli" } else { "Açık" },
        if cfg.public_in_list { "Görünür" } else { "Gizli" },
        PROTOCOL_VERSION
    );
    println!("Durdurmak için 'quit' / 'exit' yazın veya Ctrl+C kullanın.");

    let running = Arc::new(AtomicBool::new(true));
    let stdin_running = Arc::clone(&running);

    // Non-blocking shutdown command listener; if stdin closes (daemon mode), keep serving.
    thread::spawn(move || {
        let stdin = io::stdin();
        for line in stdin.lock().lines() {
            let Ok(cmd) = line else {
                break;
            };
            let trimmed = cmd.trim().to_ascii_lowercase();
            if matches!(trimmed.as_str(), "quit" | "exit" | "stop" | "q") {
                stdin_running.store(false, Ordering::Relaxed);
                break;
            }
        }
    });

    while running.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_millis(100));
    }

    println!("Sunucu kapatılıyor...");
    server.stop();
}
