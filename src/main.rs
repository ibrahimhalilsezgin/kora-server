#[allow(dead_code)]
mod net;

use net::{DEFAULT_PORT, NetServer};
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
    let port = match parse_port() {
        Ok(p) => p,
        Err(err) => {
            eprintln!("Hata: {err}");
            std::process::exit(2);
        }
    };

    let mut server = match NetServer::start(port) {
        Ok(srv) => srv,
        Err(err) => {
            eprintln!("Sunucu başlatılamadı: {err}");
            std::process::exit(1);
        }
    };

    println!("KORA Dedicated Server dinlemede: {}", server.bind_addr);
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
