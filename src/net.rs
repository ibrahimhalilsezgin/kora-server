use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub const DEFAULT_PORT: u16 = 7777;
pub const DEFAULT_REGISTRY_PATH: &str = "players.json";
pub const DEFAULT_SERVER_CONFIG_PATH: &str = "server_config.json";
pub const PROTOCOL_VERSION: u32 = 2;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServerConfig {
    pub server_name: String,
    pub require_password: bool,
    pub public_in_list: bool,
    pub max_players: usize,
    pub map_name: String,
    pub port: u16,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            server_name: "KORA İstanbul Sunucusu".to_string(),
            require_password: true,
            public_in_list: true,
            max_players: 16,
            map_name: "istanbul".to_string(),
            port: DEFAULT_PORT,
        }
    }
}

impl ServerConfig {
    pub fn load_or_create(path: &str) -> Self {
        if let Ok(text) = fs::read_to_string(path) {
            if let Ok(cfg) = serde_json::from_str::<ServerConfig>(&text) {
                return cfg;
            }
        }
        let cfg = Self::default();
        if let Ok(json) = serde_json::to_string_pretty(&cfg) {
            let _ = fs::write(path, json);
        }
        cfg
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NetPlayerInfo {
    pub id: u32,
    pub name: String,
    pub pos: [f32; 3],
    pub yaw: f32,
    pub pitch: f32,
    pub weapon_idx: u8,
    pub anim: String,
    pub hp: f32,
    pub max_hp: f32,
    pub alive: bool,
    pub kills: u32,
    pub deaths: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ClientMsg {
    Ping,
    CheckAccount {
        name: String,
        #[serde(default)]
        client_version: u32,
    },
    Join {
        name: String,
        #[serde(default)]
        password: String,
        #[serde(default)]
        client_version: u32,
    },
    State { pos: [f32; 3], yaw: f32, pitch: f32, weapon_idx: u8, anim: String },
    Shoot { origin: [f32; 3], dir: [f32; 3], weapon_idx: u8 },
    Hit { target_id: u32, damage: f32, headshot: bool, weapon: String },
    Chat { text: String },
    Respawn,
    Leave,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ServerMsg {
    Pong {
        server_name: String,
        map_name: String,
        player_count: usize,
        max_players: usize,
        require_password: bool,
        public_in_list: bool,
        protocol_version: u32,
    },
    AccountStatus {
        name: String,
        exists: bool,
        has_password: bool,
        #[serde(default = "default_true")]
        require_password: bool,
    },
    Welcome {
        your_id: u32,
        spawn_pos: [f32; 3],
        #[serde(default)]
        registered_new: bool,
        #[serde(default)]
        map_name: String,
        #[serde(default)]
        server_name: String,
    },
    JoinRejected {
        reason: String,
    },
    Snapshot { players: Vec<NetPlayerInfo> },
    PlayerShot { shooter_id: u32, origin: [f32; 3], dir: [f32; 3], weapon_idx: u8 },
    Damaged { target_id: u32, attacker_id: u32, damage: f32, new_hp: f32, headshot: bool },
    Kill { attacker_name: String, victim_name: String, victim_id: u32, weapon: String, headshot: bool },
    Chat {
        sender_id: u32,
        sender_name: String,
        text: String,
        #[serde(default)]
        system: bool,
    },
    PlayerLeft { id: u32, name: String },
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub enum NetEvent {
    AccountStatus { name: String, exists: bool, has_password: bool, require_password: bool },
    Connected { your_id: u32, spawn_pos: [f32; 3], registered_new: bool, map_name: String, server_name: String },
    JoinRejected(String),
    Snapshot(Vec<NetPlayerInfo>),
    RemoteShot { shooter_id: u32, origin: [f32; 3], dir: [f32; 3], weapon_idx: u8 },
    LocalDamaged { new_hp: f32, damage: f32, headshot: bool },
    RemoteDamaged { target_id: u32, damage: f32, new_hp: f32, headshot: bool },
    KillFeed { text: String, victim_is_local: bool },
    Chat { sender_name: String, text: String, system: bool },
    Notice(String),
}

// ---------------------------------------------------------------------------
// Embedded Lightweight Authoritative UDP Host Server (runs in background thread)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RegisteredPlayer {
    name: String,
    password_hash: String,
    kills: u32,
    deaths: u32,
}

fn hash_password(password: &str) -> String {
    let trimmed = password.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in b"kora_salt_v1:".iter().chain(trimmed.as_bytes().iter()) {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

struct PlayerRegistry {
    path: Option<PathBuf>,
    players: HashMap<String, RegisteredPlayer>,
}

impl PlayerRegistry {
    fn load(path: Option<PathBuf>) -> Self {
        let players = path
            .as_ref()
            .and_then(|p| fs::read_to_string(p).ok())
            .and_then(|text| serde_json::from_str::<Vec<RegisteredPlayer>>(&text).ok())
            .map(|list| {
                list.into_iter()
                    .map(|entry| (entry.name.to_lowercase(), entry))
                    .collect()
            })
            .unwrap_or_default();

        Self { path, players }
    }

    fn save(&self) {
        let Some(path) = &self.path else {
            return;
        };
        let mut list: Vec<&RegisteredPlayer> = self.players.values().collect();
        list.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
        if let Ok(json) = serde_json::to_string_pretty(&list) {
            let _ = fs::write(path, json);
        }
    }

    fn check_account(&self, clean_name: &str) -> Option<bool> {
        self.players
            .get(&clean_name.to_lowercase())
            .map(|entry| !entry.password_hash.is_empty())
    }

    /// Returns `(is_new_registration, saved_kills, saved_deaths)` or an error message.
    fn authenticate_or_register(&mut self, clean_name: &str, password: &str) -> Result<(bool, u32, u32), String> {
        let key = clean_name.to_lowercase();
        let incoming_hash = hash_password(password);

        if let Some(existing) = self.players.get_mut(&key) {
            if !existing.password_hash.is_empty() && existing.password_hash != incoming_hash {
                return Err("Bu isim kayıtlı! Doğru şifreyi girin veya başka bir isim seçin.".to_string());
            }
            let (kills, deaths) = (existing.kills, existing.deaths);
            if existing.password_hash.is_empty() && !incoming_hash.is_empty() {
                existing.password_hash = incoming_hash;
                self.save();
            }
            return Ok((false, kills, deaths));
        }

        self.players.insert(
            key,
            RegisteredPlayer {
                name: clean_name.to_string(),
                password_hash: incoming_hash,
                kills: 0,
                deaths: 0,
            },
        );
        self.save();
        Ok((true, 0, 0))
    }

    fn record_kill(&mut self, attacker_name: &str, victim_name: &str) {
        if let Some(att) = self.players.get_mut(&attacker_name.to_lowercase()) {
            att.kills += 1;
        }
        if let Some(vic) = self.players.get_mut(&victim_name.to_lowercase()) {
            vic.deaths += 1;
        }
        self.save();
    }
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug)]
pub struct ServerListEntry {
    pub addr: String,
    pub server_name: String,
    pub map_name: String,
    pub player_count: usize,
    pub max_players: usize,
    pub require_password: bool,
    pub public_in_list: bool,
    pub protocol_version: u32,
    pub online: bool,
}

pub struct ServerListPinger {
    socket: UdpSocket,
    pending: HashMap<SocketAddr, String>,
}

impl ServerListPinger {
    pub fn new() -> Result<Self, String> {
        let socket = UdpSocket::bind("0.0.0.0:0")
            .map_err(|e| format!("Pinger UDP hatası: {e}"))?;
        socket
            .set_nonblocking(true)
            .map_err(|e| format!("Pinger nonblocking hatası: {e}"))?;
        Ok(Self {
            socket,
            pending: HashMap::new(),
        })
    }

    pub fn ping_all(&mut self, addrs: &[String]) {
        self.pending.clear();
        let Ok(bytes) = serde_json::to_vec(&ClientMsg::Ping) else {
            return;
        };
        for raw in addrs {
            if let Ok(sock_addr) = raw.trim().parse::<SocketAddr>() {
                self.pending.insert(sock_addr, raw.trim().to_string());
                let _ = self.socket.send_to(&bytes, sock_addr);
            } else if let Ok(mut resolved) = std::net::ToSocketAddrs::to_socket_addrs(raw.trim()) {
                if let Some(sock_addr) = resolved.next() {
                    self.pending.insert(sock_addr, raw.trim().to_string());
                    let _ = self.socket.send_to(&bytes, sock_addr);
                }
            }
        }
    }

    pub fn poll(&self) -> Vec<ServerListEntry> {
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match self.socket.recv_from(&mut buf) {
                Ok((len, src)) => {
                    if let Ok(ServerMsg::Pong {
                        server_name,
                        map_name,
                        player_count,
                        max_players,
                        require_password,
                        public_in_list,
                        protocol_version,
                    }) = serde_json::from_slice::<ServerMsg>(&buf[..len])
                    {
                        let addr = self
                            .pending
                            .get(&src)
                            .cloned()
                            .unwrap_or_else(|| src.to_string());
                        out.push(ServerListEntry {
                            addr,
                            server_name,
                            map_name,
                            player_count,
                            max_players,
                            require_password,
                            public_in_list,
                            protocol_version,
                            online: true,
                        });
                    }
                }
                Err(_) => break,
            }
        }
        out
    }
}

struct ServerPeer {
    id: u32,
    #[allow(dead_code)]
    addr: SocketAddr,
    info: NetPlayerInfo,
    last_seen: Instant,
}

pub struct NetServer {
    #[allow(dead_code)]
    pub bind_addr: String,
    running: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

#[allow(dead_code)]
impl NetServer {
    pub fn start(port: u16) -> Result<Self, String> {
        let mut cfg = ServerConfig::load_or_create(DEFAULT_SERVER_CONFIG_PATH);
        cfg.port = port;
        Self::start_with_config(cfg, Some(PathBuf::from(DEFAULT_REGISTRY_PATH)))
    }

    pub fn start_with_config(cfg: ServerConfig, registry_path: Option<PathBuf>) -> Result<Self, String> {
        Self::start_internal(cfg, registry_path)
    }

    #[allow(dead_code)]
    pub fn start_ephemeral(port: u16) -> Result<Self, String> {
        let mut cfg = ServerConfig::default();
        cfg.port = port;
        Self::start_internal(cfg, None)
    }

    fn start_internal(cfg: ServerConfig, registry_path: Option<PathBuf>) -> Result<Self, String> {
        let bind_addr = format!("0.0.0.0:{}", cfg.port);
        let socket = UdpSocket::bind(&bind_addr)
            .map_err(|e| format!("UDP sunucu başlatılamadı ({bind_addr}): {e}"))?;
        socket
            .set_nonblocking(true)
            .map_err(|e| format!("Nonblocking ayarlanamadı: {e}"))?;

        let mut registry = PlayerRegistry::load(registry_path);
        let running = Arc::new(AtomicBool::new(true));
        let run_flag = Arc::clone(&running);

        let handle = thread::spawn(move || {
            let mut peers_by_addr: HashMap<SocketAddr, ServerPeer> = HashMap::new();
            let mut next_id: u32 = 1;
            let mut buf = [0u8; 4096];
            let mut last_snapshot = Instant::now();

            let spawn_points: [[f32; 3]; 6] = [
                [0.0, 0.0, 0.0],
                [3.2, 0.0, -3.5],
                [-3.4, 0.0, -3.2],
                [5.0, 0.0, 4.5],
                [-5.0, 0.0, 4.5],
                [0.0, 0.0, -6.0],
            ];

            while run_flag.load(Ordering::Relaxed) {
                // Drain all incoming UDP packets
                loop {
                    match socket.recv_from(&mut buf) {
                        Ok((len, src)) => {
                            let Ok(msg) = serde_json::from_slice::<ClientMsg>(&buf[..len]) else {
                                continue;
                            };
                            match msg {
                                ClientMsg::Ping => {
                                    send_server_msg(
                                        &socket,
                                        src,
                                        &ServerMsg::Pong {
                                            server_name: cfg.server_name.clone(),
                                            map_name: cfg.map_name.clone(),
                                            player_count: peers_by_addr.len(),
                                            max_players: cfg.max_players,
                                            require_password: cfg.require_password,
                                            public_in_list: cfg.public_in_list,
                                            protocol_version: PROTOCOL_VERSION,
                                        },
                                    );
                                }
                                ClientMsg::CheckAccount { name, client_version } => {
                                    if client_version != PROTOCOL_VERSION {
                                        send_server_msg(
                                            &socket,
                                            src,
                                            &ServerMsg::JoinRejected {
                                                reason: format!(
                                                    "Eski veya uyumsuz oyun sürümü! (İstemci v{client_version}, Sunucu v{PROTOCOL_VERSION})"
                                                ),
                                            },
                                        );
                                        continue;
                                    }
                                    let clean_name: String = if name.trim().is_empty() {
                                        "Oyuncu".to_string()
                                    } else {
                                        name.trim().chars().take(20).collect()
                                    };
                                    let status = registry.check_account(&clean_name);
                                    send_server_msg(
                                        &socket,
                                        src,
                                        &ServerMsg::AccountStatus {
                                            name: clean_name,
                                            exists: status.is_some(),
                                            has_password: status.unwrap_or(false),
                                            require_password: cfg.require_password,
                                        },
                                    );
                                }
                                ClientMsg::Join { name, password, client_version } => {
                                    if client_version != PROTOCOL_VERSION {
                                        send_server_msg(
                                            &socket,
                                            src,
                                            &ServerMsg::JoinRejected {
                                                reason: format!(
                                                    "Eski veya uyumsuz oyun sürümü! (İstemci v{client_version}, Sunucu v{PROTOCOL_VERSION})"
                                                ),
                                            },
                                        );
                                        continue;
                                    }
                                    let clean_name: String = if name.trim().is_empty() {
                                        format!("Oyuncu_{next_id}")
                                    } else {
                                        name.trim().chars().take(20).collect()
                                    };

                                    if !peers_by_addr.contains_key(&src) && peers_by_addr.len() >= cfg.max_players {
                                        send_server_msg(
                                            &socket,
                                            src,
                                            &ServerMsg::JoinRejected {
                                                reason: format!("Sunucu dolu! ({}/{})", peers_by_addr.len(), cfg.max_players),
                                            },
                                        );
                                        continue;
                                    }

                                    // Prevent duplicate active sessions with the same name from another address
                                    let name_taken_online = peers_by_addr.iter().any(|(addr, p)| {
                                        *addr != src && p.info.name.eq_ignore_ascii_case(&clean_name)
                                    });
                                    if name_taken_online {
                                        send_server_msg(
                                            &socket,
                                            src,
                                            &ServerMsg::JoinRejected {
                                                reason: "Bu isimle başka bir oyuncu şu an oyunda!".to_string(),
                                            },
                                        );
                                        continue;
                                    }

                                    let (pid, sp, registered_new) = if let Some(existing) = peers_by_addr.get_mut(&src) {
                                        existing.last_seen = Instant::now();
                                        (existing.id, existing.info.pos, false)
                                    } else {
                                        let auth_res = if !cfg.require_password && password.trim().is_empty() {
                                            let key = clean_name.to_lowercase();
                                            if let Some(rec) = registry.players.get(&key) {
                                                Ok((false, rec.kills, rec.deaths))
                                            } else {
                                                registry.authenticate_or_register(&clean_name, "")
                                            }
                                        } else {
                                            registry.authenticate_or_register(&clean_name, &password)
                                        };
                                        match auth_res {
                                            Ok((is_new, saved_kills, saved_deaths)) => {
                                                let id = next_id;
                                                next_id += 1;
                                                let sp = spawn_points[((id - 1) as usize) % spawn_points.len()];
                                                peers_by_addr.insert(
                                                    src,
                                                    ServerPeer {
                                                        id,
                                                        addr: src,
                                                        info: NetPlayerInfo {
                                                            id,
                                                            name: clean_name.clone(),
                                                            pos: sp,
                                                            yaw: 0.0,
                                                            pitch: 0.0,
                                                            weapon_idx: 0,
                                                            anim: "Idle".to_string(),
                                                            hp: 100.0,
                                                            max_hp: 100.0,
                                                            alive: true,
                                                            kills: saved_kills,
                                                            deaths: saved_deaths,
                                                        },
                                                        last_seen: Instant::now(),
                                                    },
                                                );
                                                println!(
                                                    "[JOIN] {} (id={}) {}",
                                                    clean_name,
                                                    id,
                                                    if is_new { "[YENİ KAYIT]" } else { "[KAYITLI]" }
                                                );
                                                let join_msg = ServerMsg::Chat {
                                                    sender_id: 0,
                                                    sender_name: "Sistem".to_string(),
                                                    text: format!("{clean_name} oyuna katıldı."),
                                                    system: true,
                                                };
                                                for (&addr, peer) in &peers_by_addr {
                                                    if peer.id != id {
                                                        send_server_msg(&socket, addr, &join_msg);
                                                    }
                                                }
                                                (id, sp, is_new)
                                            }
                                            Err(reason) => {
                                                send_server_msg(&socket, src, &ServerMsg::JoinRejected { reason });
                                                continue;
                                            }
                                        }
                                    };
                                    send_server_msg(
                                        &socket,
                                        src,
                                        &ServerMsg::Welcome {
                                            your_id: pid,
                                            spawn_pos: sp,
                                            registered_new,
                                            map_name: cfg.map_name.clone(),
                                            server_name: cfg.server_name.clone(),
                                        },
                                    );
                                    broadcast_snapshot(&socket, &peers_by_addr);
                                }
                                ClientMsg::State { pos, yaw, pitch, weapon_idx, anim } => {
                                    if let Some(p) = peers_by_addr.get_mut(&src) {
                                        let weapon_changed = p.info.weapon_idx != weapon_idx;
                                        p.info.pos = pos;
                                        p.info.yaw = yaw;
                                        p.info.pitch = pitch;
                                        p.info.weapon_idx = weapon_idx;
                                        p.info.anim = anim;
                                        p.last_seen = Instant::now();
                                        if weapon_changed {
                                            broadcast_snapshot(&socket, &peers_by_addr);
                                        }
                                    }
                                }
                                ClientMsg::Shoot { origin, dir, weapon_idx } => {
                                    if let Some(p) = peers_by_addr.get_mut(&src) {
                                        p.last_seen = Instant::now();
                                        let sid = p.id;
                                        let pkt = ServerMsg::PlayerShot {
                                            shooter_id: sid,
                                            origin,
                                            dir,
                                            weapon_idx,
                                        };
                                        for (&addr, peer) in &peers_by_addr {
                                            if peer.id != sid {
                                                send_server_msg(&socket, addr, &pkt);
                                            }
                                        }
                                    }
                                }
                                ClientMsg::Hit {
                                    target_id,
                                    damage,
                                    headshot,
                                    weapon,
                                } => {
                                    let Some((attacker_id, attacker_name)) =
                                        peers_by_addr.get(&src).map(|p| (p.id, p.info.name.clone()))
                                    else {
                                        continue;
                                    };
                                    if attacker_id == target_id {
                                        continue;
                                    }
                                    let clamped_dmg = damage.clamp(1.0, 150.0);
                                    let mut kill_info: Option<(String, u32)> = None;
                                    let mut dmg_event: Option<ServerMsg> = None;

                                    for peer in peers_by_addr.values_mut() {
                                        if peer.id == target_id && peer.info.alive {
                                            peer.info.hp = (peer.info.hp - clamped_dmg).max(0.0);
                                            let new_hp = peer.info.hp;
                                            dmg_event = Some(ServerMsg::Damaged {
                                                target_id,
                                                attacker_id,
                                                damage: clamped_dmg,
                                                new_hp,
                                                headshot,
                                            });
                                            if new_hp <= 0.0 {
                                                peer.info.alive = false;
                                                peer.info.deaths += 1;
                                                kill_info = Some((peer.info.name.clone(), target_id));
                                            }
                                            break;
                                        }
                                    }

                                    if let Some(ev) = dmg_event {
                                        for &addr in peers_by_addr.keys() {
                                            send_server_msg(&socket, addr, &ev);
                                        }
                                    }
                                    if let Some((victim_name, victim_id)) = kill_info {
                                        if let Some(att) = peers_by_addr.get_mut(&src) {
                                            att.info.kills += 1;
                                        }
                                        registry.record_kill(&attacker_name, &victim_name);
                                        let kev = ServerMsg::Kill {
                                            attacker_name,
                                            victim_name,
                                            victim_id,
                                            weapon,
                                            headshot,
                                        };
                                        for &addr in peers_by_addr.keys() {
                                            send_server_msg(&socket, addr, &kev);
                                        }
                                        broadcast_snapshot(&socket, &peers_by_addr);
                                    }
                                }
                                ClientMsg::Chat { text } => {
                                    if let Some(p) = peers_by_addr.get_mut(&src) {
                                        p.last_seen = Instant::now();
                                        let clean_text: String = text.trim().chars().take(160).collect();
                                        if !clean_text.is_empty() {
                                            println!("[CHAT] {}: {}", p.info.name, clean_text);
                                            let pkt = ServerMsg::Chat {
                                                sender_id: p.id,
                                                sender_name: p.info.name.clone(),
                                                text: clean_text,
                                                system: false,
                                            };
                                            for &addr in peers_by_addr.keys() {
                                                send_server_msg(&socket, addr, &pkt);
                                            }
                                        }
                                    }
                                }
                                ClientMsg::Respawn => {
                                    if let Some(p) = peers_by_addr.get_mut(&src) {
                                        let sp = spawn_points[((p.id - 1) as usize) % spawn_points.len()];
                                        p.info.hp = p.info.max_hp;
                                        p.info.alive = true;
                                        p.info.pos = sp;
                                        p.last_seen = Instant::now();
                                    }
                                    broadcast_snapshot(&socket, &peers_by_addr);
                                }
                                ClientMsg::Leave => {
                                    if let Some(left) = peers_by_addr.remove(&src) {
                                        let ev = ServerMsg::PlayerLeft {
                                            id: left.id,
                                            name: left.info.name,
                                        };
                                        for &addr in peers_by_addr.keys() {
                                            send_server_msg(&socket, addr, &ev);
                                        }
                                        broadcast_snapshot(&socket, &peers_by_addr);
                                    }
                                }
                            }
                        }
                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                        Err(_) => break,
                    }
                }

                // Timeout stale peers (> 10s without packet)
                let now = Instant::now();
                let stale: Vec<SocketAddr> = peers_by_addr
                    .iter()
                    .filter(|(_, p)| now.duration_since(p.last_seen) > Duration::from_secs(10))
                    .map(|(&a, _)| a)
                    .collect();
                for addr in stale {
                    if let Some(left) = peers_by_addr.remove(&addr) {
                        let ev = ServerMsg::PlayerLeft {
                            id: left.id,
                            name: left.info.name,
                        };
                        for &a in peers_by_addr.keys() {
                            send_server_msg(&socket, a, &ev);
                        }
                    }
                }

                // 30 Hz world snapshot broadcast
                if now.duration_since(last_snapshot) >= Duration::from_millis(33) {
                    last_snapshot = now;
                    if !peers_by_addr.is_empty() {
                        broadcast_snapshot(&socket, &peers_by_addr);
                    }
                }

                thread::sleep(Duration::from_millis(4));
            }
        });

        Ok(Self {
            bind_addr,
            running,
            handle: Some(handle),
        })
    }

    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for NetServer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn send_server_msg(socket: &UdpSocket, addr: SocketAddr, msg: &ServerMsg) {
    if let Ok(bytes) = serde_json::to_vec(msg) {
        let _ = socket.send_to(&bytes, addr);
    }
}

fn broadcast_snapshot(socket: &UdpSocket, peers: &HashMap<SocketAddr, ServerPeer>) {
    let mut players: Vec<NetPlayerInfo> = peers.values().map(|p| p.info.clone()).collect();
    players.sort_by_key(|p| p.id);
    let snap = ServerMsg::Snapshot { players };
    if let Ok(bytes) = serde_json::to_vec(&snap) {
        for &addr in peers.keys() {
            let _ = socket.send_to(&bytes, addr);
        }
    }
}

// ---------------------------------------------------------------------------
// Non-blocking UDP Multiplayer Client
// ---------------------------------------------------------------------------

pub struct NetClient {
    socket: UdpSocket,
    #[allow(dead_code)]
    pub server_addr: String,
    pub local_id: Option<u32>,
    pub local_name: String,
    pub local_password: String,
    pub account_checked: bool,
    pub join_requested: bool,
    pub rejected: bool,
    pub players: Vec<NetPlayerInfo>,
    last_state_send: Instant,
    last_join_retry: Instant,
}

impl NetClient {
    fn open_socket(server_addr: &str) -> Result<UdpSocket, String> {
        let socket = UdpSocket::bind("0.0.0.0:0")
            .map_err(|e| format!("UDP istemci soketi açılamadı: {e}"))?;
        socket
            .connect(server_addr)
            .map_err(|e| format!("Sunucuya bağlanılamadı ({server_addr}): {e}"))?;
        socket
            .set_nonblocking(true)
            .map_err(|e| format!("Nonblocking ayarlanamadı: {e}"))?;
        Ok(socket)
    }

    pub fn connect(server_addr: &str, player_name: &str, password: &str) -> Result<Self, String> {
        let socket = Self::open_socket(server_addr)?;
        let client = Self {
            socket,
            server_addr: server_addr.to_string(),
            local_id: None,
            local_name: player_name.trim().to_string(),
            local_password: password.trim().to_string(),
            account_checked: true,
            join_requested: true,
            rejected: false,
            players: Vec::new(),
            last_state_send: Instant::now() - Duration::from_secs(1),
            last_join_retry: Instant::now(),
        };
        client.send(&ClientMsg::Join {
            name: client.local_name.clone(),
            password: client.local_password.clone(),
            client_version: PROTOCOL_VERSION,
        });
        Ok(client)
    }

    /// Connects to the server and asks whether `player_name` is already registered before joining.
    pub fn connect_probe(server_addr: &str, player_name: &str) -> Result<Self, String> {
        let socket = Self::open_socket(server_addr)?;
        let client = Self {
            socket,
            server_addr: server_addr.to_string(),
            local_id: None,
            local_name: player_name.trim().to_string(),
            local_password: String::new(),
            account_checked: false,
            join_requested: false,
            rejected: false,
            players: Vec::new(),
            last_state_send: Instant::now() - Duration::from_secs(1),
            last_join_retry: Instant::now(),
        };
        client.send(&ClientMsg::CheckAccount {
            name: client.local_name.clone(),
            client_version: PROTOCOL_VERSION,
        });
        Ok(client)
    }

    pub fn submit_join(&mut self, player_name: &str, password: &str) {
        self.local_name = player_name.trim().to_string();
        self.local_password = password.trim().to_string();
        self.join_requested = true;
        self.rejected = false;
        self.last_join_retry = Instant::now();
        self.send(&ClientMsg::Join {
            name: self.local_name.clone(),
            password: self.local_password.clone(),
            client_version: PROTOCOL_VERSION,
        });
    }

    fn send(&self, msg: &ClientMsg) {
        if let Ok(bytes) = serde_json::to_vec(msg) {
            let _ = self.socket.send(&bytes);
        }
    }

    pub fn send_state_throttled(&mut self, pos: [f32; 3], yaw: f32, pitch: f32, weapon_idx: u8, anim: &str) {
        if self.rejected {
            return;
        }
        let now = Instant::now();
        if !self.join_requested {
            if !self.account_checked && now.duration_since(self.last_join_retry) >= Duration::from_millis(500) {
                self.last_join_retry = now;
                self.send(&ClientMsg::CheckAccount {
                    name: self.local_name.clone(),
                    client_version: PROTOCOL_VERSION,
                });
            }
            return;
        }
        if self.local_id.is_none() && now.duration_since(self.last_join_retry) >= Duration::from_millis(500) {
            self.last_join_retry = now;
            self.send(&ClientMsg::Join {
                name: self.local_name.clone(),
                password: self.local_password.clone(),
                client_version: PROTOCOL_VERSION,
            });
            return;
        }
        if now.duration_since(self.last_state_send) >= Duration::from_millis(33) {
            self.last_state_send = now;
            self.send(&ClientMsg::State {
                pos,
                yaw,
                pitch,
                weapon_idx,
                anim: anim.to_string(),
            });
        }
    }

    pub fn send_state_now(&mut self, pos: [f32; 3], yaw: f32, pitch: f32, weapon_idx: u8, anim: &str) {
        if self.local_id.is_none() {
            return;
        }
        self.last_state_send = Instant::now();
        self.send(&ClientMsg::State {
            pos,
            yaw,
            pitch,
            weapon_idx,
            anim: anim.to_string(),
        });
    }

    pub fn send_shoot(&self, origin: [f32; 3], dir: [f32; 3], weapon_idx: u8) {
        self.send(&ClientMsg::Shoot {
            origin,
            dir,
            weapon_idx,
        });
    }

    pub fn send_hit(&self, target_id: u32, damage: f32, headshot: bool, weapon: &str) {
        self.send(&ClientMsg::Hit {
            target_id,
            damage,
            headshot,
            weapon: weapon.to_string(),
        });
    }

    pub fn send_chat(&self, text: &str) {
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            self.send(&ClientMsg::Chat {
                text: trimmed.chars().take(160).collect(),
            });
        }
    }

    pub fn send_respawn(&self) {
        self.send(&ClientMsg::Respawn);
    }

    pub fn send_leave(&self) {
        self.send(&ClientMsg::Leave);
    }

    pub fn poll(&mut self) -> Vec<NetEvent> {
        let mut events = Vec::new();
        let mut buf = [0u8; 8192];

        loop {
            match self.socket.recv(&mut buf) {
                Ok(len) => {
                    let Ok(msg) = serde_json::from_slice::<ServerMsg>(&buf[..len]) else {
                        continue;
                    };
                    match msg {
                        ServerMsg::AccountStatus {
                            name,
                            exists,
                            has_password,
                            require_password,
                        } => {
                            if !self.account_checked {
                                self.account_checked = true;
                                events.push(NetEvent::AccountStatus {
                                    name,
                                    exists,
                                    has_password,
                                    require_password,
                                });
                            }
                        }
                        ServerMsg::Welcome {
                            your_id,
                            spawn_pos,
                            registered_new,
                            map_name,
                            server_name,
                        } => {
                            let first = self.local_id.is_none();
                            self.local_id = Some(your_id);
                            if first {
                                events.push(NetEvent::Connected {
                                    your_id,
                                    spawn_pos,
                                    registered_new,
                                    map_name,
                                    server_name,
                                });
                            }
                        }
                        ServerMsg::JoinRejected { reason } => {
                            self.rejected = true;
                            events.push(NetEvent::JoinRejected(reason));
                        }
                        ServerMsg::Snapshot { players } => {
                            self.players = players.clone();
                            events.push(NetEvent::Snapshot(players));
                        }
                        ServerMsg::PlayerShot {
                            shooter_id,
                            origin,
                            dir,
                            weapon_idx,
                        } => {
                            if Some(shooter_id) != self.local_id {
                                events.push(NetEvent::RemoteShot {
                                    shooter_id,
                                    origin,
                                    dir,
                                    weapon_idx,
                                });
                            }
                        }
                        ServerMsg::Damaged {
                            target_id,
                            damage,
                            new_hp,
                            headshot,
                            ..
                        } => {
                            if Some(target_id) == self.local_id {
                                events.push(NetEvent::LocalDamaged {
                                    new_hp,
                                    damage,
                                    headshot,
                                });
                            } else {
                                events.push(NetEvent::RemoteDamaged {
                                    target_id,
                                    damage,
                                    new_hp,
                                    headshot,
                                });
                            }
                        }
                        ServerMsg::Kill {
                            attacker_name,
                            victim_name,
                            victim_id,
                            weapon,
                            headshot,
                        } => {
                            let tag = if headshot { " [KAFADAN]" } else { "" };
                            let text = format!("{attacker_name}  [{weapon}{tag}]  {victim_name}");
                            events.push(NetEvent::KillFeed {
                                text,
                                victim_is_local: Some(victim_id) == self.local_id,
                            });
                        }
                        ServerMsg::Chat {
                            sender_name,
                            text,
                            system,
                            ..
                        } => {
                            events.push(NetEvent::Chat {
                                sender_name,
                                text,
                                system,
                            });
                        }
                        ServerMsg::PlayerLeft { name, .. } => {
                            events.push(NetEvent::Notice(format!("{name} oyundan ayrıldı")));
                        }
                        ServerMsg::Pong { .. } => {}
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
        events
    }
}

impl Drop for NetClient {
    fn drop(&mut self) {
        self.send_leave();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn udp_host_and_two_clients_pvp_flow() {
        // Bind to an ephemeral high test port
        let port = 17789;
        let mut server = NetServer::start_ephemeral(port).expect("Server should start");
        let addr = format!("127.0.0.1:{port}");

        let mut c1 = NetClient::connect(&addr, "Alpha", "1234").expect("C1 connect");
        let mut c2 = NetClient::connect(&addr, "Bravo", "5678").expect("C2 connect");

        // Wait for Welcome + Snapshot
        let mut c1_id = None;
        let mut c2_id = None;
        for _ in 0..40 {
            for ev in c1.poll() {
                if let NetEvent::Connected { your_id, .. } = ev {
                    c1_id = Some(your_id);
                }
            }
            for ev in c2.poll() {
                if let NetEvent::Connected { your_id, .. } = ev {
                    c2_id = Some(your_id);
                }
            }
            if c1_id.is_some() && c2_id.is_some() {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        let id1 = c1_id.expect("C1 welcomed");
        let id2 = c2_id.expect("C2 welcomed");
        assert_ne!(id1, id2);

        // Chat flow: Alpha sends a chat message and Bravo receives it
        c1.send_chat("Selam!");
        let mut got_chat = false;
        for _ in 0..30 {
            for ev in c2.poll() {
                if let NetEvent::Chat { sender_name, text, system } = ev {
                    if !system && sender_name == "Alpha" && text == "Selam!" {
                        got_chat = true;
                    }
                }
            }
            if got_chat {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        assert!(got_chat, "Bravo should receive Alpha's chat message");

        // Alpha shoots Bravo twice in the head (68 * 2 = 136 -> Kill!)
        c1.send_hit(id2, 68.0, true, "AK-47");
        c1.send_hit(id2, 68.0, true, "AK-47");

        let mut got_damage = false;
        let mut got_kill = false;
        for _ in 0..40 {
            for ev in c2.poll() {
                match ev {
                    NetEvent::LocalDamaged { new_hp, headshot, .. } => {
                        assert!(headshot);
                        if new_hp <= 0.0 {
                            got_damage = true;
                        }
                    }
                    NetEvent::KillFeed { victim_is_local, .. } => {
                        if victim_is_local {
                            got_kill = true;
                        }
                    }
                    _ => {}
                }
            }
            if got_damage && got_kill {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        assert!(got_damage, "Bravo should receive lethal damage");
        assert!(got_kill, "Bravo should receive kill feed event");

        drop(c1);
        drop(c2);
        server.stop();
    }

    #[test]
    fn player_registry_persists_and_enforces_password() {
        let temp_path = std::env::temp_dir().join("kora_test_players_registry.json");
        let _ = fs::remove_file(&temp_path);

        let port = 17790;
        let mut server = NetServer::start_with_registry(port, Some(temp_path.clone())).expect("Server start");
        let addr = format!("127.0.0.1:{port}");

        // 1. Register new player "Ibrahim" with password "gizli"
        let mut c1 = NetClient::connect(&addr, "Ibrahim", "gizli").expect("C1 connect");
        let mut registered = false;
        for _ in 0..40 {
            for ev in c1.poll() {
                if let NetEvent::Connected { registered_new, .. } = ev {
                    registered = registered_new;
                }
            }
            if registered {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        assert!(registered, "First join should register Ibrahim");
        drop(c1);
        thread::sleep(Duration::from_millis(40));

        // 2. Try joining with wrong password -> rejected
        let mut c_bad = NetClient::connect(&addr, "Ibrahim", "yanlis").expect("Bad connect");
        let mut rejected = false;
        for _ in 0..40 {
            for ev in c_bad.poll() {
                if let NetEvent::JoinRejected(_) = ev {
                    rejected = true;
                }
            }
            if rejected {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        assert!(rejected, "Wrong password must be rejected");
        drop(c_bad);

        server.stop();
        assert!(temp_path.exists(), "Registry JSON file should be persisted");
        let _ = fs::remove_file(&temp_path);
    }

    #[test]
    fn probe_account_status_before_register_and_login() {
        let port = 17791;
        let mut server = NetServer::start_ephemeral(port).expect("Server start");
        let addr = format!("127.0.0.1:{port}");

        // 1. Probe unregistered user -> exists: false
        let mut c1 = NetClient::connect_probe(&addr, "YeniOyuncu").expect("Probe 1");
        let mut exists_first = None;
        for _ in 0..40 {
            for ev in c1.poll() {
                if let NetEvent::AccountStatus { exists, .. } = ev {
                    exists_first = Some(exists);
                }
            }
            if exists_first.is_some() {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        assert_eq!(exists_first, Some(false));

        // 2. Submit registration join
        c1.submit_join("YeniOyuncu", "sifre123");
        let mut connected = false;
        for _ in 0..40 {
            for ev in c1.poll() {
                if let NetEvent::Connected { registered_new, .. } = ev {
                    assert!(registered_new);
                    connected = true;
                }
            }
            if connected {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        assert!(connected);
        drop(c1);
        thread::sleep(Duration::from_millis(40));

        // 3. Probe again -> exists: true, has_password: true
        let mut c2 = NetClient::connect_probe(&addr, "YeniOyuncu").expect("Probe 2");
        let mut status_second = None;
        for _ in 0..40 {
            for ev in c2.poll() {
                if let NetEvent::AccountStatus { exists, has_password, .. } = ev {
                    status_second = Some((exists, has_password));
                }
            }
            if status_second.is_some() {
                break;
            }
            thread::sleep(Duration::from_millis(15));
        }
        assert_eq!(status_second, Some((true, true)));
        drop(c2);
        server.stop();
    }
}
