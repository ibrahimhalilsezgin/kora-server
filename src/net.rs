use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{SocketAddr, UdpSocket};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub const DEFAULT_PORT: u16 = 7777;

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
    Join { name: String },
    State { pos: [f32; 3], yaw: f32, pitch: f32, weapon_idx: u8, anim: String },
    Shoot { origin: [f32; 3], dir: [f32; 3], weapon_idx: u8 },
    Hit { target_id: u32, damage: f32, headshot: bool, weapon: String },
    Respawn,
    Leave,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ServerMsg {
    Welcome { your_id: u32, spawn_pos: [f32; 3] },
    Snapshot { players: Vec<NetPlayerInfo> },
    PlayerShot { shooter_id: u32, origin: [f32; 3], dir: [f32; 3], weapon_idx: u8 },
    Damaged { target_id: u32, attacker_id: u32, damage: f32, new_hp: f32, headshot: bool },
    Kill { attacker_name: String, victim_name: String, victim_id: u32, weapon: String, headshot: bool },
    PlayerLeft { id: u32, name: String },
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub enum NetEvent {
    Connected { your_id: u32, spawn_pos: [f32; 3] },
    Snapshot(Vec<NetPlayerInfo>),
    RemoteShot { shooter_id: u32, origin: [f32; 3], dir: [f32; 3], weapon_idx: u8 },
    LocalDamaged { new_hp: f32, damage: f32, headshot: bool },
    KillFeed { text: String, victim_is_local: bool },
    Notice(String),
}

// ---------------------------------------------------------------------------
// Embedded Lightweight Authoritative UDP Host Server (runs in background thread)
// ---------------------------------------------------------------------------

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

impl NetServer {
    pub fn start(port: u16) -> Result<Self, String> {
        let bind_addr = format!("0.0.0.0:{port}");
        let socket = UdpSocket::bind(&bind_addr)
            .map_err(|e| format!("UDP sunucu başlatılamadı ({bind_addr}): {e}"))?;
        socket
            .set_nonblocking(true)
            .map_err(|e| format!("Nonblocking ayarlanamadı: {e}"))?;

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
                                ClientMsg::Join { name } => {
                                    let clean_name = if name.trim().is_empty() {
                                        format!("Oyuncu_{next_id}")
                                    } else {
                                        name.trim().chars().take(20).collect()
                                    };
                                    let (pid, sp) = if let Some(existing) = peers_by_addr.get_mut(&src) {
                                        existing.info.name = clean_name;
                                        existing.last_seen = Instant::now();
                                        (existing.id, existing.info.pos)
                                    } else {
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
                                                    name: clean_name,
                                                    pos: sp,
                                                    yaw: 0.0,
                                                    pitch: 0.0,
                                                    weapon_idx: 0,
                                                    anim: "Idle".to_string(),
                                                    hp: 100.0,
                                                    max_hp: 100.0,
                                                    alive: true,
                                                    kills: 0,
                                                    deaths: 0,
                                                },
                                                last_seen: Instant::now(),
                                            },
                                        );
                                        (id, sp)
                                    };
                                    send_server_msg(&socket, src, &ServerMsg::Welcome { your_id: pid, spawn_pos: sp });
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
    pub players: Vec<NetPlayerInfo>,
    last_state_send: Instant,
    last_join_retry: Instant,
}

impl NetClient {
    pub fn connect(server_addr: &str, player_name: &str) -> Result<Self, String> {
        let socket = UdpSocket::bind("0.0.0.0:0")
            .map_err(|e| format!("UDP istemci soketi açılamadı: {e}"))?;
        socket
            .connect(server_addr)
            .map_err(|e| format!("Sunucuya bağlanılamadı ({server_addr}): {e}"))?;
        socket
            .set_nonblocking(true)
            .map_err(|e| format!("Nonblocking ayarlanamadı: {e}"))?;

        let client = Self {
            socket,
            server_addr: server_addr.to_string(),
            local_id: None,
            local_name: player_name.trim().to_string(),
            players: Vec::new(),
            last_state_send: Instant::now() - Duration::from_secs(1),
            last_join_retry: Instant::now(),
        };
        client.send(&ClientMsg::Join {
            name: client.local_name.clone(),
        });
        Ok(client)
    }

    fn send(&self, msg: &ClientMsg) {
        if let Ok(bytes) = serde_json::to_vec(msg) {
            let _ = self.socket.send(&bytes);
        }
    }

    pub fn send_state_throttled(&mut self, pos: [f32; 3], yaw: f32, pitch: f32, weapon_idx: u8, anim: &str) {
        let now = Instant::now();
        if self.local_id.is_none() && now.duration_since(self.last_join_retry) >= Duration::from_millis(500) {
            self.last_join_retry = now;
            self.send(&ClientMsg::Join {
                name: self.local_name.clone(),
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
                        ServerMsg::Welcome { your_id, spawn_pos } => {
                            let first = self.local_id.is_none();
                            self.local_id = Some(your_id);
                            if first {
                                events.push(NetEvent::Connected { your_id, spawn_pos });
                            }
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
                        ServerMsg::PlayerLeft { name, .. } => {
                            events.push(NetEvent::Notice(format!("{name} oyundan ayrıldı")));
                        }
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
        let mut server = NetServer::start(port).expect("Server should start");
        let addr = format!("127.0.0.1:{port}");

        let mut c1 = NetClient::connect(&addr, "Alpha").expect("C1 connect");
        let mut c2 = NetClient::connect(&addr, "Bravo").expect("C2 connect");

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
}
