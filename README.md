# KORA Dedicated Server

KORA oyunu için bağımsız, hafif UDP dedicated server. Oyun istemcisi/grafik/ses bağımlılıkları içermez; yalnızca `serde` ve `serde_json` kullanır.

## Çalıştırma

```bash
cargo run --release -- --port 7777
```

Seçenekler:
- `-p`, `--port <PORT>`: Dinlenecek UDP portu (varsayılan: `7777`)
- `-h`, `--help`: Yardım mesajını gösterir

Sunucu çalışırken terminalden `quit`, `exit`, `stop` veya `q` yazarak ya da `Ctrl+C` ile durdurabilirsiniz.

## Test

```bash
cargo test
```
