# prox

## Penggunaan CLI

```text
Usage: prox [OPTIONS]

Options:
  -c, --config <PATH>  Path ke file konfigurasi [default: config.toml]
      --check          Validasi konfigurasi beserta asset, lalu keluar
  -h, --help           Tampilkan bantuan
  -V, --version        Tampilkan versi
```

Contoh:

```bash
# Jalankan dengan config default (config.toml di direktori kerja)
prox

# Jalankan dengan file konfigurasi lain
prox --config config.docker.toml
prox -c /etc/prox/config.toml

# Validasi konfigurasi tanpa membuka port atau menjalankan health check
prox --check --config config.toml
```

`--check` memvalidasi isi TOML beserta file yang direferensikan: sertifikat & private key TLS (termasuk SNI), `backend_ca_cert`, `error_pages`, serta header global, header route, dan `response_headers`. Proses tidak membuka listener dan tidak menjalankan health check. Jika validasi gagal, program keluar dengan exit code bukan `0`.

## Konfigurasi

Secara default file dibaca dari `config.toml` di direktori kerja, atau dari path yang diberikan lewat `--config`. Minimal harus ada `[config.l4]` atau `[config.l7]`.

## `[config.l4]`

Proxy TCP level 4. Meneruskan koneksi mentah ke backend tanpa membaca HTTP.

| Field                           | Default       | Keterangan                                                                           |
| :------------------------------ | :------------ | :----------------------------------------------------------------------------------- |
| `listen_addr`                   | wajib         | Alamat bind untuk menerima koneksi TCP.                                              |
| `backends`                      | wajib         | Daftar `host:port` backend (tidak boleh kosong).                                     |
| `backup_backends`               | kosong        | Backend cadangan kalau semua backend utama down.                                     |
| `backend_weights`               | kosong        | Bobot per backend (default `1`, harus lebih dari `0`).                               |
| `balance`                       | `round_robin` | Strategi pilih backend: `round_robin` atau `least_conn`.                             |
| `timeout_ms`                    | `2000`        | Batas waktu koneksi TCP dan health check ke tiap backend (ms, harus lebih dari `0`). |
| `interval_health`               | `5`           | Jeda health check (detik).                                                           |
| `graceful_shutdown_timeout_sec` | `10`          | Batas tunggu koneksi aktif saat shutdown (detik, harus lebih dari `0`).              |

- Health check ngecek koneksi TCP ke backend utama dan cadangan tiap 5 detik. Backend utama yang sehat selalu didahulukan; cadangan dipakai kalau semua utama gagal, lalu balik lagi ke utama kalau udah pulih.
- Kalau semua backend terdeteksi down, proxy tetap coba konek sekali sebelum nutup koneksi klien.

## `[config.l7]`

Proxy HTTP level 7 dengan routing, retry, rate limit, dan TLS opsional.
Listener HTTPS menerima HTTP/2 melalui ALPN dan tetap menerima HTTP/1.1.
Listener tanpa TLS memakai HTTP/1.1.

| Field                           | Default       | Keterangan                                                                                                               |
| :------------------------------ | :------------ | :----------------------------------------------------------------------------------------------------------------------- |
| `listen_addr`                   | wajib         | Alamat bind untuk koneksi HTTP/HTTPS.                                                                                    |
| `backends`                      | wajib         | Daftar `host:port`, `http://host:port`, atau `https://host:port` untuk pool fallback (default HTTP, tidak boleh kosong). |
| `backup_backends`               | kosong        | Backend cadangan di pool fallback saat utama down atau cooldown.                                                         |
| `backend_weights`               | kosong        | Bobot per backend (default `1`, harus lebih dari `0`).                                                                   |
| `balance`                       | `round_robin` | Strategi pool fallback: `round_robin` atau `least_conn`.                                                                 |
| `timeout_ms`                    | `2000`        | Batas waktu satu request dan health check ke pool fallback (ms, harus lebih dari `0`).                                   |
| `max_attempt`                   | `2`           | Maksimal percobaan ke pool fallback (harus lebih dari `0`). Retry cuma untuk `GET`, `HEAD`, `OPTIONS` tanpa body.        |
| `routes`                        | kosong        | Daftar route (`[[config.l7.routes]]`).                                                                                   |
| `headers`                       | kosong        | Header tambahan untuk request ke pool fallback.                                                                          |
| `rate_limit`                    | nonaktif      | Rate limit global per IP klien.                                                                                          |
| `circuit_breaker`               | nonaktif      | Circuit breaker per backend di pool fallback (`[config.l7.circuit_breaker]`).                                            |
| `error_pages`                   | kosong        | File HTML custom untuk error buatan proxy (`[config.l7.error_pages]`).                                                   |
| `tls`                           | nonaktif      | Aktifkan HTTPS di listener; tanpa ini cuma HTTP biasa.                                                                   |
| `backend_ca_cert`               | tidak ada     | Path file CA PEM tambahan untuk verifikasi backend HTTPS.                                                                |
| `max_connections`               | `1024`        | Maksimal koneksi aktif bersamaan; sisanya antre sampai ada slot kosong.                                                  |
| `max_body_bytes`                | `10485760`    | Batas ukuran body request dalam byte (10 MiB, harus lebih dari `0`).                                                     |
| `interval_health`               | `5`           | Jeda health check (detik).                                                                                               |
| `health_path`                   | `/`           | Path `GET` health check untuk pool fallback dan default route (harus balas `200`).                                       |
| `graceful_shutdown_timeout_sec` | `10`          | Batas tunggu koneksi aktif saat shutdown (detik, harus lebih dari `0`).                                                  |

- Health check mengirim `GET /` tiap 5 detik ke pool fallback (utama & cadangan) dan tiap pool route. Cuma status `200` yang dianggap sehat.
- Backend utama yang sehat dan nggak lagi cooldown selalu diprioritaskan. Cadangan dipakai saat utama down/cooldown, lalu balik ke utama kalau udah pulih.
- Kalau semua backend down, proxy tetap coba salah satunya asal circuit breaker-nya nggak lagi cooldown.
- Request gagal karena error koneksi/timeout di-retry ke backend lain jika metodenya idempotent, body kosong, dan jatah `max_attempt` masih ada.
- Respons sukses dari backend ditambah header `x-proxy: prox`.
- Load balancing:
  - `round_robin`: bobot `3` dapat 3x porsi dibanding bobot `1` di tier yang sama.
  - `least_conn`: membandingkan jumlah koneksi aktif terhadap bobot.
  - Contoh: `backup_backends = ["127.0.0.1:3003"]` dan `backend_weights = { "127.0.0.1:3001" = 3, "127.0.0.1:3002" = 1 }`.
- Alamat di `backend_weights` harus ada di daftar utama atau cadangan dan nggak boleh duplikat antar daftar (aturan sama berlaku di `[config.l4]` dan `[[config.l7.routes]]`).
- Body request di-streaming dan dibatasi `max_body_bytes`. `Content-Length` kebesaran langsung balas `413`; kalau lewat saat streaming, proxy balas `413` selama respons backend belum terkirim.
- Error buatan proxy: `403`, `413`, `429`, `502`, `503`, `504`.
- Custom error pages: isi `[config.l7.error_pages]` pakai pasangan kode status dan path HTML (contoh `"503" = "errors/503.html"`). Dibaca saat startup & reload; file gagal dibaca atau kode di luar `4xx`/`5xx` bikin config gagal. Error dari backend diteruskan apa adanya.
- Backend HTTPS pakai root CA publik + verifikasi hostname. Pakai `backend_ca_cert` kalau butuh CA internal (berlaku juga buat health check HTTPS).
- WebSocket yang berhasil upgrade tetap makan 1 slot `max_connections` sampai tunnel tutup, dan ditunggu sampai `graceful_shutdown_timeout_sec` saat shutdown.

## `[[config.l7.routes]]`

Routing berdasarkan `host` dan `prefix`. Route dengan `host` dicek duluan, lalu diurutkan dari `prefix` terpanjang. Route tanpa `host` berlaku untuk semua domain.

| Field              | Default       | Keterangan                                                                                                                                                     |
| :----------------- | :------------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `prefix`           | wajib         | Awalan path (harus diawali `/`), cocok per segmen (`/api` cocok ke `/api` & `/api/users`, bukan `/apixyz`).                                                    |
| `host`             | tidak ada     | Host yang harus cocok (case-insensitive, tanpa port). Kosong berarti semua host.                                                                               |
| `backends`         | wajib         | Daftar backend untuk route ini (default HTTP, tidak boleh kosong).                                                                                             |
| `backup_backends`  | kosong        | Backend cadangan route saat semua utama down/cooldown.                                                                                                         |
| `backend_weights`  | kosong        | Bobot per backend route (default `1`).                                                                                                                         |
| `balance`          | `round_robin` | Strategi pool route: `round_robin` atau `least_conn`.                                                                                                          |
| `timeout_ms`       | `2000`        | Batas waktu request dan health check route (ms, harus lebih dari `0`).                                                                                         |
| `health_path`      | ikut L7       | Path `GET` health check khusus route.                                                                                                                          |
| `max_attempt`      | `2`           | Maksimal percobaan route (harus lebih dari `0`). Retry cuma untuk `GET`, `HEAD`, `OPTIONS` tanpa body.                                                         |
| `strip_prefix`     | `false`       | Jika `true`, `prefix` dihapus sebelum ke backend (`/api/users` jadi `/users`, `/api` jadi `/`, query tetap ada) dan `x-forwarded-prefix` diisi nilai `prefix`. |
| `headers`          | kosong        | Header tambahan route; nama yang sama menimpa header klien.                                                                                                    |
| `response_headers` | kosong        | Header respons route; nama yang sama menimpa header dari backend/proxy.                                                                                        |
| `allow_ips`        | kosong        | IP/CIDR yang boleh mengakses route; jika kosong, semua IP boleh kecuali yang ditolak `deny_ips`.                                                               |
| `deny_ips`         | kosong        | IP/CIDR yang ditolak pada route.                                                                                                                               |
| `rate_limit`       | ikut global   | Rate limit khusus route (pakai counter sendiri kalau diisi).                                                                                                   |
| `circuit_breaker`  | ikut L7       | Circuit breaker khusus pool route.                                                                                                                             |

- Kalau nggak ada route yang cocok, request masuk ke pool `[config.l7]` tanpa ubah path.
- `health_path` dikirim langsung ke backend tanpa kena `strip_prefix`.
- `response_headers` berlaku untuk semua respons pada route yang cocok, termasuk error dari proxy dan backend.
  - Contoh: `response_headers = { strict-transport-security = "max-age=31536000", access-control-allow-origin = "https://app.example.com" }`.
  - Backend tetap menangani request preflight CORS (`OPTIONS`).
- `allow_ips` dan `deny_ips` menerima IPv4, IPv6, atau CIDR. Jika IP cocok dengan kedua daftar, `deny_ips` menang. Request yang ditolak mendapat `403` sebelum mencapai backend atau rate limit.
- Pemeriksaan memakai IP koneksi ke proxy, bukan `X-Forwarded-For`. Jika ada proxy lain di depan, yang diperiksa adalah IP proxy tersebut.

## `[config.l7.tls]`

| Field                   | Default               | Keterangan                                               |
| :---------------------- | :-------------------- | :------------------------------------------------------- |
| `cert`                  | wajib (jika ada blok) | Path sertifikat PEM (bisa berisi chain).                 |
| `key`                   | wajib (jika ada blok) | Path private key PEM.                                    |
| `sni`                   | kosong                | Peta hostname ke `cert` dan `key` khusus hostname itu.   |
| `tls_handshake_timeout` | `5`                   | Batas waktu handshake TLS (detik, harus lebih dari `0`). |

- `cert` dan `key` utama dipakai jika SNI kosong atau tidak cocok. Contoh:

  ```toml
  [config.l7.tls.sni]
  "api.example.com" = { cert = "api-cert.pem", key = "api-key.pem" }
  "app.example.com" = { cert = "app-cert.pem", key = "app-key.pem" }
  ```

- Sertifikat harus berlaku untuk hostname yang dipetakan. Semua cert & key dibaca saat startup.
- Tanpa verifikasi sertifikat klien. Gagal atau timeout handshake langsung tutup koneksi.

## `[config.l7.http_redirect]`

Listener HTTP opsional untuk mengarahkan request ke HTTPS. Memerlukan `[config.l7.tls]`.

```toml
[config.l7.http_redirect]
listen_addr = "0.0.0.0:80"
# https_port = 443
```

Semua metode dibalas `308 Permanent Redirect`. Header `Location` memakai host dari request, path, dan query yang sama, tanpa port HTTP asal. `https_port` default `443`; isi sesuai port listener HTTPS jika berbeda. Host yang hilang atau tidak valid dibalas `400`.

## `[config.l7.headers]`

Pasangan `nama = "nilai"` yang ditambah ke semua request ke pool fallback (menimpa header klien kalau namanya sama).
`header_read_timeout_sec` mengatur batas baca header request HTTP/1.1 (default `10` detik, harus lebih dari `0`) dan nggak diteruskan ke backend.

Header yang dikelola otomatis oleh proxy:

| Header               | Perilaku                                                              |
| :------------------- | :-------------------------------------------------------------------- |
| `host`               | Diganti alamat backend tujuan.                                        |
| `x-forwarded-host`   | Diisi `Host` asli dari klien.                                         |
| `x-forwarded-for`    | Ditambah IP klien.                                                    |
| `x-forwarded-proto`  | Diisi `http` atau `https` sesuai koneksi ke listener.                 |
| `x-request-id`       | ID klien yang valid atau UUID baru.                                   |
| `x-forwarded-prefix` | Diisi `prefix` route kalau `strip_prefix = true`, selain itu dihapus. |
| `x-proxy-timestamp`  | Dihapus dari klien.                                                   |
| `x-proxy-signature`  | Dihapus dari klien.                                                   |

Kalau `PROX_SECRET` aktif, `x-proxy-timestamp` dan `x-proxy-signature` diisi ulang setelah dihapus.
`x-request-id` dari klien dipakai jika tidak kosong dan maksimal 128 karakter. ID yang dipilih dicatat di access log dan diteruskan ke backend.

Header hop-by-hop yang dibersihkan (baik request maupun respons): `connection`, `keep-alive`, `transfer-encoding`, `upgrade`, `te`, `trailer`, `proxy-authorization`, plus header apa pun yang disebut di `Connection`.

## `[config.l7.rate_limit]`

| Field               | Default | Keterangan                                                    |
| :------------------ | :------ | :------------------------------------------------------------ |
| `requests_per_sec`  | wajib   | Batas request/detik per IP klien (`1` sampai `1000000000`).   |
| `burst`             | wajib   | Lonjakan request yang masih diizinkan (harus lebih dari `0`). |
| `interval_clean_up` | `60`    | Jeda bersih-bersih state IP tidak aktif (detik).              |

- Pakai algoritma token bucket per IP klien.
- Kena limit dapat `429` + header `Retry-After` (minimal `1` detik).
- Bisa ditulis inline di route: `rate_limit = { requests_per_sec = ..., burst = ..., interval_clean_up = ... }`.
- Route dengan `rate_limit` sendiri nggak pakai limiter global; route tanpa `rate_limit` dan non-route pakai limiter global (dengan scope terpisah).

## `[config.l7.circuit_breaker]`

| Field               | Default | Keterangan                                                          |
| :------------------ | :------ | :------------------------------------------------------------------ |
| `failure_threshold` | wajib   | Gagal berturut-turut sebelum masuk cooldown (harus lebih dari `0`). |
| `cooldown_sec`      | wajib   | Durasi cooldown (detik, harus lebih dari `0`).                      |

- Dihitung per backend dari request yang diteruskan (`5xx`, error koneksi, timeout, atau gagal baca body nambah counter; selain `5xx` reset ke `0`).
- Health check nggak ngaruh ke counter.
- Saat cooldown, backend dilewati. Setelahnya cuma 1 probe request yang boleh masuk; kalau semua backend unavailable, proxy balas `503`.
- Bisa di-override per route: `circuit_breaker = { failure_threshold = 3, cooldown_sec = 30 }`.

## `[config.metrics]`

| Field         | Default          | Keterangan                                     |
| :------------ | :--------------- | :--------------------------------------------- |
| `listen_addr` | `127.0.0.1:9100` | Socket address HTTP untuk endpoint Prometheus. |

- `GET /metrics` balikin metrik Prometheus (tanpa auth). Path lain `404`, method selain `GET` di `/metrics` `405`.

## `PROX_SECRET`

Env var opsional. Kalau terisi (nggak kosong), tiap request ke backend dikasih:

- `x-proxy-timestamp`: Unix timestamp (detik).
- `x-proxy-signature`: HMAC-SHA256 hex dari `timestamp\nmethod\npath_query` (pakai `PROX_SECRET` sebagai key).

`path_query` adalah path + query final setelah `strip_prefix`. Kosong/tidak diset berarti nggak ada signature. Ubah nilai ini butuh restart.

## Reload konfigurasi

Kirim `SIGHUP` buat reload file konfigurasi yang dipakai saat start (path dari `--config`, default `config.toml`). Kalau invalid atau gagal validasi, config lama tetap dipakai.

| Field                           | Hot reload (tanpa restart) | Butuh restart |
| :------------------------------ | :------------------------: | :-----------: |
| `backends`                      |             ✓              |               |
| `backup_backends`               |             ✓              |               |
| `backend_weights`               |             ✓              |               |
| `balance`                       |             ✓              |               |
| `timeout_ms`                    |             ✓              |               |
| `max_attempt`                   |             ✓              |               |
| `routes`                        |             ✓              |               |
| `headers`                       |             ✓              |               |
| `response_headers`              |             ✓              |               |
| `allow_ips` / `deny_ips`        |             ✓              |               |
| `rate_limit`                    |             ✓              |               |
| `circuit_breaker`               |             ✓              |               |
| `error_pages`                   |             ✓              |               |
| `health_path`                   |             ✓              |               |
| `backend_ca_cert`               |             ✓              |               |
| `listen_addr`                   |                            |       ✓       |
| `tls`                           |                            |       ✓       |
| `http_redirect`                 |                            |       ✓       |
| `max_connections`               |                            |       ✓       |
| `max_body_bytes`                |                            |       ✓       |
| `graceful_shutdown_timeout_sec` |                            |       ✓       |
| `header_read_timeout_sec`       |                            |       ✓       |
| Hapus `[config.l4]`             |                            |       ✓       |
| Hapus `[config.l7]`             |                            |       ✓       |
| `[config.l7.tls.sni]`           |                            |       ✓       |
