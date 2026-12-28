# Konfigurasi

File dibaca dari `config.toml` di direktori kerja. Minimal satu dari `[config.l4]` atau `[config.l7]` harus ada.

## `[config.l4]`

Proxy TCP level 4. Meneruskan koneksi mentah ke backend tanpa membaca HTTP.

| Field                           | Default       | Perilaku                                                                                    |
| ------------------------------- | ------------- | ------------------------------------------------------------------------------------------- |
| `listen_addr`                   | wajib         | Alamat yang di-bind untuk menerima koneksi TCP.                                             |
| `backends`                      | wajib         | Daftar `host:port` backend. Tidak boleh kosong.                                             |
| `backup_backends`               | kosong        | Backend cadangan yang digunakan setelah semua backend utama tidak tersedia.                 |
| `backend_weights`               | kosong        | Bobot per alamat backend, default `1`. Bobot harus lebih dari 0.                            |
| `balance`                       | `round_robin` | Strategi pemilihan backend: `round_robin` atau `least_conn`.                                |
| `timeout_ms`                    | `2000`        | Batas waktu koneksi TCP ke setiap backend dan batas waktu health check. Harus lebih dari 0. |
| `interval_health`               | `5`           | Interval health check. Default 5 detik.                                                     |
| `graceful_shutdown_timeout_sec` | `10`          | Batas waktu menunggu koneksi aktif saat shutdown, dalam detik. Harus lebih dari 0.          |

Health check default berjalan setiap 5 detik dengan mencoba koneksi TCP ke tiap backend utama dan cadangan. Backend utama yang sehat selalu didahulukan. Jika semua utama down atau gagal dihubungi, proxy mencoba cadangan. Ketika utama pulih, trafik kembali ke utama. Jika semua backend terdeteksi down, proxy tetap mencoba koneksi sebelum menutup koneksi klien.

## `[config.l7]`

Proxy HTTP level 7 dengan routing, retry, rate limit, dan TLS opsional.

| Field                           | Default       | Perilaku                                                                                                                                 |
| ------------------------------- | ------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `listen_addr`                   | wajib         | Alamat yang di-bind untuk menerima koneksi HTTP atau HTTPS.                                                                              |
| `backends`                      | wajib         | Daftar `host:port`, `http://host:port`, atau `https://host:port` pool fallback. Tanpa skema memakai HTTP. Tidak boleh kosong.            |
| `backup_backends`               | kosong        | Backend cadangan pool fallback, digunakan saat semua backend utama down atau cooldown.                                                   |
| `backend_weights`               | kosong        | Bobot per alamat backend, default `1`. Bobot harus lebih dari 0.                                                                         |
| `balance`                       | `round_robin` | Strategi pool fallback: `round_robin` atau `least_conn`.                                                                                 |
| `timeout_ms`                    | `2000`        | Batas waktu satu percobaan request dan health check ke backend fallback. Harus lebih dari 0.                                             |
| `max_attempt`                   | `2`           | Jumlah maksimal percobaan ke backend fallback. Harus lebih dari 0. Retry hanya berlaku untuk metode `GET`, `HEAD`, `OPTIONS` tanpa body. |
| `routes`                        | kosong        | Daftar route dari `[[config.l7.routes]]`.                                                                                                |
| `headers`                       | kosong        | Header tambahan untuk request ke backend fallback.                                                                                       |
| `rate_limit`                    | tidak aktif   | Rate limit global per IP klien.                                                                                                          |
| `circuit_breaker`               | tidak aktif   | Circuit breaker per backend di pool fallback. Diatur lewat `[config.l7.circuit_breaker]`.                                                |
| `error_pages`                   | kosong        | File HTML untuk status error yang dibuat proxy. Diatur lewat `[config.l7.error_pages]`.                                                  |
| `tls`                           | tidak aktif   | Mengaktifkan HTTPS pada listener. Tanpa ini listener melayani HTTP biasa.                                                                |
| `backend_ca_cert`               | tidak ada     | Path file CA PEM tambahan untuk memverifikasi sertifikat backend HTTPS.                                                                  |
| `max_connections`               | `1024`        | Jumlah maksimal koneksi aktif yang ditangani bersamaan. Koneksi baru menunggu sampai ada slot kosong.                                    |
| `max_body_bytes`                | `10485760`    | Batas ukuran body request dalam byte (10 MiB). Harus lebih dari 0.                                                                       |
| `interval_health`               | `5`           | Interval health check. Default 5 detik.                                                                                                  |
| `health_path`                   | `/`           | Path GET health check untuk pool fallback dan default pool route. Respons harus `200`.                                                   |
| `graceful_shutdown_timeout_sec` | `10`          | Batas waktu menunggu koneksi aktif saat shutdown, dalam detik. Harus lebih dari 0.                                                       |

Health check default mengirim `GET /` setiap 5 detik ke backend utama dan cadangan di pool fallback dan setiap pool route. Hanya status `200` yang dianggap sehat; status lain, error koneksi, dan timeout menandai backend down. Backend utama yang sehat dan tidak cooldown selalu didahulukan.

Cadangan dipakai saat semua backend utama down atau cooldown, lalu trafik kembali ke utama ketika pulih. Jika semua backend down, load balancer tetap mencoba salah satunya selama circuit breaker backend itu tidak sedang cooldown. Request yang gagal karena error koneksi atau timeout diulang ke backend lain jika metode idempotent, body kosong, dan `max_attempt` masih tersisa. Respons sukses dari backend diberi header `x-proxy: prox`.

Untuk `round_robin`, bobot `3` menerima tiga bagian trafik dibanding bobot `1` dalam tier yang sama. Untuk `least_conn`, pemilihan membandingkan koneksi aktif terhadap bobot. Contoh pada `[config.l7]`: `backup_backends = ["127.0.0.1:3003"]` dan `backend_weights = { "127.0.0.1:3001" = 3, "127.0.0.1:3002" = 1 }`. Alamat di `backend_weights` harus cocok dengan salah satu backend utama atau cadangan dan tidak boleh duplikat antardaftar. Pengaturan yang sama tersedia di `[config.l4]` dan `[[config.l7.routes]]`.

Body request diteruskan secara streaming dan dibatasi oleh `max_body_bytes`. Request dengan `Content-Length` di atas batas langsung mendapat `413`. Jika body yang dikirim secara streaming melewati batas, penerusan dihentikan dan proxy mengembalikan `413` bila respons backend belum dikirim.

Error yang dibuat proxy (`413`, `429`, `502`, `503`, `504`) memakai halaman HTML bawaan. Untuk menggantinya, isi `[config.l7.error_pages]` dengan pasangan kode status dan path file HTML, misalnya `"503" = "errors/503.html"`. File dibaca saat startup dan saat reload; path yang tidak dapat dibaca atau kode selain `4xx`/`5xx` membuat konfigurasi gagal. Respons error dari backend diteruskan tanpa mengganti body-nya.

Backend HTTPS memakai root CA publik bawaan dan memverifikasi nama host pada URL backend. Untuk CA internal, isi `backend_ca_cert` dengan file sertifikat CA PEM. File ini ditambahkan ke root CA publik. Health check HTTPS menggunakan verifikasi sertifikat yang sama.

Koneksi WebSocket yang berhasil upgrade tetap memakai satu slot `max_connections` sampai tunnel ditutup. Saat shutdown, tunnel yang masih aktif ditunggu hingga `graceful_shutdown_timeout_sec` sebelum proses berhenti.

## `[[config.l7.routes]]`

Route memilih pool backend berdasarkan `host` dan `prefix`. Route dengan `host` selalu diperiksa lebih dulu, lalu diurutkan dari `prefix` terpanjang. Route tanpa `host` cocok untuk semua domain.

| Field             | Default         | Perilaku                                                                                                                                                                                      |
| ----------------- | --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `prefix`          | wajib           | Awalan path yang harus dimulai dengan `/`. Cocok pada batas segmen, jadi `/api` cocok untuk `/api` dan `/api/users`, bukan `/apixyz`.                                                         |
| `host`            | tidak ada       | Host yang harus cocok, tanpa peduli huruf besar kecil dan tanpa port. Jika kosong atau tidak diisi, route berlaku untuk semua host.                                                           |
| `backends`        | wajib           | Daftar `host:port`, `http://host:port`, atau `https://host:port` untuk pool route ini. Tanpa skema memakai HTTP. Tidak boleh kosong.                                                          |
| `backup_backends` | kosong          | Backend cadangan yang dipakai jika semua backend utama route down atau cooldown.                                                                                                              |
| `backend_weights` | kosong          | Bobot per alamat backend route, default `1`.                                                                                                                                                  |
| `balance`         | `round_robin`   | Strategi pool route: `round_robin` atau `least_conn`.                                                                                                                                         |
| `timeout_ms`      | `2000`          | Batas waktu satu percobaan request dan health check ke backend route. Harus lebih dari 0.                                                                                                     |
| `health_path`     | mewarisi L7     | Path GET health check khusus route. Jika tidak diisi, memakai `health_path` dari `[config.l7]`.                                                                                               |
| `max_attempt`     | `2`             | Jumlah maksimal percobaan ke backend route. Harus lebih dari 0. Retry hanya berlaku untuk `GET`, `HEAD`, `OPTIONS` tanpa body.                                                                |
| `strip_prefix`    | `false`         | Jika `true`, `prefix` dibuang dari path sebelum diteruskan ke backend. `/api/users` menjadi `/users`, `/api` menjadi `/`, query tetap ikut. Header `x-forwarded-prefix` diisi nilai `prefix`. |
| `headers`         | kosong          | Header tambahan untuk request ke backend route. Nilai dengan nama yang sama menimpa header dari klien.                                                                                        |
| `rate_limit`      | mewarisi global | Rate limit khusus route. Jika tidak diisi, route memakai nilai `[config.l7.rate_limit]` dengan penghitung sendiri.                                                                            |
| `circuit_breaker` | mewarisi L7     | Circuit breaker khusus pool route. Jika tidak diisi, memakai nilai `[config.l7.circuit_breaker]`.                                                                                             |

Jika tidak ada route yang cocok, request diteruskan ke pool `[config.l7]` tanpa mengubah path.

`health_path` dikirim langsung ke backend, tanpa menerapkan `strip_prefix`.

## `[config.l7.tls]`

| Field                   | Default             | Perilaku                                                   |
| ----------------------- | ------------------- | ---------------------------------------------------------- |
| `cert`                  | wajib jika blok ada | Path file sertifikat PEM. Bisa berisi rantai sertifikat.   |
| `key`                   | wajib jika blok ada | Path file private key PEM.                                 |
| `tls_handshake_timeout` | `5`                 | Batas waktu handshake TLS dalam detik. Harus lebih dari 0. |

Sertifikat dan key dibaca saat startup. Handshake TLS default 5 detik. Tidak ada verifikasi sertifikat klien. Jika handshake gagal atau timeout, koneksi ditutup.

## `[config.l7.headers]`

Pasangan `nama = "nilai"` yang ditambahkan ke semua request ke backend fallback. Header dengan nama sama menimpa header dari klien. `header_read_timeout_sec` mengatur batas waktu membaca header request dalam detik (default `10`, harus lebih dari 0) dan tidak diteruskan ke backend.

Header berikut dikelola proxy dan menimpa nilai dari konfigurasi atau klien:

- `host`: diganti alamat backend tujuan.
- `x-forwarded-host`: diisi nilai `Host` asli dari klien.
- `x-forwarded-for`: ditambah IP klien.
- `x-forwarded-proto`: diisi `http` atau `https` sesuai koneksi ke listener, nilai dari konfigurasi ditimpa.
- `x-forwarded-prefix`: diisi `prefix` route hanya jika `strip_prefix = true`, selain itu dihapus.
- `x-proxy-timestamp` dan `x-proxy-signature`: dihapus dari kiriman klien, lalu diisi ulang jika `PROX_SECRET` aktif.

Header hop-by-hop seperti `connection`, `keep-alive`, `transfer-encoding`, `upgrade`, `te`, `trailer`, `proxy-authorization`, dan header yang disebut di `Connection` dihapus sebelum request diteruskan. Respons backend juga dibersihkan dari header hop-by-hop.

## `[config.l7.rate_limit]`

| Field               | Default | Perilaku                                                               |
| ------------------- | ------- | ---------------------------------------------------------------------- |
| `requests_per_sec`  | wajib   | Jumlah request per detik per IP klien. Harus 1 sampai 1000000000.      |
| `burst`             | wajib   | Jumlah request beruntun yang boleh melewati batas. Harus lebih dari 0. |
| `interval_clean_up` | `60`    | State IP yang tidak aktif dibersihkan default setiap 60 detik          |

Rate limit dihitung per IP klien dengan token bucket. Request yang melewati batas mendapat status `429` dan header `Retry-After` berisi jumlah detik sampai boleh mencoba lagi, minimal 1. State IP yang tidak aktif dibersihkan default setiap 60 detik.

Nilai yang sama bisa ditulis langsung di route sebagai `rate_limit = { requests_per_sec = ..., burst = ..., interval_clean_up = ...  }`. Route yang punya `rate_limit` sendiri tidak memakai limiter global. Route tanpa `rate_limit` memakai nilai global dengan limiter terpisah. Request yang tidak cocok dengan route memakai limiter global.

## `[config.l7.circuit_breaker]`

| Field               | Default | Perilaku                                                                                    |
| ------------------- | ------- | ------------------------------------------------------------------------------------------- |
| `failure_threshold` | wajib   | Jumlah kegagalan request berturut-turut sebelum backend masuk cooldown. Harus lebih dari 0. |
| `cooldown_sec`      | wajib   | Lama cooldown dalam detik. Harus lebih dari 0.                                              |

Circuit breaker dihitung per backend dari request yang diteruskan. Error koneksi, timeout, respons HTTP `5xx`, dan error saat membaca body respons menambah `consecutive_failures`. Respons selain `5xx` meresetnya ke 0. Health check tidak mengubah penghitung ini. Selama cooldown, backend dilewati. Setelah cooldown, hanya satu request probe yang boleh masuk ke backend; request lain tetap melewatinya sampai respons probe selesai. Probe yang berhasil membuka kembali backend, sedangkan probe yang gagal atau dibatalkan memulai cooldown baru. Jika tidak ada backend yang tersedia dalam pool, proxy mengembalikan `503`.

Fitur ini tidak aktif bila blok konfigurasi tidak diisi. Route dapat memakai nilai sendiri dengan `circuit_breaker = { failure_threshold = 3, cooldown_sec = 30 }`.

## `[config.metrics]`

| Field         | Default          | Perilaku                                                                       |
| ------------- | ---------------- | ------------------------------------------------------------------------------ |
| `listen_addr` | `127.0.0.1:9100` | Alamat HTTP untuk endpoint Prometheus. Harus berupa socket address yang valid. |

`GET /metrics` mengembalikan metrik format Prometheus. Path lain mengembalikan `404`, metode selain `GET` pada `/metrics` mengembalikan `405`. Endpoint tidak memakai autentikasi.

## `PROX_SECRET`

Environment variable opsional. Jika diisi dan tidak kosong, setiap request ke backend diberi:

- `x-proxy-timestamp`: waktu Unix dalam detik.
- `x-proxy-signature`: HMAC-SHA256 dalam hex dari `timestamp\nmethod\npath_query`, memakai nilai `PROX_SECRET` sebagai key.

`path_query` adalah path dan query yang benar-benar diteruskan ke backend, setelah `strip_prefix` diterapkan. Nilai kosong atau tidak diset berarti tidak ada tanda tangan. Perubahan nilai ini butuh restart.

## Reload konfigurasi

Sinyal `SIGHUP` membaca ulang `config.toml`. Jika file tidak valid atau validasi gagal, konfigurasi lama tetap dipakai dan reload dilewati.

Perubahan yang diterapkan tanpa restart: `backends`, `backup_backends`, `backend_weights`, `balance`, `timeout_ms`, `max_attempt`, `routes`, `headers`, `rate_limit`, `circuit_breaker`, `error_pages`, `health_path`, dan `backend_ca_cert`.

Perubahan yang butuh restart dan tidak diterapkan saat reload: `listen_addr` pada L4, L7, dan metrics, blok `tls`, `max_connections`, `max_body_bytes`, `graceful_shutdown_timeout_sec`, `header_read_timeout_sec`, serta menambah atau menghapus `[config.l4]` atau `[config.l7]`.
