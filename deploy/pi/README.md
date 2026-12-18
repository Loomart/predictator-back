# Montar el back en una Raspberry Pi

El resultado es el back y Postgres corriendo en la Pi, con copias diarias de la base de datos y una dirección `https://predictator.<tu-tailnet>.ts.net` que el panel de LuisFigueira puede llamar. No hay que abrir puertos en el router.

## 1. Lo que hace falta

- Una Raspberry Pi 4 o 5 con 4 GB o más y su fuente de alimentación oficial.
- Un SSD por USB (con 128 GB sobra) para los datos. Postgres escribe cada 5 minutos y en pocos meses desgastaría una tarjeta SD.
- Una tarjeta microSD para el sistema y cable de red o wifi en la parcela.

## 2. Sistema

1. Con **Raspberry Pi Imager**, graba **Raspberry Pi OS Lite (64-bit)**. En los ajustes del Imager activa SSH, pon usuario y contraseña y, si hace falta, el wifi.
2. Enciende la Pi y entra por SSH: `ssh tu-usuario@raspberrypi.local`
3. Actualiza el sistema:
   ```bash
   sudo apt update && sudo apt full-upgrade -y
   ```

## 3. El SSD

```bash
lsblk                                   # localiza el SSD, normalmente /dev/sda
sudo mkfs.ext4 -L ssd /dev/sda1         # SOLO si es nuevo: borra lo que tenga
sudo mkdir -p /mnt/ssd
echo 'LABEL=ssd /mnt/ssd ext4 defaults,noatime,nofail 0 2' | sudo tee -a /etc/fstab
sudo mount -a && df -h /mnt/ssd
sudo mkdir -p /mnt/ssd/predictator && sudo chown $USER /mnt/ssd/predictator
```

## 4. Docker

```bash
curl -fsSL https://get.docker.com | sh
sudo usermod -aG docker $USER
```

Después, sal de la sesión SSH y vuelve a entrar.

## 5. Tailscale (la dirección HTTPS)

1. Crea una cuenta gratis en <https://login.tailscale.com>.
2. En **DNS**, activa **MagicDNS** y **HTTPS Certificates**.
3. En **Access controls**, añade el permiso de Funnel. Si la consola te ofrece activarlo con un botón, vale con eso. Si no, añade esto a la política:
   ```json
   "nodeAttrs": [{ "target": ["autogroup:member"], "attr": ["funnel"] }]
   ```
4. En **Settings → Keys**, genera una **auth key** y cópiala.

## 6. Arrancar

```bash
git clone https://github.com/Loomart/predictator-back.git
cd predictator-back/deploy/pi
cp .env.example .env
nano .env
```

Rellena estos valores del `.env`:
- `POSTGRES_PASSWORD` y `ADMIN_API_KEY`: genera cada una con `openssl rand -hex 24`.
- `TS_AUTHKEY`: la auth key del paso 5.
- `SUPABASE_URL` y `SUPABASE_ANON_KEY`: los de LuisFigueira. Están en Supabase → Project Settings → API.
- `DATA_DIR`: déjalo en `/mnt/ssd/predictator`.

Luego arranca todo:

```bash
docker compose up -d --build
```

La primera vez tarda unos minutos porque construye la imagen.

## 7. Comprobar

```bash
docker compose ps                                      # todo "running" / "healthy"
docker compose logs -f api                             # Ctrl+C para salir
docker compose exec tailscale tailscale funnel status  # muestra la dirección https://…ts.net
```

Desde cualquier sitio, sustituyendo la dirección y la clave por las tuyas:

```bash
curl https://predictator.TU-TAILNET.ts.net/                                   # {"status":"ok",...}
curl -H "X-Admin-API-Key: TU_CLAVE" https://predictator.TU-TAILNET.ts.net/health
```

Esa dirección `https://…ts.net` es la que se configura en LuisFigueira como `VITE_PREDICTOR_API_URL`.

## Día a día

- **Si se va la luz:** todo arranca solo al volver (`restart: unless-stopped`), y el scheduler también (`SCHEDULER_AUTOSTART=true`).
- **Actualizar** tras un merge:
  ```bash
  cd ~/predictator-back && git pull && cd deploy/pi && docker compose up -d --build
  ```
- **Copias:** se hace una al día en `/mnt/ssd/predictator/backups` y se guardan las 14 últimas. Para restaurar una:
  ```bash
  docker compose exec -T db pg_restore -U predictator -d predictator --clean < /mnt/ssd/predictator/backups/predictator-AAAA-MM-DD.dump
  ```
- **Dinero:** siempre simulado. `EXECUTION_MODE=paper` está fijado en el compose y `.env` no lo puede cambiar.
