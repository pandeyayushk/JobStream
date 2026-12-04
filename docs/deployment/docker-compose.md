# Docker Compose deployment

This deployment runs the existing API, scheduler, and Worker as three independent JobStream processes. Redis is the shared durable store. It does not combine process roles, supply a production executor, run a reverse proxy, or add TLS inside JobStream.

## Image and runtime

The multi-stage `Dockerfile` builds the existing shaded executable with `maven:3.9.14-eclipse-temurin-21` and copies only `jobstream-1.0-SNAPSHOT.jar` into `eclipse-temurin:21.0.13.1_2-jre-alpine-3.23`. Both are version-pinned tags. The final image has no Maven or source tree, runs as UID/GID 10001, and launches the unchanged `JobStreamCli` main class directly. The classpath includes `/opt/jobstream/plugins/*` so application JARs can register `JobExecutorProvider` with Java `ServiceLoader`.

The Docker build skips Maven tests because integration tests require the explicitly configured dedicated disposable Redis identified by `JOBSTREAM_TEST_REDIS_URI`; the image build has no test Redis. Never run those tests against a development Redis on port 6379. Run `mvn clean package` on the host/CI with the dedicated test Redis configured before building the image. The build still runs Maven's package and Shade phases, including service descriptor merging.

## Secret files

Compose file-backed secrets are read-only mounts with per-service access. Local Compose secrets are bind-mounted files, not encrypted storage. Do not commit `.secrets/`, print file contents, pass values on command lines, or include them in build arguments. Restrict host access to the directory. Docker Compose ignores `uid`, `gid`, and `mode` remapping for file-backed sources, so the secret files must be readable by the non-root process in the consuming container. Use Docker's managed secret facility or another secret manager on shared/production hosts; local file mode alone is not an encrypted secret manager.

The same high-entropy Redis password is written to `redis_password` for JobStream and embedded in `redis.acl` for Redis's default ACL user. The ACL grants application data, connection, scripting, and scan commands while excluding administrative/dangerous commands and `KEYS`. The password file is mounted only to API, scheduler, Worker, and Redis; the ACL file only to Redis. The API token is mounted only to API. Redis starts through the official image entrypoint, which initializes volume ownership then drops the server process to its unprivileged `redis` UID; do not remove the capabilities needed by that startup transition without replacing it with a verified ownership strategy.

### POSIX shell provisioning

Run from the repository root. This creates ignored local files and does not print either secret:

```sh
umask 077
mkdir -p .secrets plugins
redis_password="$(openssl rand -hex 32)"
api_token="$(openssl rand -hex 32)"
printf '%s\n' "$redis_password" > .secrets/redis_password
printf '%s\n' "$api_token" > .secrets/api_token
printf 'user default on >%s ~* &* +@all -@admin -@dangerous -keys\n' "$redis_password" > .secrets/redis.acl
unset redis_password api_token
chmod 0444 .secrets/redis_password .secrets/api_token .secrets/redis.acl
```

The `0444` mode is needed for file-backed mounts to be readable by the container's non-root UIDs; it allows local host users with filesystem access to read the files, so use restrictive host ACLs or managed secrets on multi-user systems. A hardened deployment can provision files with UID/GID ownership matching the consuming container and narrower read permissions, subject to the container platform's bind-mount behavior.

### Windows PowerShell provisioning

Run from the repository root in PowerShell. Restrict inherited ACLs on `.secrets` to the current account and the Docker Desktop account that must read these files. Docker Desktop Linux containers need the files to be readable in the Linux VM; verify this when using custom Windows ACLs.

```powershell
$secretDirectory = Join-Path $PWD '.secrets'
New-Item -ItemType Directory -Force $secretDirectory, (Join-Path $PWD 'plugins') | Out-Null
$random = [Security.Cryptography.RandomNumberGenerator]::Create()
$redisBytes = New-Object byte[] 32
$apiBytes = New-Object byte[] 32
$random.GetBytes($redisBytes)
$random.GetBytes($apiBytes)
$redisPassword = [Convert]::ToBase64String($redisBytes).Replace('+', '-').Replace('/', '_').TrimEnd([char]'=')
$apiToken = [Convert]::ToBase64String($apiBytes).Replace('+', '-').Replace('/', '_').TrimEnd([char]'=')
$utf8 = [Text.UTF8Encoding]::new($false)
[IO.File]::WriteAllText((Join-Path $secretDirectory 'redis_password'), "$redisPassword`n", $utf8)
[IO.File]::WriteAllText((Join-Path $secretDirectory 'api_token'), "$apiToken`n", $utf8)
[IO.File]::WriteAllText((Join-Path $secretDirectory 'redis.acl'), "user default on >$redisPassword ~* &* +@all -@admin -@dangerous -keys`n", $utf8)
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
icacls $secretDirectory /inheritance:r /grant:r "${identity}:(OI)(CI)F" | Out-Null
icacls $secretDirectory /T /grant:r "${identity}:(OI)(CI)F" | Out-Null
$redisPassword = $null
$apiToken = $null
$random.Dispose()
```

PowerShell/.NET keeps secret values in process memory while writing them. Review the effective Windows ACLs and Docker Desktop file-sharing policy; do not use this local-file pattern as a substitute for a managed secret store in a shared deployment.

## Start and operate

After provisioning secrets:

```sh
docker compose config
docker compose up --build -d api scheduler
docker compose ps
docker compose logs --tail=100 api scheduler redis
```

The API is published only on host loopback as `127.0.0.1:8080`; set the non-secret `JOBSTREAM_PUBLISHED_API_PORT` to change the host port. Redis has no published port. Redis must pass its authenticated `PING` check before API/scheduler start. The API startup performs the existing legacy queue-name SCAN backfill before listening. A failed backfill prevents the API from serving.

The included network layout puts Redis and scheduler on an internal backend network. The API also joins a separate ingress bridge, and the Worker joins a separate egress bridge for application handlers that need outbound access. The API host port remains loopback-only by default. In production, remove host port publication and attach only a trusted TLS-terminating reverse proxy to the API ingress network. Do not attach the proxy to the backend network. Redact `Authorization` headers in proxy logs, never trust forwarded identity headers from arbitrary clients, and keep Redis private.

To change Worker concurrency or queue, set non-secret `JOBSTREAM_WORKER_QUEUE` and `JOBSTREAM_WORKER_CONCURRENCY`. The Worker profile is opt-in because this repository has no production executor provider. Build an application-owned plugin JAR with a `META-INF/services/io.github.pandeyayushk.jobstream.executor.JobExecutorProvider` entry, place it in `plugins/`, then start:

```sh
docker compose --profile worker up --build -d worker
```

Without a provider, Worker startup deliberately fails with the existing `No JobExecutorProvider is configured` error. No production placeholder executor is installed. Plugin JARs are bind-mounted read-only and excluded from the image build context. The plugin must be compiled against the JobStream executor interfaces and be safe for concurrent invocation according to the configured Worker concurrency. `docker/test-executor/` contains a test-only no-op provider for deployment smoke tests; it must never be used as a production handler.

Build the smoke-only provider after `mvn clean package`:

```sh
mkdir -p docker/test-executor/build plugins
javac --release 21 -cp target/jobstream-1.0-SNAPSHOT.jar -d docker/test-executor/build docker/test-executor/src/main/java/example/ContainerSmokeExecutorProvider.java
cp -R docker/test-executor/src/main/resources/* docker/test-executor/build/
jar --create --file plugins/jobstream-container-smoke-executor.jar -C docker/test-executor/build .
```

PowerShell uses the same commands; create the output directories with `New-Item -ItemType Directory -Force docker/test-executor/build, plugins` and copy the descriptor tree with `Copy-Item -Recurse docker/test-executor/src/main/resources/* docker/test-executor/build/`. Keep `--release 21` so the plugin runs on the Java 21 image even if the host JDK is newer. Submit a job of type `container-smoke` only for smoke tests. The plugin returns success without doing work. Delete its generated JAR and build directory after testing; do not commit plugin artifacts.

For authenticated API access, read the token from the local secret file in a shell variable rather than placing it in command history or a URL. For example, POSIX `curl` can read the value from a protected file and set an Authorization header; ensure shell tracing and verbose HTTP logging are disabled. An external readiness monitor must also supply the token because `/health/ready` is authenticated. Docker only checks `/health/live`, which proves the HTTP process responds and does not prove Redis readiness.

Redis persistence uses AOF with `appendfsync everysec` in the named `redis_data` volume. This improves restart durability but is not a backup, replication, or a guarantee against host/volume loss. Establish and test an independent backup/restore procedure.

### Operator-managed backup and restore

The repository does not automate backups. For a consistent offline archive, stop API, Scheduler, Worker (if enabled), and Redis first. Identify the volume name from `docker volume ls` (the default Compose project uses `jobstream_redis_data`; a project selected with `-p` has that project prefix), then archive its contents to a protected host backup directory:

```sh
mkdir -p backups
docker compose stop api scheduler worker redis
docker run --rm -v jobstream_redis_data:/data:ro -v "$PWD/backups:/backup" redis:8.10.3-alpine tar -czf /backup/jobstream-redis-data.tar.gz -C /data .
```

PowerShell equivalent (substitute the actual volume name if a different Compose project was used):

```powershell
New-Item -ItemType Directory -Force backups | Out-Null
docker compose stop api scheduler worker redis
docker run --rm -v jobstream_redis_data:/data:ro -v "${PWD}/backups:/backup" redis:8.10.3-alpine tar -czf /backup/jobstream-redis-data.tar.gz -C /data .
```

Restart with `docker compose start redis api scheduler` and add Worker only when its plugin is available. Protect and copy the archive off-host according to the operator's retention policy; the archive may contain all persisted Job payloads and metadata.

For restore, preserve the original volume. Create a new, empty volume, extract the archive into it using the same pinned Redis image, and validate it in an isolated staging Compose project before any cutover:

```sh
docker volume create jobstream-restore-redis-data
docker run --rm -v jobstream-restore-redis-data:/data -v "$PWD/backups:/backup:ro" redis:8.10.3-alpine sh -c 'cd /data && tar -xzf /backup/jobstream-redis-data.tar.gz'
```

Point a staging Compose override's `redis_data` volume at `jobstream-restore-redis-data` (external volume), start only the staging Redis, and verify its authenticated health plus expected application records before routing application processes to it. Keep the source volume and backup unchanged until the operator accepts the staged restore. A restore is an operator-managed recovery action, not an automatic failover mechanism.

### Verified isolated RDB snapshot command

The Phase 10 release drill used Redis' replication-based `redis-cli --rdb` facility; it did not copy a live AOF file. The application ACL intentionally denies replication commands, so provision a separate temporary backup identity in the isolated Redis ACL and a disposable password file. Do not grant replication commands to the application's `default` identity. In this example, `releasebackup` is that temporary identity and `.secrets/backup-password.txt` is a local ignored secret file. The identity used only the commands required by `redis-cli --rdb` (`AUTH`, `HELLO`, `CLIENT`, `PING`, `REPLCONF`, `SYNC`, and `PSYNC`).

PowerShell example for an isolated Compose project named `jobstream-relgate`:

```powershell
$backupDir = (Resolve-Path target/release-gate).Path
docker run --rm --network jobstream-relgate_backend `
  --mount "type=bind,source=$backupDir,target=/backup" `
  --mount "type=bind,source=${PWD}/.secrets/backup-password.txt,target=/run/secrets/backup_password,readonly" `
  redis:8.10.3-alpine sh -ec 'export REDISCLI_AUTH=$(cat /run/secrets/backup_password); redis-cli -h redis --user releasebackup --rdb /backup/phase10-redis-backup.rdb'
docker run --rm --mount "type=bind,source=$backupDir,target=/backup,readonly" `
  redis:8.10.3-alpine redis-check-rdb /backup/phase10-redis-backup.rdb
```

To validate the RDB in a separate empty volume, copy the snapshot into a new volume, then start the same Redis version in an isolated staging environment. The release drill used `jobstream-releasegate-restore-361c2e3507` as its separate volume and bound Redis only to loopback port 6384. For a read-only recovery validation, the instance was started with `--appendonly no --save ""`; this RDB-only mode is not the normal AOF deployment and must not be used as a replacement for it. Keep the original AOF volume and backup intact until the restored application data has been checked.

The following PowerShell commands show the isolated restore sequence with a new volume (choose a unique container/volume name for each drill):

```powershell
$restoreVolume = 'jobstream-restore-check'
$backupDir = (Resolve-Path target/release-gate).Path
docker volume create $restoreVolume
docker run --rm --user 0 `
  --mount "type=volume,source=$restoreVolume,target=/data" `
  --mount "type=bind,source=$backupDir,target=/backup,readonly" `
  redis:8.10.3-alpine sh -ec 'cp /backup/phase10-redis-backup.rdb /data/dump.rdb; chown redis:redis /data/dump.rdb; chmod 600 /data/dump.rdb'
docker run -d --name jobstream-restore-check `
  --mount "type=volume,source=$restoreVolume,target=/data" `
  --mount "type=bind,source=${PWD}/.secrets/redis.acl,target=/run/secrets/redis_acl,readonly" `
  -p 127.0.0.1:6384:6379 `
  redis:8.10.3-alpine redis-server --appendonly no --save "" --aclfile /run/secrets/redis_acl
```

Wait for Redis to load the RDB, then validate the records with the authenticated application client or a least-privilege inspector. Remove only the named temporary restore container and volume after validating both names and preserving the backup. Never use `docker compose down -v` on the production project as a restore shortcut.

The drill's RDB checksum was `49ABBDFD552EF7B95FC23018DD4DDDFD53885FEA5604E1F1E24D5565B0DB460F`; `redis-check-rdb` reported a valid checksum and 18 keys. The evidence artifact is local and ignored at `target/release-gate/phase10-redis-backup.rdb`; it is not a project-managed or off-host backup.

API, scheduler, and Worker receive SIGTERM directly as the Java process. API stops the HTTP server and closes its owned Redis composition. Scheduler avoids interrupting an active poll and its bounded close can report a timeout while leaving Redis open until the daemon poll finishes. Worker stops new claims and drains using one global configured deadline; the Compose grace period defaults to 75 seconds with a 60-second Worker deadline. Scheduler's 6-minute grace exceeds its maximum five-minute bounded shutdown wait. A forced SIGKILL after grace expiry cannot run JVM hooks or guarantee graceful settlement.

Use `docker compose stop` to stop services while retaining state. `docker compose down` removes containers and networks but retains the named `redis_data` volume. **`docker compose down -v` deletes the Redis data volume and all persisted Jobs/queue/scheduler state; do not run it except when intentional data destruction is approved.**

## Health and troubleshooting

- **Redis unhealthy:** inspect `docker compose logs redis`; verify `redis_password` matches the password in `redis.acl`. The check authenticates using `REDISCLI_AUTH` populated from the mounted file and sends `PING`; no password is put in the command arguments or Compose environment.
- **API exits at startup:** check Redis health, file readability, API token validity, and backfill errors. The API container binds to `0.0.0.0` only with a token and `--allow-remote`; Compose supplies both.
- **API is unhealthy:** `/health/live` is process-only. Check API logs and `/health/ready` using an authenticated request before diagnosing Redis readiness.
- **Worker exits before starting:** verify `plugins/` contains a provider JAR and its ServiceLoader descriptor is spelled exactly as documented. The API's `GET /api/v1/workers` reports active heartbeat registrations but does not prove Job progress.
- **Scheduler/Worker process health:** neither exposes HTTP health endpoints. Docker's default process state cannot prove Redis availability, scheduler polling progress, or successful job execution.
- **Lost data:** `down` preserves the volume; inspect `docker volume ls` and backups. Do not use `down -v` as a troubleshooting step.

## Verification boundary

The local Docker build, Compose model, secret mounts, health checks, networking, and provider-backed Worker smoke test were exercised against real containers. The test also recreated Redis with its named volume and confirmed the completed Job remained available. This local smoke test does not replace release image scanning, backup/restore testing, or validation with deployment-specific secrets, networks, and workload plugins.

### Redis integration tests

Redis integration tests require `JOBSTREAM_TEST_REDIS_URI` to point to a dedicated disposable Redis instance bound to loopback on a non-default port. The repository includes `compose.test-redis.yaml` for an isolated test service at `127.0.0.1:6381`, with no persistent volume. The test support rejects non-loopback hosts, port 6379, and nonzero database paths. CLI integration tests explicitly receive the same host and port from the URI, and test cleanup targets only that configured test instance.

On Windows, run the entire test suite with:

```powershell
.\test.bat
```

The script starts the dedicated Compose service if needed and sets `JOBSTREAM_TEST_REDIS_URI=redis://127.0.0.1:6381/0`, `JOBSTREAM_REDIS_HOST=127.0.0.1`, and `JOBSTREAM_REDIS_PORT=6381` only for the Maven process. It clean-builds under `target/test-build`, leaving the normal packaged JAR and IDE build output alone. It leaves the test Redis running for repeat runs. Manage that service with `.\test-redis.bat start`, `.\test-redis.bat stop`, and `.\test-redis.bat status`. These scripts target only the project named `jobstream-test-redis` and never operate on the normal development service at port `6379`. The integration tests delete keys from the dedicated test database as part of their setup; do not configure these helpers to point at any Redis instance containing data you want to keep.
