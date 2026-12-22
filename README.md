# Zabbix Stress Test

An open-loop load generator for the Zabbix trapper protocol, written in Go. It sends values directly without requiring `zabbix_sender`.

## Features

- Fixed-rate and stepped ramp load tests.
- Open-loop scheduling: server overload is reported as latency, dropped packets, or errors instead of reducing the requested rate.
- Concurrent connections and configurable packet size.
- Optional zlib compression.
- Automatic provisioning of a host group, hosts, and trapper items through the Zabbix JSON-RPC API.
- Optional post-test verification through the API.
- Adaptive API request pacing and retries for transient HTTP errors.

## Requirements

- Go 1.26 or newer.
- A Zabbix server or proxy that you are authorized to load-test.
- Docker with Docker Compose for the optional local Zabbix environment.

## Build

```bash
git clone https://github.com/JvstTeo/zabbix-stress-test.git
cd zabbix-stress-test
go build -o bin/zabbix-stress-test .
```

Build and run static analysis:

```bash
go build ./...
go vet ./...
```

The project currently has no automated tests. They will be added later.
Once available, run them with:


```bash
go test ./...
```

## Quick start

### 1. Start a local Zabbix environment (optional)

```bash
docker compose up -d
```

The compose file exposes the Zabbix web interface on `127.0.0.1:8080` and the trapper on `127.0.0.1:10051`. Wait for the services to become ready before provisioning. This environment uses development credentials and is not intended for production.

### 2. Provision test objects

Set API credentials through the environment to avoid exposing the password in shell history:

```bash
export ZBX_USER='your-api-user'
export ZBX_PASSWORD='your-api-password'
```

Create enough hosts and items for a fixed 50,000 NVPS test:

```bash
./bin/zabbix-stress-test \
  -provision \
  -api http://127.0.0.1:8080/api_jsonrpc.php \
  -nvps 50000 \
  -items 2048
```

Provisioning reuses existing resources in the `stress-test` host group. It stops if a host with the same name already exists outside that group, leaving the host and its items unchanged.

For a ramp test, provision using the maximum planned rate so all required hosts exist in advance:

```bash
./bin/zabbix-stress-test \
  -provision \
  -api http://127.0.0.1:8080/api_jsonrpc.php \
  -ramp \
  -max-nvps 200000
```

### 3. Run a fixed-rate test

```bash
./bin/zabbix-stress-test \
  -server 127.0.0.1:10051 \
  -api http://127.0.0.1:8080/api_jsonrpc.php \
  -nvps 50000 \
  -items 2048 \
  -duration 60s
```

The API URL is optional. Without it, the load test still runs, but API verification is skipped. Use `-verify=false` to disable verification when an API URL is provided.

### 4. Find the sustainable rate with a ramp test

```bash
./bin/zabbix-stress-test \
  -server 127.0.0.1:10051 \
  -api http://127.0.0.1:8080/api_jsonrpc.php \
  -ramp \
  -nvps 10000 \
  -step 10000 \
  -step-time 20s \
  -max-nvps 200000
```

A step passes when the measured accepted rate reaches `tolerance * target` and there are no rejected values, packet errors, or dropped packets. The default tolerance is `0.97`.

## Host and item calculation

By default, the host count is `ceil(nvps/items)`, and hosts are named `stress-test01`, `stress-test02`, and so on. Use `-hosts N` to override the calculated count. With `-ramp`, provisioning calculates the host count from `-max-nvps`.

Post-test API verification checks up to 200 items on the first host and reports how many received a value after the test started.

## Common flags

| Flag | Default | Description |
| --- | --- | --- |
| `-server` | `127.0.0.1:10051` | Zabbix server or proxy trapper address |
| `-hosts` | `0` | Host count; `0` calculates it automatically |
| `-items` | `2048` | Trapper items per host |
| `-nvps` | `40960` | Target NVPS, or initial NVPS in ramp mode |
| `-duration` | `60s` | Fixed-test duration |
| `-batch` | `1000` | Values per trapper packet |
| `-workers` | `32` | Concurrent connections |
| `-timeout` | `10s` | Timeout per packet |
| `-compress` | `false` | Enable zlib packet compression |
| `-ramp` | `false` | Enable stepped ramp mode |
| `-step` | `10000` | NVPS increment per ramp step |
| `-step-time` | `20s` | Duration of each ramp step |
| `-max-nvps` | `2000000` | Maximum NVPS in ramp mode |
| `-tolerance` | `0.97` | Minimum accepted-to-target ratio for a passing step |
| `-api-rate` | `5` | Maximum API requests per second; `0` disables pacing |
| `-api-batch` | `200` | Items per `item.create` request |

Run `./bin/zabbix-stress-test -h` for the complete flag list.

## Cleanup

Stop the optional local environment:

```bash
docker compose down
```

## Warning

High NVPS rates can overload the target server, proxy, database, and network. Run this tool only against systems you own or are explicitly authorized to test.

## License

Distributed under the [MIT License](LICENSE). Copyright (c) 2026 Theodor.
