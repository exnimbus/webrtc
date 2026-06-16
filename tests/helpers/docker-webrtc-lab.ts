import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { chromium, type Browser, type Page } from '@playwright/test'
import {
  GenericContainer,
  Network,
  Wait,
  type StartedNetwork,
  type StartedTestContainer,
} from 'testcontainers'

const CDP_PORT = 9222
const CDP_PROXY_PORT = 9223
const BAKED_FILE_PORT = 9230
const SENDER_HOST_PORT_OFFSET = 100
const DEFAULT_IMAGE = 'mcr.microsoft.com/playwright:v1.58.2-noble'
const DEFAULT_BAKED_FILE_BYTES = 1024 * 1024 * 1024
const execFileAsync = promisify(execFile)

export type DockerWebRtcLabOptions = {
  bakedFileBytes?: number
  bandwidth?: string
  image?: string
  installIproute2?: boolean
  packetLossPercent?: number
  queuePackets?: number
  rttMs?: number
  networkMode?: 'isolated' | 'host'
  shapeTraffic?: boolean
  useBakedFile?: boolean
}

export type DockerPeer = {
  bakedFile: DockerBakedFile | null
  browser: Browser
  container: StartedTestContainer
  cdpEndpoint: string
  label: string
}

export type DockerBakedFile = {
  bytes: number
  fileName: string
  url: string
}

export type DockerWebRtcLab = {
  bakedFile: DockerBakedFile | null
  bandwidth: string
  peers: {
    receiver: DockerPeer
    sender: DockerPeer
  }
  rttMs: number
  network: StartedNetwork | null
  newPage: (peer: DockerPeer) => Promise<Page>
  readTrafficControl: () => Promise<Record<string, string>>
  close: () => Promise<void>
}

function envNumber(name: string, fallback: number): number {
  const raw = process.env[name]
  if (raw === undefined || raw.trim() === '') return fallback
  const value = Number(raw)
  return Number.isFinite(value) ? value : fallback
}

function errorMessage(err: unknown): string {
  if (err instanceof Error) return err.message
  return String(err)
}

function envBoolean(name: string, fallback: boolean): boolean {
  const raw = process.env[name]
  if (raw === undefined || raw.trim() === '') return fallback
  return raw !== '0' && raw.toLowerCase() !== 'false'
}

function formatTcMilliseconds(value: number): string {
  return Number.isInteger(value) ? `${value}ms` : `${Number(value.toFixed(3))}ms`
}

function parseDockerHost(raw: string): string | null {
  const trimmed = raw.trim()
  if (!trimmed) return null
  try {
    const parsed = JSON.parse(trimmed)
    return typeof parsed === 'string' && parsed ? parsed : null
  } catch {
    return trimmed
  }
}

async function activeDockerContextHost(): Promise<string | null> {
  try {
    const { stdout } = await execFileAsync(
      'docker',
      ['context', 'inspect', '--format', '{{json .Endpoints.docker.Host}}'],
      { timeout: 5_000 },
    )
    return parseDockerHost(stdout)
  } catch {
    return null
  }
}

async function configureDockerRuntimeEnvironment(): Promise<void> {
  if (!process.env.DOCKER_HOST) {
    const dockerHost = await activeDockerContextHost()
    if (dockerHost) process.env.DOCKER_HOST = dockerHost
  }
}

async function assertDockerRuntimeReachable(): Promise<void> {
  try {
    await execFileAsync('docker', ['info'], { timeout: 10_000 })
  } catch (err) {
    const dockerHost = process.env.DOCKER_HOST ?? 'Testcontainers default socket discovery'
    throw new Error(
      `Docker is not reachable, so the Docker WebRTC benchmark cannot start containers. ` +
        `Start Docker Desktop or another Docker-compatible daemon and retry. ` +
        `Resolved Docker host: ${dockerHost}. docker info failed with: ${errorMessage(err)}`,
    )
  }
}

function chromeCommand(
  secureOrigin: string,
  installIproute2: boolean,
  bakedFileBytes: number,
  ports: { bakedFilePort: number; cdpPort: number; cdpProxyPort: number },
): string {
  return `
set -euo pipefail

if ! command -v tc >/dev/null 2>&1 || ! command -v socat >/dev/null 2>&1; then
  if [ "${installIproute2 ? '1' : '0'}" = "1" ]; then
    export DEBIAN_FRONTEND=noninteractive
    apt-get update
    apt-get install -y --no-install-recommends iproute2 socat
    rm -rf /var/lib/apt/lists/*
  else
    echo "tc or socat is not installed; use DOCKER_WEBRTC_INSTALL_IPROUTE2=1 or a custom image with both tools" >&2
    exit 1
  fi
fi

CHROME_BIN="\${CHROME_BIN:-}"
if [ -z "$CHROME_BIN" ]; then
  CHROME_BIN="$(find /ms-playwright -path '*/chrome-linux/chrome' -type f -print -quit)"
fi
if [ -z "$CHROME_BIN" ]; then
  CHROME_BIN="$(command -v chromium || command -v chromium-browser || command -v google-chrome || command -v chrome || true)"
fi
if [ -z "$CHROME_BIN" ]; then
  echo "Could not find a Chromium/Chrome binary in the container" >&2
  exit 1
fi

if [ "${bakedFileBytes}" != "0" ]; then
  export FP_BAKED_FILE_BYTES="${bakedFileBytes}"
  export FP_BAKED_FILE_PATH="/tmp/filesplus-fixtures/random.bin"
  export FP_BAKED_FILE_PORT="${ports.bakedFilePort}"
  cat >/tmp/filesplus-fixture-server.cjs <<'NODE'
const crypto = require('node:crypto')
const fs = require('node:fs')
const http = require('node:http')
const path = require('node:path')
const { URL } = require('node:url')

const filePath = process.env.FP_BAKED_FILE_PATH
const fileBytes = Number(process.env.FP_BAKED_FILE_BYTES || 0)
const port = Number(process.env.FP_BAKED_FILE_PORT || 9230)
const chunkBytes = 4 * 1024 * 1024

function ensureRandomFile() {
  fs.mkdirSync(path.dirname(filePath), { recursive: true })
  if (fs.existsSync(filePath) && fs.statSync(filePath).size === fileBytes) return

  const partialPath = filePath + '.partial'
  const fd = fs.openSync(partialPath, 'w')
  const chunk = Buffer.allocUnsafe(chunkBytes)
  let written = 0
  try {
    while (written < fileBytes) {
      const size = Math.min(chunk.length, fileBytes - written)
      crypto.randomFillSync(chunk.subarray(0, size))
      fs.writeSync(fd, chunk, 0, size, written)
      written += size
    }
  } finally {
    fs.closeSync(fd)
  }
  fs.renameSync(partialPath, filePath)
}

function rangeFromHeader(rangeHeader, fileSize) {
  if (!rangeHeader) return { start: 0, end: fileSize - 1, partial: false }
  const match = /^bytes=(\\d+)-(\\d*)$/.exec(rangeHeader)
  if (!match) return null
  const start = Number(match[1])
  const end = match[2] ? Number(match[2]) : fileSize - 1
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < 0 || end < start || start >= fileSize) {
    return null
  }
  return { start, end: Math.min(end, fileSize - 1), partial: true }
}

function corsHeaders() {
  return {
    'Access-Control-Allow-Headers': 'Range',
    'Access-Control-Allow-Methods': 'GET,HEAD,OPTIONS',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Expose-Headers': 'Accept-Ranges,Content-Length,Content-Range',
    'Accept-Ranges': 'bytes',
  }
}

if (process.argv[2] === 'generate') {
  ensureRandomFile()
  process.exit(0)
}

const fileSize = fs.statSync(filePath).size
http.createServer((req, res) => {
  const headers = corsHeaders()
  if (req.method === 'OPTIONS') {
    res.writeHead(204, headers)
    res.end()
    return
  }

  const url = new URL(req.url || '/', 'http://127.0.0.1')
  if (url.pathname !== '/random.bin') {
    res.writeHead(404, headers)
    res.end('not found')
    return
  }

  const range = rangeFromHeader(req.headers.range, fileSize)
  if (!range) {
    res.writeHead(416, { ...headers, 'Content-Range': 'bytes */' + fileSize })
    res.end()
    return
  }

  const contentLength = range.end - range.start + 1
  const responseHeaders = {
    ...headers,
    'Content-Type': 'application/octet-stream',
    'Content-Length': contentLength,
  }
  if (range.partial) {
    responseHeaders['Content-Range'] = 'bytes ' + range.start + '-' + range.end + '/' + fileSize
  }
  res.writeHead(range.partial ? 206 : 200, responseHeaders)
  if (req.method === 'HEAD') {
    res.end()
    return
  }
  fs.createReadStream(filePath, { start: range.start, end: range.end }).pipe(res)
}).listen(port, '127.0.0.1', () => {
  console.log('Raw WebRTC fixture server listening on 127.0.0.1:' + port + ', fileBytes=' + fileSize)
})
NODE
  node /tmp/filesplus-fixture-server.cjs generate
  node /tmp/filesplus-fixture-server.cjs serve &
fi

socat TCP-LISTEN:${ports.cdpProxyPort},fork,reuseaddr,bind=0.0.0.0 TCP:127.0.0.1:${ports.cdpPort} &

exec "$CHROME_BIN" \\
  --headless=new \\
  --no-sandbox \\
  --disable-dev-shm-usage \\
  --remote-debugging-address=0.0.0.0 \\
  --remote-debugging-port=${ports.cdpPort} \\
  --remote-allow-origins=* \\
  --force-webrtc-ip-handling-policy=default_public_and_private_interfaces \\
  --disable-background-timer-throttling \\
  --disable-backgrounding-occluded-windows \\
  --disable-renderer-backgrounding \\
  --disable-features=BlockInsecurePrivateNetworkRequests,PrivateNetworkAccessSendPreflights,PrivateNetworkAccessRespectPreflightResults,WebRtcHideLocalIpsWithMdns \\
  --enable-features=FileSystemAccessAPI \\
  --unsafely-treat-insecure-origin-as-secure=${secureOrigin} \\
  --user-data-dir=/tmp/filesplus-chrome \\
  about:blank
`
}

async function startBrowserContainer(
  network: StartedNetwork | null,
  label: string,
  options: Required<
    Pick<
      DockerWebRtcLabOptions,
      | 'bandwidth'
      | 'image'
      | 'installIproute2'
      | 'queuePackets'
      | 'rttMs'
      | 'networkMode'
      | 'shapeTraffic'
    >
  > &
    Pick<DockerWebRtcLabOptions, 'bakedFileBytes' | 'packetLossPercent'>,
): Promise<DockerPeer> {
  const bakedFileBytes = Math.max(0, Math.floor(options.bakedFileBytes ?? 0))
  const portOffset = options.networkMode === 'host' && label === 'sender' ? SENDER_HOST_PORT_OFFSET : 0
  const ports = {
    bakedFilePort: BAKED_FILE_PORT + portOffset,
    cdpPort: CDP_PORT + portOffset,
    cdpProxyPort: CDP_PROXY_PORT + portOffset,
  }
  let containerRequest = new GenericContainer(options.image)
    .withAddedCapabilities('NET_ADMIN')
    .withSharedMemorySize(1024 * 1024 * 1024)
    .withCommand([
      'bash',
      '-lc',
      chromeCommand('http://localhost', options.installIproute2, bakedFileBytes, ports),
    ])
    .withStartupTimeout(240_000)

  if (options.networkMode === 'host') {
    containerRequest = containerRequest.withNetworkMode('host')
  } else {
    if (!network) throw new Error('A Docker network is required when host networking is disabled')
    containerRequest = containerRequest
      .withNetwork(network)
      .withExposedPorts(ports.cdpProxyPort)
      .withWaitStrategy(Wait.forHttp('/json/version', ports.cdpProxyPort))
  }

  const container = await containerRequest.start()

  try {
    const cdpEndpoint =
      options.networkMode === 'host'
        ? `http://127.0.0.1:${ports.cdpProxyPort}`
        : `http://${container.getHost()}:${container.getMappedPort(ports.cdpProxyPort)}`
    await waitForCdpEndpoint(cdpEndpoint)
    await waitForBakedFixture(container, label, bakedFileBytes, ports.bakedFilePort)
    if (options.shapeTraffic) {
      await shapeContainerTraffic(container, label, options)
    }
    const browser = await chromium.connectOverCDP(cdpEndpoint)
    return {
      bakedFile:
        bakedFileBytes > 0
          ? {
              bytes: bakedFileBytes,
              fileName: 'random.bin',
              url: `http://127.0.0.1:${ports.bakedFilePort}/random.bin`,
            }
          : null,
      browser,
      container,
      cdpEndpoint,
      label,
    }
  } catch (err) {
    await container.stop().catch(() => {})
    throw err
  }
}

async function waitForCdpEndpoint(cdpEndpoint: string): Promise<void> {
  const deadline = Date.now() + 30_000
  let lastError = ''

  while (Date.now() < deadline) {
    try {
      const response = await fetch(`${cdpEndpoint}/json/version`)
      if (response.ok) return
      lastError = `HTTP ${response.status}`
    } catch (err) {
      lastError = errorMessage(err)
    }
    await new Promise((resolve) => setTimeout(resolve, 250))
  }

  throw new Error(`Chrome CDP endpoint was not ready at ${cdpEndpoint}: ${lastError}`)
}

async function waitForBakedFixture(
  container: StartedTestContainer,
  label: string,
  expectedBytes: number,
  bakedFilePort: number,
): Promise<void> {
  if (expectedBytes <= 0) return

  const deadline = Date.now() + 30_000
  let lastError = ''
  while (Date.now() < deadline) {
    const result = await container.exec([
      'node',
      '-e',
      `
const http = require('node:http')
const expectedBytes = ${expectedBytes}
const request = http.request({
  method: 'GET',
  hostname: '127.0.0.1',
  port: ${bakedFilePort},
  path: '/random.bin',
  headers: { Range: 'bytes=0-0' },
  timeout: 2000,
}, (response) => {
  const contentLength = Number(response.headers['content-length'] || 0)
  const contentRange = response.headers['content-range']
  response.resume()
  response.on('end', () => {
    if (
      response.statusCode === 206 &&
      contentLength === 1 &&
      contentRange === 'bytes 0-0/' + expectedBytes
    ) {
      process.exit(0)
    }
    console.error('status=' + response.statusCode + ' length=' + contentLength + ' range=' + contentRange)
    process.exit(1)
  })
})
request.on('timeout', () => request.destroy(new Error('timed out')))
request.on('error', (error) => {
  console.error(error.message)
  process.exit(1)
})
request.end()
`,
    ])
    if (result.exitCode === 0) return

    lastError = result.stderr || result.stdout || `exit ${result.exitCode}`
    await new Promise((resolve) => setTimeout(resolve, 250))
  }

  throw new Error(
    `Baked fixture in ${label} container was not ready before benchmark setup: ${lastError}`,
  )
}

async function shapeContainerTraffic(
  container: StartedTestContainer,
  label: string,
  options: Required<Pick<DockerWebRtcLabOptions, 'bandwidth' | 'queuePackets' | 'rttMs'>> &
    Pick<DockerWebRtcLabOptions, 'packetLossPercent'>,
): Promise<void> {
  const oneWayDelayMs = Math.max(0, options.rttMs / 2)
  const loss =
    options.packetLossPercent && options.packetLossPercent > 0
      ? ` loss ${options.packetLossPercent}%`
      : ''
  const rate =
    options.bandwidth === 'none' || options.bandwidth === '0' ? '' : ` rate ${options.bandwidth}`
  const qdisc = `netem delay ${formatTcMilliseconds(oneWayDelayMs)}${rate}${loss} limit ${options.queuePackets}`
  const command = `
set -euo pipefail
for dev in $(ip -o link show up | awk -F': ' '$2 != "lo" { sub(/@.*/, "", $2); print $2 }'); do
  tc qdisc replace dev "$dev" root ${qdisc}
done
`
  const result = await container.exec(['bash', '-lc', command])
  if (result.exitCode !== 0) {
    throw new Error(
      `Failed to apply traffic shaping to ${label}: ${result.stderr || result.stdout || `exit ${result.exitCode}`}`,
    )
  }
}

async function newPage(peer: DockerPeer): Promise<Page> {
  const context = peer.browser.contexts()[0] ?? (await peer.browser.newContext())
  await Promise.allSettled(context.pages().map((page) => page.close()))
  return context.newPage()
}

export async function startDockerWebRtcLab(
  options: DockerWebRtcLabOptions = {},
): Promise<DockerWebRtcLab> {
  const networkMode: 'isolated' | 'host' =
    options.networkMode ??
    (envBoolean('DOCKER_WEBRTC_HOST_NETWORK', false) ||
    process.env.DOCKER_WEBRTC_NETWORK_MODE === 'host'
      ? 'host'
      : 'isolated')
  const required = {
    bandwidth: options.bandwidth ?? process.env.DOCKER_WEBRTC_BANDWIDTH ?? 'none',
    image: options.image ?? process.env.DOCKER_WEBRTC_IMAGE ?? DEFAULT_IMAGE,
    installIproute2: options.installIproute2 ?? process.env.DOCKER_WEBRTC_INSTALL_IPROUTE2 !== '0',
    networkMode,
    queuePackets: options.queuePackets ?? envNumber('DOCKER_WEBRTC_QUEUE_PACKETS', 30_000),
    rttMs: options.rttMs ?? envNumber('DOCKER_WEBRTC_RTT_MS', 40),
    shapeTraffic:
      networkMode === 'host'
        ? false
        : (options.shapeTraffic ?? process.env.DOCKER_WEBRTC_SHAPE !== '0'),
  }
  const packetLossPercent =
    options.packetLossPercent ?? envNumber('DOCKER_WEBRTC_PACKET_LOSS_PERCENT', 0)
  const useBakedFile = options.useBakedFile ?? process.env.DOCKER_WEBRTC_BAKED_FILE === '1'
  const bakedFileBytes = useBakedFile
    ? (options.bakedFileBytes ??
      envNumber('DOCKER_WEBRTC_BAKED_FILE_BYTES', DEFAULT_BAKED_FILE_BYTES))
    : 0
  const containers: StartedTestContainer[] = []
  const browsers: Browser[] = []
  let network: StartedNetwork | null = null

  try {
    await configureDockerRuntimeEnvironment()
    await assertDockerRuntimeReachable()

    network = networkMode === 'host' ? null : await new Network().start()
    const [receiver, sender] = await Promise.all([
      startBrowserContainer(network, 'receiver', {
        ...required,
        bakedFileBytes: 0,
        packetLossPercent,
      }),
      startBrowserContainer(network, 'sender', { ...required, bakedFileBytes, packetLossPercent }),
    ])
    containers.push(receiver.container, sender.container)
    browsers.push(receiver.browser, sender.browser)

    return {
      bakedFile: sender.bakedFile,
      bandwidth: required.shapeTraffic ? required.bandwidth : 'unshaped',
      peers: { receiver, sender },
      rttMs: required.rttMs,
      network,
      newPage,
      readTrafficControl: async () => ({
        receiver: (
          await receiver.container.exec([
            'bash',
            '-lc',
            `for dev in $(ip -o link show up | awk -F': ' '$2 != "lo" { sub(/@.*/, "", $2); print $2 }'); do echo "$dev: $(tc qdisc show dev "$dev")"; done`,
          ])
        ).stdout.trim(),
        sender: (
          await sender.container.exec([
            'bash',
            '-lc',
            `for dev in $(ip -o link show up | awk -F': ' '$2 != "lo" { sub(/@.*/, "", $2); print $2 }'); do echo "$dev: $(tc qdisc show dev "$dev")"; done`,
          ])
        ).stdout.trim(),
      }),
      close: async () => {
        await Promise.allSettled(browsers.map((browser) => browser.close()))
        await Promise.allSettled(containers.map((container) => container.stop()))
        await network?.stop().catch(() => {})
      },
    }
  } catch (err) {
    await Promise.allSettled(browsers.map((browser) => browser.close()))
    await Promise.allSettled(containers.map((container) => container.stop()))
    await network?.stop().catch(() => {})
    throw err
  }
}
