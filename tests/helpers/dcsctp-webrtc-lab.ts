import { execFile, spawn, type ChildProcess } from 'node:child_process'
import { mkdir } from 'node:fs/promises'
import net from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import {
  GenericContainer,
  Network,
  Wait,
  type StartedNetwork,
  type StartedTestContainer,
} from 'testcontainers'

const execFileAsync = promisify(execFile)
const CONTROL_PORT = 8080
const DEFAULT_IMAGE = 'rust:1-bookworm'

export type DcsctpLabOptions = {
  bandwidth?: string
  image?: string
  installIproute2?: boolean
  packetLossPercent?: number
  queuePackets?: number
  rttMs?: number
  networkMode?: 'isolated' | 'host'
  shapeTraffic?: boolean
}

export type DcsctpPeer = {
  baseUrl: string
  container?: StartedTestContainer
  label: string
  process?: ChildProcess
}

export type DcsctpWebRtcLab = {
  bandwidth: string
  network: StartedNetwork | null
  peers: {
    receiver: DcsctpPeer
    sender: DcsctpPeer
  }
  readTrafficControl: () => Promise<Record<string, string>>
  rttMs: number
  close: () => Promise<void>
}

type DcsctpRequestOptions = {
  method?: string
  timeoutMs?: number
  body?: unknown
}

function envNumber(name: string, fallback: number): number {
  const raw = process.env[name]
  if (raw === undefined || raw.trim() === '') return fallback
  const value = Number(raw)
  return Number.isFinite(value) ? value : fallback
}

function envBoolean(name: string, fallback: boolean): boolean {
  const raw = process.env[name]
  if (raw === undefined || raw.trim() === '') return fallback
  return raw !== '0' && raw.toLowerCase() !== 'false'
}

function errorMessage(err: unknown): string {
  if (err instanceof Error) return err.message
  return String(err)
}

function normalizeRustArch(arch: string): string {
  if (arch === 'x86_64' || arch === 'x64' || arch === 'amd64') return 'x86_64'
  if (arch === 'aarch64' || arch === 'arm64') return 'aarch64'
  return arch
}

function rustTarget(osName: string, arch: string): string {
  const normalizedArch = normalizeRustArch(arch)
  if (osName === 'linux') return `${normalizedArch}-unknown-linux-gnu`
  if (osName === 'darwin') return `${normalizedArch}-apple-darwin`
  return `${normalizedArch}-${osName}`
}

async function dockerServerArch(): Promise<string> {
  try {
    const { stdout } = await execFileAsync('docker', ['version', '--format', '{{.Server.Arch}}'], {
      timeout: 5_000,
    })
    return normalizeRustArch(stdout.trim())
  } catch {
    return normalizeRustArch(process.arch)
  }
}

export async function buildDcsctpPeerBinary(target: 'host' | 'linux'): Promise<string> {
  const projectRoot = process.cwd()
  const binaryDir = path.join(projectRoot, '.bin')
  await mkdir(binaryDir, { recursive: true })
  if (target === 'linux') {
    const binaryPath = path.join(binaryDir, 'dcsctp-peer-linux-x86_64')
    await execFileAsync(
      'docker',
      [
        'run',
        '--rm',
        '--platform',
        'linux/amd64',
        '-v',
        `${projectRoot}:/work`,
        '-w',
        '/work/dcsctp-peer',
        'rust:1-bookworm',
        'cargo',
        'build',
        '--release',
      ],
      {
        maxBuffer: 20 * 1024 * 1024,
        timeout: 240_000,
      },
    )
    await execFileAsync('cp', [
      path.join(projectRoot, 'dcsctp-peer', 'target', 'release', 'dcsctp-peer'),
      binaryPath,
    ])
    return binaryPath
  }
  const osName = os.platform()
  const arch = normalizeRustArch(os.arch())
  const triple = rustTarget(osName, arch)
  const binaryPath = path.join(binaryDir, `dcsctp-peer-${triple}`)
  await execFileAsync('cargo', ['build', '--release', '--target', triple], {
    cwd: path.join(projectRoot, 'dcsctp-peer'),
    env: process.env,
    maxBuffer: 20 * 1024 * 1024,
    timeout: 180_000,
  })
  await execFileAsync('cp', [path.join(projectRoot, 'dcsctp-peer', 'target', triple, 'release', 'dcsctp-peer'), binaryPath])
  return binaryPath
}

async function findFreePort(): Promise<number> {
  const server = net.createServer()
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => resolve())
  })
  const address = server.address()
  await new Promise<void>((resolve) => server.close(() => resolve()))
  if (!address || typeof address === 'string') throw new Error('Could not allocate a local port')
  return address.port
}

async function waitForHttp(baseUrl: string): Promise<void> {
  const deadline = Date.now() + 30_000
  let lastError = ''
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`${baseUrl}/health`)
      if (response.ok) return
      lastError = `HTTP ${response.status}`
    } catch (err) {
      lastError = errorMessage(err)
    }
    await new Promise((resolve) => setTimeout(resolve, 250))
  }
  throw new Error(`dcSCTP peer control endpoint was not ready at ${baseUrl}: ${lastError}`)
}

export async function startDcsctpHostPeer(label: string, binaryPath: string): Promise<DcsctpPeer> {
  const port = await findFreePort()
  const peerProcess = spawn(binaryPath, ['--addr', `127.0.0.1:${port}`], {
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let stderr = ''
  peerProcess.stderr.on('data', (chunk) => {
    stderr += String(chunk)
  })
  const baseUrl = `http://127.0.0.1:${port}`
  try {
    await waitForHttp(baseUrl)
    return { baseUrl, label, process: peerProcess }
  } catch (err) {
    peerProcess.kill()
    throw new Error(`${errorMessage(err)}\n${stderr.trim()}`)
  }
}

function dcsctpContainerCommand(installIproute2: boolean): string {
  return `
set -euo pipefail
if ! command -v tc >/dev/null 2>&1; then
  if [ "${installIproute2 ? '1' : '0'}" = "1" ]; then
    export DEBIAN_FRONTEND=noninteractive
    apt-get update
    apt-get install -y --no-install-recommends iproute2 ca-certificates
    rm -rf /var/lib/apt/lists/*
  else
    echo "tc is not installed; use DCSCTP_WEBRTC_INSTALL_IPROUTE2=1 or a custom image with tc" >&2
    exit 1
  fi
fi
exec /usr/local/bin/dcsctp-peer --addr 0.0.0.0:${CONTROL_PORT}
`
}

export async function startDcsctpDockerPeer(
  network: StartedNetwork,
  label: string,
  binaryPath: string,
  options: Required<
    Pick<DcsctpLabOptions, 'bandwidth' | 'image' | 'installIproute2' | 'queuePackets' | 'rttMs' | 'shapeTraffic'>
  > &
    Pick<DcsctpLabOptions, 'packetLossPercent'>,
): Promise<DcsctpPeer> {
  let containerRequest = new GenericContainer(options.image)
    .withAddedCapabilities('NET_ADMIN')
    .withCopyFilesToContainer([
      { source: binaryPath, target: '/usr/local/bin/dcsctp-peer', mode: 0o755 },
    ])
    .withCommand(['bash', '-lc', dcsctpContainerCommand(options.installIproute2)])
    .withExposedPorts(CONTROL_PORT)
    .withNetwork(network)
    .withStartupTimeout(240_000)
    .withWaitStrategy(Wait.forHttp('/health', CONTROL_PORT))
  if ((process.env.DCSCTP_WEBRTC_DOCKER_ARCH ?? 'x86_64') === 'x86_64') {
    containerRequest = containerRequest.withPlatform('linux/amd64')
  }
  const container = await containerRequest.start()

  try {
    if (options.shapeTraffic) {
      await shapeContainerTraffic(container, label, options)
    }
    return {
      baseUrl: `http://${container.getHost()}:${container.getMappedPort(CONTROL_PORT)}`,
      container,
      label,
    }
  } catch (err) {
    await container.stop().catch(() => {})
    throw err
  }
}

async function shapeContainerTraffic(
  container: StartedTestContainer,
  label: string,
  options: Required<Pick<DcsctpLabOptions, 'bandwidth' | 'queuePackets' | 'rttMs'>> &
    Pick<DcsctpLabOptions, 'packetLossPercent'>,
): Promise<void> {
  const oneWayDelayMs = Math.max(0, options.rttMs / 2)
  const loss =
    options.packetLossPercent && options.packetLossPercent > 0
      ? ` loss ${options.packetLossPercent}%`
      : ''
  const rate =
    options.bandwidth === 'none' || options.bandwidth === '0' ? '' : ` rate ${options.bandwidth}`
  const qdisc = `netem delay ${Number.isInteger(oneWayDelayMs) ? oneWayDelayMs : Number(oneWayDelayMs.toFixed(3))}ms${rate}${loss} limit ${options.queuePackets}`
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

export async function startDcsctpWebRtcLab(options: DcsctpLabOptions = {}): Promise<DcsctpWebRtcLab> {
  const networkMode: 'isolated' | 'host' =
    options.networkMode ??
    (envBoolean('DCSCTP_WEBRTC_HOST_NETWORK', false) ||
    process.env.DCSCTP_WEBRTC_NETWORK_MODE === 'host' ||
    process.env.WEBRTC_LAB_MODE === 'host'
      ? 'host'
      : 'isolated')
  if (String(networkMode) === 'host') {
    throw new Error('Host network mode has been removed. Use isolated Docker tc mode.')
  }
  const required = {
    bandwidth: options.bandwidth ?? process.env.DCSCTP_WEBRTC_BANDWIDTH ?? 'none',
    image: options.image ?? process.env.DCSCTP_WEBRTC_IMAGE ?? DEFAULT_IMAGE,
    installIproute2: options.installIproute2 ?? process.env.DCSCTP_WEBRTC_INSTALL_IPROUTE2 !== '0',
    networkMode,
    queuePackets: options.queuePackets ?? envNumber('DCSCTP_WEBRTC_QUEUE_PACKETS', 30_000),
    rttMs: options.rttMs ?? envNumber('DCSCTP_WEBRTC_RTT_MS', 40),
    shapeTraffic:
      networkMode === 'host'
        ? false
        : (options.shapeTraffic ?? process.env.DCSCTP_WEBRTC_SHAPE !== '0'),
  }
  const packetLossPercent =
    options.packetLossPercent ?? envNumber('DCSCTP_WEBRTC_PACKET_LOSS_PERCENT', 0)
  const containers: StartedTestContainer[] = []
  const processes: ChildProcess[] = []
  let network: StartedNetwork | null = null

  try {
    const binaryPath = await buildDcsctpPeerBinary(networkMode === 'host' ? 'host' : 'linux')
    let receiver: DcsctpPeer
    let sender: DcsctpPeer
    if (networkMode === 'host') {
      ;[receiver, sender] = await Promise.all([
        startDcsctpHostPeer('receiver', binaryPath),
        startDcsctpHostPeer('sender', binaryPath),
      ])
      processes.push(receiver.process!, sender.process!)
    } else {
      network = await new Network().start()
      ;[receiver, sender] = await Promise.all([
        startDcsctpDockerPeer(network, 'receiver', binaryPath, { ...required, packetLossPercent }),
        startDcsctpDockerPeer(network, 'sender', binaryPath, { ...required, packetLossPercent }),
      ])
      containers.push(receiver.container!, sender.container!)
    }

    return {
      bandwidth: required.shapeTraffic ? required.bandwidth : 'unshaped',
      network,
      peers: { receiver, sender },
      rttMs: required.rttMs,
      readTrafficControl: async () => {
        if (networkMode === 'host') {
          return {
            receiver: 'host dcSCTP process; no container qdisc',
            sender: 'host dcSCTP process; no container qdisc',
          }
        }
        return {
          receiver: (
            await receiver.container!.exec([
              'bash',
              '-lc',
              `for dev in $(ip -o link show up | awk -F': ' '$2 != "lo" { sub(/@.*/, "", $2); print $2 }'); do echo "$dev: $(tc qdisc show dev "$dev")"; done`,
            ])
          ).stdout.trim(),
          sender: (
            await sender.container!.exec([
              'bash',
              '-lc',
              `for dev in $(ip -o link show up | awk -F': ' '$2 != "lo" { sub(/@.*/, "", $2); print $2 }'); do echo "$dev: $(tc qdisc show dev "$dev")"; done`,
            ])
          ).stdout.trim(),
        }
      },
      close: async () => {
        for (const child of processes) child.kill()
        await Promise.allSettled(containers.map((container) => container.stop()))
        await network?.stop().catch(() => {})
      },
    }
  } catch (err) {
    for (const child of processes) child.kill()
    await Promise.allSettled(containers.map((container) => container.stop()))
    await network?.stop().catch(() => {})
    throw err
  }
}

export async function dcsctpRequest<T>(
  peer: DcsctpPeer,
  endpoint: string,
  options: DcsctpRequestOptions = {},
): Promise<T> {
  const controller = new AbortController()
  const timeout = setTimeout(() => controller.abort(), options.timeoutMs ?? 30_000)
  try {
    const response = await fetch(`${peer.baseUrl}${endpoint}`, {
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
      headers: options.body === undefined ? undefined : { 'content-type': 'application/json' },
      method: options.method ?? (options.body === undefined ? 'GET' : 'POST'),
      signal: controller.signal,
    })
    if (!response.ok) {
      throw new Error(`${response.status} ${response.statusText}: ${await response.text()}`)
    }
    return (await response.json()) as T
  } finally {
    clearTimeout(timeout)
  }
}

export async function dcsctpUdpAddress(peer: DcsctpPeer, udpAddress: string): Promise<string> {
  if (!peer.container) {
    return udpAddress.replace(/^0\.0\.0\.0:/, '127.0.0.1:')
  }
  const port = udpAddress.split(':').at(-1)
  if (!port) throw new Error(`Invalid dcSCTP UDP address: ${udpAddress}`)
  const ip = (
    await peer.container.exec(['bash', '-lc', "hostname -i | awk '{print $1}'"])
  ).stdout.trim()
  return `${ip}:${port}`
}
