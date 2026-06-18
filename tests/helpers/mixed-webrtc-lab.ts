import { chromium, type Page } from '@playwright/test'
import { Network, type StartedNetwork, type StartedTestContainer } from 'testcontainers'
import {
  assertDockerRuntimeReachable,
  configureDockerRuntimeEnvironment,
  startBrowserContainer,
  type DockerPeer,
  type DockerWebRtcLabOptions,
} from './docker-webrtc-lab'
import {
  buildPionPeerBinary,
  startPionDockerPeer,
  startPionHostPeer,
  type PionPeer,
  type PionLabOptions,
} from './pion-webrtc-lab'

const CHROME_DEFAULT_IMAGE = 'mcr.microsoft.com/playwright:v1.58.2-noble'
const PION_DEFAULT_IMAGE = 'debian:bookworm-slim'

export type MixedPeerImplementation = 'chrome-pion' | 'pion-chrome'

export type MixedWebRtcLab = {
  bandwidth: string
  chrome: DockerPeer | HostChromePeer
  implementation: MixedPeerImplementation
  network: StartedNetwork | null
  pion: PionPeer
  readTrafficControl: () => Promise<Record<string, string>>
  rttMs: number
  newChromePage: () => Promise<Page>
  close: () => Promise<void>
}

type HostChromePeer = {
  browser: Awaited<ReturnType<typeof chromium.launch>>
  label: string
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

async function newChromePage(peer: DockerPeer | HostChromePeer): Promise<Page> {
  const context = peer.browser.contexts()[0] ?? (await peer.browser.newContext())
  await Promise.allSettled(context.pages().map((page) => page.close()))
  return context.newPage()
}

async function startHostChromePeer(label: string): Promise<HostChromePeer> {
  const browser = await chromium.launch({
    headless: true,
    args: [
      '--force-webrtc-ip-handling-policy=default_public_and_private_interfaces',
      '--disable-background-timer-throttling',
      '--disable-backgrounding-occluded-windows',
      '--disable-renderer-backgrounding',
      '--disable-features=WebRtcHideLocalIpsWithMdns',
    ],
  })
  return { browser, label }
}

function commonOptions(): Required<
  Pick<
    DockerWebRtcLabOptions & PionLabOptions,
    | 'bandwidth'
    | 'image'
    | 'installIproute2'
    | 'networkMode'
    | 'queuePackets'
    | 'rttMs'
    | 'shapeTraffic'
  >
> &
  Pick<DockerWebRtcLabOptions & PionLabOptions, 'packetLossPercent'> {
  const networkMode: 'isolated' | 'host' =
    envBoolean('MIXED_WEBRTC_HOST_NETWORK', false) ||
    process.env.MIXED_WEBRTC_NETWORK_MODE === 'host' ||
    process.env.WEBRTC_LAB_MODE === 'host'
      ? 'host'
      : 'isolated'
  if (String(networkMode) === 'host') {
    throw new Error('Host network mode has been removed. Use isolated Docker tc mode.')
  }
  return {
    bandwidth:
      process.env.MIXED_WEBRTC_BANDWIDTH ??
      process.env.PION_WEBRTC_BANDWIDTH ??
      process.env.DOCKER_WEBRTC_BANDWIDTH ??
      'none',
    image: '',
    installIproute2:
      process.env.MIXED_WEBRTC_INSTALL_IPROUTE2 !== '0' &&
      process.env.DOCKER_WEBRTC_INSTALL_IPROUTE2 !== '0' &&
      process.env.PION_WEBRTC_INSTALL_IPROUTE2 !== '0',
    networkMode,
    packetLossPercent: envNumber(
      'MIXED_WEBRTC_PACKET_LOSS_PERCENT',
      envNumber('DOCKER_WEBRTC_PACKET_LOSS_PERCENT', envNumber('PION_WEBRTC_PACKET_LOSS_PERCENT', 0)),
    ),
    queuePackets: envNumber(
      'MIXED_WEBRTC_QUEUE_PACKETS',
      envNumber('DOCKER_WEBRTC_QUEUE_PACKETS', envNumber('PION_WEBRTC_QUEUE_PACKETS', 30_000)),
    ),
    rttMs: envNumber(
      'MIXED_WEBRTC_RTT_MS',
      envNumber('PION_WEBRTC_RTT_MS', envNumber('DOCKER_WEBRTC_RTT_MS', 40)),
    ),
    shapeTraffic: process.env.MIXED_WEBRTC_SHAPE !== '0',
  }
}

export async function startMixedWebRtcLab(
  implementation: MixedPeerImplementation,
): Promise<MixedWebRtcLab> {
  const required = commonOptions()
  const chromeLabel = implementation === 'chrome-pion' ? 'sender' : 'receiver'
  const pionLabel = implementation === 'chrome-pion' ? 'receiver' : 'sender'
  const containers: StartedTestContainer[] = []
  let network: StartedNetwork | null = null
  let chrome: DockerPeer | HostChromePeer | undefined
  let pion: PionPeer | undefined

  try {
    if (required.networkMode === 'host') {
      const binaryPath = await buildPionPeerBinary('host')
      ;[chrome, pion] = await Promise.all([
        startHostChromePeer(chromeLabel),
        startPionHostPeer(pionLabel, binaryPath),
      ])
    } else {
      await configureDockerRuntimeEnvironment()
      await assertDockerRuntimeReachable()
      network = await new Network().start()
      const binaryPath = await buildPionPeerBinary('linux')
      ;[chrome, pion] = await Promise.all([
        startBrowserContainer(network, chromeLabel, {
          ...required,
          image: process.env.MIXED_WEBRTC_CHROME_IMAGE ?? process.env.DOCKER_WEBRTC_IMAGE ?? CHROME_DEFAULT_IMAGE,
          networkMode: 'isolated',
          shapeTraffic: required.shapeTraffic,
        }),
        startPionDockerPeer(network, pionLabel, binaryPath, {
          ...required,
          image: process.env.MIXED_WEBRTC_PION_IMAGE ?? process.env.PION_WEBRTC_IMAGE ?? PION_DEFAULT_IMAGE,
          shapeTraffic: required.shapeTraffic,
        }),
      ])
      containers.push((chrome as DockerPeer).container, pion.container!)
    }
    if (!chrome || !pion) throw new Error('Mixed WebRTC lab did not start both peers')
    const startedChrome = chrome
    const startedPion = pion

    return {
      bandwidth: required.shapeTraffic && required.networkMode !== 'host' ? required.bandwidth : 'unshaped',
      chrome: startedChrome,
      implementation,
      network,
      pion: startedPion,
      rttMs: required.rttMs,
      newChromePage: () => newChromePage(startedChrome),
      readTrafficControl: async () => {
        if (required.networkMode === 'host') {
          return {
            chrome: 'host Chrome process; no container qdisc',
            pion: 'host Pion process; no container qdisc',
          }
        }
        return {
          chrome: (
            await (startedChrome as DockerPeer).container.exec([
              'bash',
              '-lc',
              `for dev in $(ip -o link show up | awk -F': ' '$2 != "lo" { sub(/@.*/, "", $2); print $2 }'); do echo "$dev: $(tc qdisc show dev "$dev")"; done`,
            ])
          ).stdout.trim(),
          pion: (
            await startedPion.container!.exec([
              'bash',
              '-lc',
              `for dev in $(ip -o link show up | awk -F': ' '$2 != "lo" { sub(/@.*/, "", $2); print $2 }'); do echo "$dev: $(tc qdisc show dev "$dev")"; done`,
            ])
          ).stdout.trim(),
        }
      },
      close: async () => {
        await startedChrome.browser.close().catch(() => {})
        startedPion.process?.kill()
        await Promise.allSettled(containers.map((container) => container.stop()))
        await network?.stop().catch(() => {})
      },
    }
  } catch (err) {
    await chrome?.browser.close().catch(() => {})
    pion?.process?.kill()
    await Promise.allSettled(containers.map((container) => container.stop()))
    await network?.stop().catch(() => {})
    throw err
  }
}
