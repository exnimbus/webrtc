import dgram, { type Socket } from 'node:dgram'
import { appendFile } from 'node:fs/promises'
import type { AddressInfo } from 'node:net'
import { expect, test } from '@playwright/test'
import {
  irohRequest,
  startIrohWebRtcLab,
  type IrohAddress,
  type IrohPeer,
} from './helpers/iroh-webrtc-lab'

type SenderResult = {
  bytes: number
  drainWaitMs: number
  elapsedMs: number
  maxBufferedAmount: number
  maxBufferedOverHighWater: number
  maxTotalBufferedAmount: number
  sendCalls: number
  waitMs: number
  waits: number
}

type ReceiverResult = {
  bytes: number
  elapsedMs: number
  messages: number
}

type ResetResponse = {
  address: IrohAddress
  status: string
}

type PacketDelayFlow = {
  dstAddress: string
  dstPort: number
  srcAddress: string
  srcPort: number
}

type PacketDelayHandle = {
  applyOutput?: string
  cleanup: () => Promise<void>
  flows?: PacketDelayFlow[]
  readStats?: () => Promise<PacketDelayStats>
  readStatus?: () => Promise<string>
}

type PacketDelayStats = {
  receiverToSender: {
    bytes: number
    dropped: number
    packets: number
  }
  senderToReceiver: {
    bytes: number
    dropped: number
    packets: number
  }
}

type UdpEndpoint = {
  address: string
  port: number
}

const enabled = process.env.IROH_RTC_BASELINE_BENCH === '1'
const peerImplementation = process.env.IROH_RTC_PEER_IMPLEMENTATION ?? 'iroh-iroh'
const defaultBytes = 100 * 1024 * 1024
const transferBytes = Number(
  process.env.IROH_RTC_BASELINE_BYTES ??
    process.env.DOCKER_RTC_BASELINE_BYTES ??
    process.env.DOCKER_WEBRTC_BYTES ??
    defaultBytes,
)
const chunkBytes = Number(
  process.env.IROH_RTC_BASELINE_CHUNK_BYTES ??
    process.env.DOCKER_RTC_BASELINE_CHUNK_BYTES ??
    64 * 1024,
)
const sendBufferHighWaterBytes = Number(
  process.env.IROH_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    1024 * 1024,
)
const sendBufferLowWaterBytes = Number(
  process.env.IROH_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    512 * 1024,
)
const streamCount = Math.max(
  1,
  Number(process.env.IROH_RTC_BASELINE_STREAMS ?? process.env.DOCKER_RTC_BASELINE_CHANNELS ?? 1),
)
const jsonlPath = process.env.IROH_RTC_BASELINE_JSONL ?? process.env.DOCKER_RTC_BASELINE_JSONL
const experimentName =
  process.env.IROH_RTC_BASELINE_EXPERIMENT ?? process.env.DOCKER_RTC_BASELINE_EXPERIMENT ?? 'default'
const delayMode: string =
  process.env.IROH_RTC_BASELINE_DELAY_MODE ?? process.env.DOCKER_RTC_BASELINE_DELAY_MODE ?? 'tc'
if (delayMode !== 'tc') {
  throw new Error(`Unsupported IROH_RTC_BASELINE_DELAY_MODE: ${delayMode}. Use "tc".`)
}
const configuredRttMs = Number(
  process.env.IROH_WEBRTC_RTT_MS ?? process.env.DOCKER_WEBRTC_RTT_MS ?? 40,
)
const warmupPackets = Math.max(
  0,
  Number(process.env.IROH_RTC_BASELINE_WARMUP_PACKETS ?? process.env.DOCKER_RTC_BASELINE_WARMUP_PACKETS ?? 0),
)
const warmupBytes = Math.max(
  0,
  Number(process.env.IROH_RTC_BASELINE_WARMUP_BYTES ?? process.env.DOCKER_RTC_BASELINE_WARMUP_BYTES ?? 1200),
)
const bufferPollMs = Math.max(
  0,
  Number(process.env.IROH_RTC_BASELINE_BUFFER_POLL_MS ?? process.env.DOCKER_RTC_BASELINE_BUFFER_POLL_MS ?? 1),
)
const labMode = 'docker' as 'docker' | 'host'

async function resetPeer(peer: IrohPeer): Promise<IrohAddress> {
  const reset = await irohRequest<ResetResponse>(peer, '/reset', {
    body: {
      bindAddress: peer.container ? '0.0.0.0:0' : '127.0.0.1:0',
    },
  })
  return reset.address
}

async function connectPeers(
  sender: IrohPeer,
  receiver: IrohPeer,
): Promise<PacketDelayHandle> {
  const [senderAddress, receiverAddress] = await Promise.all([resetPeer(sender), resetPeer(receiver)])
  const packetDelay = await maybePrepareRelayPacketDelay(senderAddress, receiverAddress)
  await irohRequest(sender, '/connect', {
    body: {
      remote: packetDelay.visibleToSender,
    },
    timeoutMs: 60_000,
  })
  return packetDelay.handle
}

async function warmupSender(peer: IrohPeer): Promise<void> {
  await irohRequest(peer, '/warmup', {
    body: { bytes: warmupBytes, packets: warmupPackets },
    timeoutMs: 120_000,
  })
}

async function runSender(peer: IrohPeer): Promise<SenderResult> {
  return irohRequest(peer, '/send', {
    body: {
      bufferPollMs,
      bytes: transferBytes,
      chunkBytes,
      highWater: sendBufferHighWaterBytes,
      lowWater: sendBufferLowWaterBytes,
      streams: streamCount,
    },
    timeoutMs: 10 * 60_000,
  })
}

async function waitForReceiver(peer: IrohPeer): Promise<ReceiverResult> {
  return irohRequest(peer, '/wait', {
    body: { bytes: transferBytes },
    timeoutMs: 10 * 60_000,
  })
}

async function maybePrepareRelayPacketDelay(
  senderAddress: IrohAddress,
  receiverAddress: IrohAddress,
): Promise<{
  handle: PacketDelayHandle
  visibleToSender: IrohAddress
}> {
  if (labMode !== 'host' || delayMode !== 'packet') {
    return {
      handle: { cleanup: async () => {} },
      visibleToSender: receiverAddress,
    }
  }

  return prepareRelayPacketDelay(senderAddress, receiverAddress)
}

function firstEndpoint(address: IrohAddress): UdpEndpoint {
  if (address.addrs.length === 0) throw new Error('Iroh peer did not advertise any direct UDP addresses')
  return parseEndpoint(address.addrs[0]!)
}

function withFirstEndpoint(address: IrohAddress, endpoint: UdpEndpoint): IrohAddress {
  return { ...address, addrs: [endpointString(endpoint)] }
}

function parseEndpoint(value: string): UdpEndpoint {
  const index = value.lastIndexOf(':')
  if (index <= 0) throw new Error(`Invalid UDP endpoint: ${value}`)
  return { address: value.slice(0, index), port: Number(value.slice(index + 1)) }
}

function endpointString(endpoint: UdpEndpoint): string {
  return `${endpoint.address}:${endpoint.port}`
}

async function bindUdpProxySocket(candidate: UdpEndpoint): Promise<{
  endpoint: UdpEndpoint
  socket: Socket
}> {
  const socket = dgram.createSocket(candidate.address.includes(':') ? 'udp6' : 'udp4')
  await new Promise<void>((resolve, reject) => {
    const onError = (error: Error) => {
      socket.close()
      reject(error)
    }
    socket.once('error', onError)
    socket.bind(0, candidate.address, () => {
      socket.off('error', onError)
      resolve()
    })
  })
  const address = socket.address() as AddressInfo
  return {
    endpoint: { ...candidate, port: address.port },
    socket,
  }
}

function sendUdp(socket: Socket, packet: Buffer, target: UdpEndpoint): void {
  socket.send(packet, target.port, target.address, () => undefined)
}

function installUdpRelay(options: {
  delayMs: number
  expectedSourcePort: number
  receiveSocket: Socket
  sendSocket: Socket
  stats: { bytes: number; dropped: number; packets: number }
  target: UdpEndpoint
  timers: Set<ReturnType<typeof setTimeout>>
}): void {
  const { delayMs, expectedSourcePort, receiveSocket, sendSocket, stats, target, timers } = options
  receiveSocket.on('message', (message, info) => {
    if (info.port !== expectedSourcePort) {
      stats.dropped += 1
      return
    }
    stats.bytes += message.byteLength
    stats.packets += 1
    const packet = Buffer.from(message)
    if (delayMs > 0) {
      const timer = setTimeout(() => {
        timers.delete(timer)
        sendUdp(sendSocket, packet, target)
      }, delayMs)
      timers.add(timer)
    } else {
      sendUdp(sendSocket, packet, target)
    }
  })
}

async function closeUdpSocket(socket: Socket): Promise<void> {
  await new Promise<void>((resolve) => {
    socket.close(() => resolve())
  }).catch(() => undefined)
}

async function prepareRelayPacketDelay(
  senderAddress: IrohAddress,
  receiverAddress: IrohAddress,
): Promise<{
  handle: PacketDelayHandle
  visibleToSender: IrohAddress
}> {
  const sender = firstEndpoint(senderAddress)
  const receiver = firstEndpoint(receiverAddress)
  const oneWayMs = Math.max(0, configuredRttMs / 2)
  const [visibleToReceiver, visibleToSender] = await Promise.all([
    bindUdpProxySocket(sender),
    bindUdpProxySocket(receiver),
  ])
  const timers = new Set<ReturnType<typeof setTimeout>>()
  const senderToReceiver = { bytes: 0, dropped: 0, packets: 0 }
  const receiverToSender = { bytes: 0, dropped: 0, packets: 0 }
  installUdpRelay({
    delayMs: oneWayMs,
    expectedSourcePort: sender.port,
    receiveSocket: visibleToSender.socket,
    sendSocket: visibleToReceiver.socket,
    stats: senderToReceiver,
    target: receiver,
    timers,
  })
  installUdpRelay({
    delayMs: oneWayMs,
    expectedSourcePort: receiver.port,
    receiveSocket: visibleToReceiver.socket,
    sendSocket: visibleToSender.socket,
    stats: receiverToSender,
    target: sender,
    timers,
  })
  const readStatus = async () =>
    [
      '# UDP packet proxy',
      `backend=udp-proxy oneWayMs=${oneWayMs} rttMs=${oneWayMs * 2}`,
      `sender->receiver ${endpointString(sender)} -> ${endpointString(visibleToSender.endpoint)} -> ${endpointString(receiver)} Packets: ${senderToReceiver.packets} Bytes: ${senderToReceiver.bytes} Dropped: ${senderToReceiver.dropped}`,
      `receiver->sender ${endpointString(receiver)} -> ${endpointString(visibleToReceiver.endpoint)} -> ${endpointString(sender)} Packets: ${receiverToSender.packets} Bytes: ${receiverToSender.bytes} Dropped: ${receiverToSender.dropped}`,
    ].join('\n')
  const readStats = async () => ({
    receiverToSender: { ...receiverToSender },
    senderToReceiver: { ...senderToReceiver },
  })

  return {
    handle: {
      applyOutput: await readStatus(),
      cleanup: async () => {
        for (const timer of timers) clearTimeout(timer)
        timers.clear()
        await Promise.allSettled([
          closeUdpSocket(visibleToReceiver.socket),
          closeUdpSocket(visibleToSender.socket),
        ])
      },
      flows: [
        {
          dstAddress: receiver.address,
          dstPort: receiver.port,
          srcAddress: sender.address,
          srcPort: sender.port,
        },
      ],
      readStats,
      readStatus,
    },
    visibleToSender: withFirstEndpoint(receiverAddress, visibleToSender.endpoint),
  }
}

test.describe('Iroh QUIC baseline benchmark', () => {
  test.skip(!enabled, 'Set IROH_RTC_BASELINE_BENCH=1 to run the Iroh baseline')
  test.skip(peerImplementation !== 'iroh-iroh', 'Iroh QUIC does not interoperate with WebRTC DataChannel peers')

  test('sends generated bytes over an Iroh QUIC peer pair', async () => {
    test.setTimeout(20 * 60_000)

    const lab = await startIrohWebRtcLab()
    try {
      const trafficControl = await lab.readTrafficControl()
      console.log('\nIroh baseline traffic shaping')
      console.table(trafficControl)

      const packetDelay = await connectPeers(lab.peers.sender, lab.peers.receiver)
      try {
        await warmupSender(lab.peers.sender)
        const startedAt = performance.now()
        const [senderResult, receiverResult] = await Promise.all([
          runSender(lab.peers.sender),
          waitForReceiver(lab.peers.receiver),
        ])
        const elapsedMs = performance.now() - startedAt
        const packetDelayStatus = await packetDelay
          .readStatus?.()
          .catch((error) => `Could not read packet-delay status: ${String(error)}`)
        const packetDelayStats = await packetDelay
          .readStats?.()
          .catch(() => undefined)
        const result = {
          bandwidth: lab.bandwidth,
          bytes: transferBytes,
          candidateType: null,
          channelCount: streamCount,
          chunkBytes,
          dataChannelPriority: 'default',
          delayMode,
          elapsedMs: Math.round(elapsedMs),
          experiment: experimentName,
          labMode,
          maxBufferedMiB: Number((senderResult.maxBufferedAmount / 1024 / 1024).toFixed(2)),
          mibPerSecond: Number((transferBytes / 1024 / 1024 / (elapsedMs / 1000)).toFixed(2)),
          mode: 'reliable-ordered-quic-streams',
          mockAudio: false,
          payloadType: 'bytes',
          peerConnectionCount: 1,
          peerImplementation,
          receiverBinaryType: 'arraybuffer',
          receiverElapsedMs: Math.round(receiverResult.elapsedMs),
          receiverMessages: receiverResult.messages,
          rtcRttMs: null,
          rttMs: lab.rttMs,
          sdpBandwidth: 'none',
          sdpStripMedia: false,
          sendCalls: senderResult.sendCalls,
          senderDrainWaitMs: Math.round(senderResult.drainWaitMs),
          senderElapsedMs: Math.round(senderResult.elapsedMs),
          senderMaxBufferedOverHighWater: senderResult.maxBufferedOverHighWater,
          senderMaxTotalBufferedMiB: Number(
            (senderResult.maxTotalBufferedAmount / 1024 / 1024).toFixed(2),
          ),
          senderWaitMs: Math.round(senderResult.waitMs),
          senderWaits: senderResult.waits,
          packetDelayApplyOutput: packetDelay.applyOutput,
          packetDelayFlows: packetDelay.flows,
          packetDelayStats,
          packetDelayStatus,
          trafficControl,
          warmupBytes,
          warmupPackets,
        }
        console.log('\nIroh baseline sender')
        console.table([senderResult])
        console.log('\nIroh baseline throughput')
        console.table([result])
        if (jsonlPath) await appendFile(jsonlPath, `${JSON.stringify(result)}\n`)

        expect(senderResult.bytes).toBe(transferBytes)
        expect(receiverResult.bytes).toBe(transferBytes)
        expect(result.mibPerSecond).toBeGreaterThan(0)
      } finally {
        await packetDelay.cleanup()
      }
    } finally {
      await lab.close()
    }
  })
})
