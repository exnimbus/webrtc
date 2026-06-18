import dgram, { type Socket } from 'node:dgram'
import { appendFile } from 'node:fs/promises'
import type { AddressInfo } from 'node:net'
import { expect, test } from '@playwright/test'
import {
  pionRequest,
  startPionWebRtcLab,
  type PionPeer,
  type PionWebRtcLab,
} from './helpers/pion-webrtc-lab'

type BaselineResult = {
  bandwidth: string
  bytes: number
  candidateType: string | null
  channelCount: number
  chunkBytes: number
  dataChannelPriority: string
  delayMode: string
  elapsedMs: number
  experiment: string
  labMode: string
  maxBufferedMiB: number
  mibPerSecond: number
  mode: string
  mockAudio: boolean
  payloadType: string
  peerConnectionCount: number
  peerImplementation: string
  sdpBandwidth: string
  sdpStripMedia: boolean
  receiverBinaryType: BinaryType
  receiverElapsedMs: number
  receiverMessages: number
  rtcRttMs: number | null
  rttMs: number
  sendCalls: number
  senderDrainWaitMs: number
  senderElapsedMs: number
  senderMaxBufferedOverHighWater: number
  senderMaxTotalBufferedMiB: number
  senderWaitMs: number
  senderWaits: number
  stats?: undefined
  statsTrace?: undefined
  packetDelayApplyOutput?: string
  packetDelayFlows?: PacketDelayFlow[]
  packetDelayStatus?: string
  trafficControl: Record<string, string>
  warmupBytes: number
  warmupPackets: number
}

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

type DescriptionList = {
  descriptions: RTCSessionDescriptionInit[]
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
  readStatus?: () => Promise<string>
}

type SdpUdpCandidate = {
  address: string
  line: string
  port: number
}

type UdpProxyPair = {
  receiverToSender: {
    bytes: number
    dropped: number
    packets: number
  }
  sender: SdpUdpCandidate
  senderToReceiver: {
    bytes: number
    dropped: number
    packets: number
  }
  receiver: SdpUdpCandidate
  visibleToReceiver: SdpUdpCandidate
  visibleToSender: SdpUdpCandidate
}

const enabled = process.env.PION_RTC_BASELINE_BENCH === '1'
const defaultBytes = 100 * 1024 * 1024
const transferBytes = Number(
  process.env.PION_RTC_BASELINE_BYTES ??
    process.env.DOCKER_RTC_BASELINE_BYTES ??
    process.env.DOCKER_WEBRTC_BYTES ??
    defaultBytes,
)
const chunkBytes = Number(
  process.env.PION_RTC_BASELINE_CHUNK_BYTES ?? process.env.DOCKER_RTC_BASELINE_CHUNK_BYTES ?? 224 * 1024,
)
const sendBufferHighWaterBytes = Number(
  process.env.PION_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    process.env.DOCKER_WEBRTC_SEND_BUFFER_HIGH_WATER_BYTES ??
    8 * 1024 * 1024,
)
const sendBufferLowWaterBytes = Number(
  process.env.PION_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    process.env.DOCKER_WEBRTC_SEND_BUFFER_LOW_WATER_BYTES ??
    4 * 1024 * 1024,
)
const ordered = (process.env.PION_RTC_BASELINE_ORDERED ?? process.env.DOCKER_RTC_BASELINE_ORDERED) !== '0'
const payloadType = process.env.PION_RTC_BASELINE_PAYLOAD ?? process.env.DOCKER_RTC_BASELINE_PAYLOAD ?? 'bytes'
const receiverBinaryType: BinaryType = 'arraybuffer'
const channelCount = Math.max(
  1,
  Number(process.env.PION_RTC_BASELINE_CHANNELS ?? process.env.DOCKER_RTC_BASELINE_CHANNELS ?? 1),
)
const peerConnectionCount = Math.max(
  1,
  Math.min(
    channelCount,
    Number(
      process.env.PION_RTC_BASELINE_PEER_CONNECTIONS ??
        process.env.DOCKER_RTC_BASELINE_PEER_CONNECTIONS ??
        1,
    ),
  ),
)
const maxRetransmits =
  process.env.PION_RTC_BASELINE_MAX_RETRANSMITS === undefined &&
  process.env.DOCKER_RTC_BASELINE_MAX_RETRANSMITS === undefined
    ? undefined
    : Number(process.env.PION_RTC_BASELINE_MAX_RETRANSMITS ?? process.env.DOCKER_RTC_BASELINE_MAX_RETRANSMITS)
const maxPacketLifeTime =
  process.env.PION_RTC_BASELINE_MAX_PACKET_LIFETIME_MS === undefined &&
  process.env.DOCKER_RTC_BASELINE_MAX_PACKET_LIFETIME_MS === undefined
    ? undefined
    : Number(
        process.env.PION_RTC_BASELINE_MAX_PACKET_LIFETIME_MS ??
          process.env.DOCKER_RTC_BASELINE_MAX_PACKET_LIFETIME_MS,
      )
const jsonlPath = process.env.PION_RTC_BASELINE_JSONL ?? process.env.DOCKER_RTC_BASELINE_JSONL
const experimentName =
  process.env.PION_RTC_BASELINE_EXPERIMENT ?? process.env.DOCKER_RTC_BASELINE_EXPERIMENT ?? 'default'
const dataChannelPriority =
  process.env.PION_RTC_BASELINE_PRIORITY ?? process.env.DOCKER_RTC_BASELINE_PRIORITY ?? 'default'
const delayMode: string =
  process.env.PION_RTC_BASELINE_DELAY_MODE ?? process.env.DOCKER_RTC_BASELINE_DELAY_MODE ?? 'tc'
if (delayMode !== 'tc') {
  throw new Error(`Unsupported PION_RTC_BASELINE_DELAY_MODE: ${delayMode}. Use "tc".`)
}
const configuredRttMs = Number(
  process.env.PION_WEBRTC_RTT_MS ?? process.env.DOCKER_WEBRTC_RTT_MS ?? 40,
)
const warmupPackets = Math.max(
  0,
  Number(process.env.PION_RTC_BASELINE_WARMUP_PACKETS ?? process.env.DOCKER_RTC_BASELINE_WARMUP_PACKETS ?? 0),
)
const warmupBytes = Math.max(
  0,
  Number(process.env.PION_RTC_BASELINE_WARMUP_BYTES ?? process.env.DOCKER_RTC_BASELINE_WARMUP_BYTES ?? 1200),
)
const bufferPollMs = Math.max(
  1,
  Number(process.env.PION_RTC_BASELINE_BUFFER_POLL_MS ?? process.env.DOCKER_RTC_BASELINE_BUFFER_POLL_MS ?? 10),
)
const labMode = 'docker' as 'docker' | 'host'

async function setupPionPeers(lab: PionWebRtcLab): Promise<void> {
  await Promise.all([
    pionRequest(lab.peers.receiver, '/reset', {
      body: {
        channelCount,
        dataChannelPriority,
        maxPacketLifeTime,
        maxRetransmits,
        ordered,
        peerConnectionCount,
        role: 'receiver',
      },
    }),
    pionRequest(lab.peers.sender, '/reset', {
      body: {
        channelCount,
        dataChannelPriority,
        maxPacketLifeTime,
        maxRetransmits,
        ordered,
        peerConnectionCount,
        role: 'sender',
      },
    }),
  ])
}

async function connectPeers(lab: PionWebRtcLab): Promise<PacketDelayHandle> {
  await setupPionPeers(lab)
  const offers = (await pionRequest<DescriptionList>(lab.peers.sender, '/offers', {
    body: {},
  })).descriptions
  const packetDelaySetup = await maybePrepareRelayPacketDelay(offers)
  const answers = (await pionRequest<DescriptionList>(lab.peers.receiver, '/answers', {
    body: { descriptions: packetDelaySetup.offers },
  })).descriptions
  const { answers: acceptedAnswers, packetDelay } = await packetDelaySetup.complete(answers)
  await pionRequest(lab.peers.sender, '/accept-answers', {
    body: { descriptions: acceptedAnswers },
  })
  return packetDelay
}

async function warmupSender(peer: PionPeer): Promise<void> {
  await pionRequest(peer, '/warmup', {
    body: { bytes: warmupBytes, packets: warmupPackets },
    timeoutMs: 120_000,
  })
}

async function runSender(peer: PionPeer): Promise<SenderResult> {
  return pionRequest(peer, '/send', {
    body: {
      bufferPollMs,
      bytes: transferBytes,
      chunkBytes,
      highWater: sendBufferHighWaterBytes,
      lowWater: sendBufferLowWaterBytes,
    },
    timeoutMs: 10 * 60_000,
  })
}

async function waitForReceiver(peer: PionPeer): Promise<ReceiverResult> {
  return pionRequest(peer, '/wait', {
    body: { bytes: transferBytes },
    timeoutMs: 10 * 60_000,
  })
}

async function maybePrepareRelayPacketDelay(offers: RTCSessionDescriptionInit[]): Promise<{
  complete: (
    answers: RTCSessionDescriptionInit[],
  ) => Promise<{ answers: RTCSessionDescriptionInit[]; packetDelay: PacketDelayHandle }>
  offers: RTCSessionDescriptionInit[]
}> {
  if (labMode !== 'host' || delayMode !== 'packet') {
    return {
      complete: async (answers) => ({
        answers,
        packetDelay: { cleanup: async () => {} },
      }),
      offers,
    }
  }

  return prepareRelayPacketDelay(offers)
}

function parseSdpUdpCandidates(descriptions: RTCSessionDescriptionInit[]): SdpUdpCandidate[] {
  const candidates: SdpUdpCandidate[] = []
  const seen = new Set<string>()
  for (const description of descriptions) {
    for (const rawLine of (description.sdp ?? '').split(/\r?\n/)) {
      const line = rawLine.startsWith('a=') ? rawLine.slice(2) : rawLine
      if (!line.startsWith('candidate:')) continue
      const parts = line.trim().split(/\s+/)
      const protocol = parts[2]?.toLowerCase()
      const address = parts[4]
      const port = Number(parts[5])
      const candidateType = parts[7]?.toLowerCase()
      if (
        protocol !== 'udp' ||
        candidateType !== 'host' ||
        !address ||
        address === '0.0.0.0' ||
        address === '::' ||
        !Number.isInteger(port) ||
        port <= 0 ||
        port > 65535
      ) {
        continue
      }
      const key = `${address}:${port}`
      if (!seen.has(key)) {
        seen.add(key)
        candidates.push({ address, line: rawLine, port })
      }
    }
  }
  return candidates
}

function selectSdpUdpCandidate(
  description: RTCSessionDescriptionInit,
  descriptionIndex: number,
  role: string,
): SdpUdpCandidate {
  const candidates = parseSdpUdpCandidates([description])
  const candidate = candidates.find((entry) => !entry.address.includes(':')) ?? candidates[0]
  if (!candidate) {
    throw new Error(`Could not find a UDP host candidate in ${role} SDP ${descriptionIndex}`)
  }
  return candidate
}

function rewriteCandidateLine(line: string, endpoint: SdpUdpCandidate): string {
  const prefix = line.startsWith('a=') ? 'a=' : ''
  const candidate = prefix ? line.slice(2) : line
  const parts = candidate.trim().split(/\s+/)
  parts[4] = endpoint.address
  parts[5] = String(endpoint.port)
  return `${prefix}${parts.join(' ')}`
}

function rewriteSdpToSingleCandidate(
  description: RTCSessionDescriptionInit,
  sourceCandidate: SdpUdpCandidate,
  visibleCandidate: SdpUdpCandidate,
): RTCSessionDescriptionInit {
  const sdp = description.sdp ?? ''
  const separator = sdp.includes('\r\n') ? '\r\n' : '\n'
  const nextLines: string[] = []
  for (const line of sdp.split(/\r?\n/)) {
    const candidateLine = line.startsWith('a=') ? line.slice(2) : line
    if (!candidateLine.startsWith('candidate:')) {
      nextLines.push(line)
    } else if (line === sourceCandidate.line) {
      nextLines.push(rewriteCandidateLine(line, visibleCandidate))
    }
  }
  return { ...description, sdp: nextLines.join(separator) }
}

async function bindUdpProxySocket(candidate: SdpUdpCandidate): Promise<{
  candidate: SdpUdpCandidate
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
    candidate: { ...candidate, port: address.port },
    socket,
  }
}

function sendUdp(socket: Socket, packet: Buffer, target: SdpUdpCandidate): void {
  socket.send(packet, target.port, target.address, () => undefined)
}

function installUdpRelay(options: {
  delayMs: number
  expectedSourcePort: number
  receiveSocket: Socket
  sendSocket: Socket
  stats: { bytes: number; dropped: number; packets: number }
  target: SdpUdpCandidate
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
  offers: RTCSessionDescriptionInit[],
): Promise<{
  complete: (
    answers: RTCSessionDescriptionInit[],
  ) => Promise<{ answers: RTCSessionDescriptionInit[]; packetDelay: PacketDelayHandle }>
  offers: RTCSessionDescriptionInit[]
}> {
  const oneWayMs = Math.max(0, configuredRttMs / 2)
  const senderCandidates = offers.map((offer, index) =>
    selectSdpUdpCandidate(offer, index, 'offer'),
  )
  const visibleToReceiver = await Promise.all(senderCandidates.map(bindUdpProxySocket))
  const proxiedOffers = offers.map((offer, index) =>
    rewriteSdpToSingleCandidate(offer, senderCandidates[index], visibleToReceiver[index].candidate),
  )

  return {
    offers: proxiedOffers,
    complete: async (answers) => {
      const receiverCandidates = answers.map((answer, index) =>
        selectSdpUdpCandidate(answer, index, 'answer'),
      )
      const visibleToSender = await Promise.all(receiverCandidates.map(bindUdpProxySocket))
      const timers = new Set<ReturnType<typeof setTimeout>>()
      const pairs: UdpProxyPair[] = []

      for (const [index, senderCandidate] of senderCandidates.entries()) {
        const receiverCandidate = receiverCandidates[index]
        const pair: UdpProxyPair = {
          receiver: receiverCandidate,
          receiverToSender: { bytes: 0, dropped: 0, packets: 0 },
          sender: senderCandidate,
          senderToReceiver: { bytes: 0, dropped: 0, packets: 0 },
          visibleToReceiver: visibleToReceiver[index].candidate,
          visibleToSender: visibleToSender[index].candidate,
        }
        pairs.push(pair)
        installUdpRelay({
          delayMs: oneWayMs,
          expectedSourcePort: senderCandidate.port,
          receiveSocket: visibleToSender[index].socket,
          sendSocket: visibleToReceiver[index].socket,
          stats: pair.senderToReceiver,
          target: receiverCandidate,
          timers,
        })
        installUdpRelay({
          delayMs: oneWayMs,
          expectedSourcePort: receiverCandidate.port,
          receiveSocket: visibleToReceiver[index].socket,
          sendSocket: visibleToSender[index].socket,
          stats: pair.receiverToSender,
          target: senderCandidate,
          timers,
        })
      }

      const proxiedAnswers = answers.map((answer, index) =>
        rewriteSdpToSingleCandidate(answer, receiverCandidates[index], visibleToSender[index].candidate),
      )
      const flows = pairs.map((pair) => ({
        dstAddress: pair.receiver.address,
        dstPort: pair.receiver.port,
        srcAddress: pair.sender.address,
        srcPort: pair.sender.port,
      }))
      const cleanup = async () => {
        for (const timer of timers) clearTimeout(timer)
        timers.clear()
        await Promise.allSettled([
          ...visibleToReceiver.map((entry) => closeUdpSocket(entry.socket)),
          ...visibleToSender.map((entry) => closeUdpSocket(entry.socket)),
        ])
      }
      const readStatus = async () => {
        const lines = [
          '# UDP packet proxy',
          `backend=udp-proxy oneWayMs=${oneWayMs} rttMs=${oneWayMs * 2}`,
        ]
        for (const [index, pair] of pairs.entries()) {
          lines.push(
            `pair ${index} sender->receiver ${pair.sender.address}:${pair.sender.port} -> ${pair.visibleToSender.address}:${pair.visibleToSender.port} -> ${pair.receiver.address}:${pair.receiver.port} Packets: ${pair.senderToReceiver.packets} Bytes: ${pair.senderToReceiver.bytes} Dropped: ${pair.senderToReceiver.dropped}`,
          )
          lines.push(
            `pair ${index} receiver->sender ${pair.receiver.address}:${pair.receiver.port} -> ${pair.visibleToReceiver.address}:${pair.visibleToReceiver.port} -> ${pair.sender.address}:${pair.sender.port} Packets: ${pair.receiverToSender.packets} Bytes: ${pair.receiverToSender.bytes} Dropped: ${pair.receiverToSender.dropped}`,
          )
        }
        return lines.join('\n')
      }
      const applyOutput = await readStatus()
      return {
        answers: proxiedAnswers,
        packetDelay: { applyOutput, cleanup, flows, readStatus },
      }
    },
  }
}

test.describe('Pion RTCDataChannel baseline benchmark', () => {
  test.skip(!enabled, 'Set PION_RTC_BASELINE_BENCH=1 to run the Pion RTC baseline')

  test('sends generated bytes over a Pion RTCDataChannel peer pair', async () => {
    test.setTimeout(20 * 60_000)

    const lab = await startPionWebRtcLab()
    try {
      const trafficControl = await lab.readTrafficControl()
      console.log('\nPion RTCDataChannel baseline traffic shaping')
      console.table(trafficControl)

      const packetDelay = await connectPeers(lab)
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
        const result: BaselineResult = {
          bandwidth: lab.bandwidth,
          bytes: transferBytes,
          candidateType: null,
          channelCount,
          chunkBytes,
          dataChannelPriority,
          delayMode,
          elapsedMs: Math.round(elapsedMs),
          experiment: experimentName,
          labMode,
          maxBufferedMiB: Number((senderResult.maxBufferedAmount / 1024 / 1024).toFixed(2)),
          mibPerSecond: Number((transferBytes / 1024 / 1024 / (elapsedMs / 1000)).toFixed(2)),
          mode:
            maxRetransmits !== undefined
              ? `${ordered ? 'ordered' : 'unordered'}-maxRetransmits-${maxRetransmits}`
              : maxPacketLifeTime !== undefined
                ? `${ordered ? 'ordered' : 'unordered'}-maxPacketLifeTime-${maxPacketLifeTime}`
                : ordered
                  ? 'reliable-ordered'
                  : 'reliable-unordered',
          mockAudio: false,
          payloadType,
          peerConnectionCount,
          peerImplementation: 'pion-pion',
          sdpBandwidth: 'none',
          sdpStripMedia: false,
          receiverBinaryType,
          receiverElapsedMs: Math.round(receiverResult.elapsedMs),
          receiverMessages: receiverResult.messages,
          rtcRttMs: null,
          rttMs: lab.rttMs,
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
          packetDelayStatus,
          trafficControl,
          warmupBytes,
          warmupPackets,
        }

        console.log('\nPion RTCDataChannel baseline sender')
        console.table([senderResult])
        console.log('\nPion RTCDataChannel baseline throughput')
        console.table([result])
        if (jsonlPath) {
          await appendFile(jsonlPath, `${JSON.stringify(result)}\n`)
        }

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
