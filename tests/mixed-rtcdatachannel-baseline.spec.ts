import dgram, { type Socket } from 'node:dgram'
import { appendFile } from 'node:fs/promises'
import type { AddressInfo } from 'node:net'
import { expect, test, type Page } from '@playwright/test'
import {
  startMixedWebRtcLab,
  type MixedPeerImplementation,
  type MixedWebRtcLab,
} from './helpers/mixed-webrtc-lab'
import { pionRequest, type PionPeer } from './helpers/pion-webrtc-lab'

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
  peerImplementation: MixedPeerImplementation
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
  receiverToSender: { bytes: number; dropped: number; packets: number }
  sender: SdpUdpCandidate
  senderToReceiver: { bytes: number; dropped: number; packets: number }
  receiver: SdpUdpCandidate
  visibleToReceiver: SdpUdpCandidate
  visibleToSender: SdpUdpCandidate
}

const enabled = process.env.MIXED_RTC_BASELINE_BENCH === '1'
const peerImplementation = (process.env.MIXED_RTC_PEER_IMPLEMENTATION ??
  'chrome-pion') as MixedPeerImplementation
const defaultBytes = 100 * 1024 * 1024
const transferBytes = Number(
  process.env.MIXED_RTC_BASELINE_BYTES ??
    process.env.PION_RTC_BASELINE_BYTES ??
    process.env.DOCKER_RTC_BASELINE_BYTES ??
    defaultBytes,
)
const chunkBytes = Number(
  process.env.MIXED_RTC_BASELINE_CHUNK_BYTES ??
    process.env.PION_RTC_BASELINE_CHUNK_BYTES ??
    process.env.DOCKER_RTC_BASELINE_CHUNK_BYTES ??
    224 * 1024,
)
const sendBufferHighWaterBytes = Number(
  process.env.MIXED_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    process.env.PION_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    8 * 1024 * 1024,
)
const sendBufferLowWaterBytes = Number(
  process.env.MIXED_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    process.env.PION_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    4 * 1024 * 1024,
)
const ordered =
  (process.env.MIXED_RTC_BASELINE_ORDERED ??
    process.env.PION_RTC_BASELINE_ORDERED ??
    process.env.DOCKER_RTC_BASELINE_ORDERED) !== '0'
const payloadType =
  process.env.MIXED_RTC_BASELINE_PAYLOAD ??
  process.env.PION_RTC_BASELINE_PAYLOAD ??
  process.env.DOCKER_RTC_BASELINE_PAYLOAD ??
  'uint8array'
const receiverBinaryType: BinaryType =
  process.env.MIXED_RTC_BASELINE_RECEIVER_BINARY_TYPE === 'blob' ? 'blob' : 'arraybuffer'
const channelCount = Math.max(
  1,
  Number(
    process.env.MIXED_RTC_BASELINE_CHANNELS ??
      process.env.PION_RTC_BASELINE_CHANNELS ??
      process.env.DOCKER_RTC_BASELINE_CHANNELS ??
      1,
  ),
)
const peerConnectionCount = Math.max(
  1,
  Math.min(
    channelCount,
    Number(
      process.env.MIXED_RTC_BASELINE_PEER_CONNECTIONS ??
        process.env.PION_RTC_BASELINE_PEER_CONNECTIONS ??
        process.env.DOCKER_RTC_BASELINE_PEER_CONNECTIONS ??
        1,
    ),
  ),
)
const maxRetransmits =
  process.env.MIXED_RTC_BASELINE_MAX_RETRANSMITS ??
  process.env.PION_RTC_BASELINE_MAX_RETRANSMITS ??
  process.env.DOCKER_RTC_BASELINE_MAX_RETRANSMITS
const maxPacketLifeTime =
  process.env.MIXED_RTC_BASELINE_MAX_PACKET_LIFETIME_MS ??
  process.env.PION_RTC_BASELINE_MAX_PACKET_LIFETIME_MS ??
  process.env.DOCKER_RTC_BASELINE_MAX_PACKET_LIFETIME_MS
const jsonlPath =
  process.env.MIXED_RTC_BASELINE_JSONL ??
  process.env.PION_RTC_BASELINE_JSONL ??
  process.env.DOCKER_RTC_BASELINE_JSONL
const experimentName =
  process.env.MIXED_RTC_BASELINE_EXPERIMENT ??
  process.env.PION_RTC_BASELINE_EXPERIMENT ??
  process.env.DOCKER_RTC_BASELINE_EXPERIMENT ??
  'default'
const dataChannelPriority =
  process.env.MIXED_RTC_BASELINE_PRIORITY ??
  process.env.PION_RTC_BASELINE_PRIORITY ??
  process.env.DOCKER_RTC_BASELINE_PRIORITY ??
  'default'
const delayMode: string =
  process.env.MIXED_RTC_BASELINE_DELAY_MODE ??
  process.env.PION_RTC_BASELINE_DELAY_MODE ??
  process.env.DOCKER_RTC_BASELINE_DELAY_MODE ??
  'tc'
if (delayMode !== 'tc') {
  throw new Error(`Unsupported MIXED_RTC_BASELINE_DELAY_MODE: ${delayMode}. Use "tc".`)
}
const configuredRttMs = Number(
  process.env.MIXED_WEBRTC_RTT_MS ??
    process.env.PION_WEBRTC_RTT_MS ??
    process.env.DOCKER_WEBRTC_RTT_MS ??
    40,
)
const warmupPackets = Math.max(
  0,
  Number(
    process.env.MIXED_RTC_BASELINE_WARMUP_PACKETS ??
      process.env.PION_RTC_BASELINE_WARMUP_PACKETS ??
      process.env.DOCKER_RTC_BASELINE_WARMUP_PACKETS ??
      0,
  ),
)
const warmupBytes = Math.max(
  0,
  Number(
    process.env.MIXED_RTC_BASELINE_WARMUP_BYTES ??
      process.env.PION_RTC_BASELINE_WARMUP_BYTES ??
      process.env.DOCKER_RTC_BASELINE_WARMUP_BYTES ??
      1200,
  ),
)
const bufferPollMs = Math.max(
  1,
  Number(
    process.env.MIXED_RTC_BASELINE_BUFFER_POLL_MS ??
      process.env.PION_RTC_BASELINE_BUFFER_POLL_MS ??
      process.env.DOCKER_RTC_BASELINE_BUFFER_POLL_MS ??
      10,
  ),
)
const labMode = 'docker' as 'docker' | 'host'

async function setupChromeReceiver(page: Page): Promise<void> {
  await page.evaluate(
    ({ binaryType, peerConnectionCount }) => {
      const receiveBinaryType: BinaryType = binaryType === 'blob' ? 'blob' : 'arraybuffer'
      type BaselineWindow = Window &
        typeof globalThis & {
          __rtcBaseline?: {
            channels: RTCDataChannel[]
            pcs: RTCPeerConnection[]
            receivedBytes: number
            receivedMessages: number
            waitForBytes: (targetBytes: number) => Promise<ReceiverResult>
          }
        }
      let resolveDone: ((value: ReceiverResult) => void) | null = null
      let target = Number.POSITIVE_INFINITY
      let waitStartBytes = 0
      let waitStartMessages = 0
      const baseline = {
        channels: [] as RTCDataChannel[],
        pcs: [] as RTCPeerConnection[],
        receivedBytes: 0,
        receivedMessages: 0,
        waitForBytes: (targetBytes: number) => {
          const startedAt = performance.now()
          waitStartBytes = baseline.receivedBytes
          waitStartMessages = baseline.receivedMessages
          target = waitStartBytes + targetBytes
          if (baseline.receivedBytes >= target) {
            return Promise.resolve({
              bytes: baseline.receivedBytes - waitStartBytes,
              elapsedMs: performance.now() - startedAt,
              messages: baseline.receivedMessages - waitStartMessages,
            })
          }
          return new Promise<ReceiverResult>((resolve) => {
            resolveDone = (result) => resolve({ ...result, elapsedMs: performance.now() - startedAt })
          })
        },
      }
      for (let index = 0; index < peerConnectionCount; index += 1) {
        const pc = new RTCPeerConnection({ iceServers: [] })
        pc.ondatachannel = (event) => {
          const channel = event.channel
          channel.binaryType = receiveBinaryType
          baseline.channels.push(channel)
          channel.onmessage = (message) => {
            const data = message.data as ArrayBuffer | Blob | string
            const bytes =
              data instanceof ArrayBuffer ? data.byteLength : data instanceof Blob ? data.size : data.length
            baseline.receivedBytes += bytes
            baseline.receivedMessages += 1
            if (baseline.receivedBytes >= target && resolveDone) {
              const resolve = resolveDone
              resolveDone = null
              resolve({
                bytes: baseline.receivedBytes - waitStartBytes,
                elapsedMs: 0,
                messages: baseline.receivedMessages - waitStartMessages,
              })
            }
          }
        }
        baseline.pcs.push(pc)
      }
      ;(window as BaselineWindow).__rtcBaseline = baseline
    },
    { binaryType: receiverBinaryType, peerConnectionCount },
  )
}

async function setupChromeSender(page: Page): Promise<void> {
  await page.evaluate(
    ({ channelCount, dataChannelPriority, maxPacketLifeTime, maxRetransmits, ordered, peerConnectionCount }) => {
      type BaselineWindow = Window &
        typeof globalThis & {
          __rtcBaseline?: {
            channels: RTCDataChannel[]
            pcs: RTCPeerConnection[]
          }
        }
      const channelOptions: RTCDataChannelInit & { priority?: string } = { ordered }
      if (typeof maxRetransmits === 'number' && Number.isFinite(maxRetransmits)) {
        channelOptions.maxRetransmits = maxRetransmits
      }
      if (typeof maxPacketLifeTime === 'number' && Number.isFinite(maxPacketLifeTime)) {
        channelOptions.maxPacketLifeTime = maxPacketLifeTime
      }
      if (dataChannelPriority !== 'default') channelOptions.priority = dataChannelPriority
      const pcs = Array.from({ length: peerConnectionCount }, () => new RTCPeerConnection({ iceServers: [] }))
      const channels: RTCDataChannel[] = []
      for (let index = 0; index < channelCount; index += 1) {
        const channel = pcs[index % pcs.length].createDataChannel(`filesplus-baseline-bytes-${index}`, channelOptions)
        channel.binaryType = 'arraybuffer'
        channels.push(channel)
      }
      ;(window as BaselineWindow).__rtcBaseline = { channels, pcs }
    },
    {
      channelCount,
      dataChannelPriority,
      maxPacketLifeTime: maxPacketLifeTime === undefined ? undefined : Number(maxPacketLifeTime),
      maxRetransmits: maxRetransmits === undefined ? undefined : Number(maxRetransmits),
      ordered,
      peerConnectionCount,
    },
  )
}

async function setupPionPeer(peer: PionPeer, role: 'receiver' | 'sender'): Promise<void> {
  await pionRequest(peer, '/reset', {
    body: {
      channelCount,
      dataChannelPriority,
      maxPacketLifeTime: maxPacketLifeTime === undefined ? undefined : Number(maxPacketLifeTime),
      maxRetransmits: maxRetransmits === undefined ? undefined : Number(maxRetransmits),
      ordered,
      peerConnectionCount,
      role,
    },
  })
}

async function createChromeOffers(page: Page): Promise<RTCSessionDescriptionInit[]> {
  return page.evaluate(async () => {
    const baseline = (
      window as Window & typeof globalThis & { __rtcBaseline?: { pcs: RTCPeerConnection[] } }
    ).__rtcBaseline
    if (!baseline) throw new Error('Chrome sender is not installed')
    const descriptions: RTCSessionDescriptionInit[] = []
    for (const pc of baseline.pcs) {
      const offer = await pc.createOffer()
      await pc.setLocalDescription(offer)
      await waitForIceGatheringComplete(pc)
      if (!pc.localDescription) throw new Error('Chrome sender did not create local description')
      descriptions.push(pc.localDescription.toJSON())
    }
    return descriptions

    function waitForIceGatheringComplete(pc: RTCPeerConnection): Promise<void> {
      if (pc.iceGatheringState === 'complete') return Promise.resolve()
      return new Promise((resolve) => {
        pc.addEventListener('icegatheringstatechange', () => {
          if (pc.iceGatheringState === 'complete') resolve()
        })
      })
    }
  })
}

async function createChromeAnswers(
  page: Page,
  offers: RTCSessionDescriptionInit[],
): Promise<RTCSessionDescriptionInit[]> {
  return page.evaluate(async (offers) => {
    const baseline = (
      window as Window & typeof globalThis & { __rtcBaseline?: { pcs: RTCPeerConnection[] } }
    ).__rtcBaseline
    if (!baseline) throw new Error('Chrome receiver is not installed')
    if (offers.length !== baseline.pcs.length) throw new Error('Offer count did not match PC count')
    const descriptions: RTCSessionDescriptionInit[] = []
    for (const [index, pc] of baseline.pcs.entries()) {
      await pc.setRemoteDescription(offers[index])
      const answer = await pc.createAnswer()
      await pc.setLocalDescription(answer)
      await waitForIceGatheringComplete(pc)
      if (!pc.localDescription) throw new Error('Chrome receiver did not create local description')
      descriptions.push(pc.localDescription.toJSON())
    }
    return descriptions

    function waitForIceGatheringComplete(pc: RTCPeerConnection): Promise<void> {
      if (pc.iceGatheringState === 'complete') return Promise.resolve()
      return new Promise((resolve) => {
        pc.addEventListener('icegatheringstatechange', () => {
          if (pc.iceGatheringState === 'complete') resolve()
        })
      })
    }
  }, offers)
}

async function acceptChromeAnswers(page: Page, answers: RTCSessionDescriptionInit[]): Promise<void> {
  await page.evaluate(async (answers) => {
    const baseline = (
      window as Window &
        typeof globalThis & { __rtcBaseline?: { channels: RTCDataChannel[]; pcs: RTCPeerConnection[] } }
    ).__rtcBaseline
    if (!baseline) throw new Error('Chrome sender is not installed')
    if (answers.length !== baseline.pcs.length) throw new Error('Answer count did not match PC count')
    await Promise.all(baseline.pcs.map((pc, index) => pc.setRemoteDescription(answers[index])))
    await Promise.all([
      ...baseline.pcs.map(waitForPeerConnection),
      ...baseline.channels.map(waitForDataChannel),
    ])

    function waitForPeerConnection(pc: RTCPeerConnection): Promise<void> {
      if (pc.connectionState === 'connected') return Promise.resolve()
      return new Promise((resolve, reject) => {
        const timeout = window.setTimeout(() => reject(new Error('RTC connection timed out')), 30_000)
        pc.addEventListener('connectionstatechange', () => {
          if (pc.connectionState === 'connected') {
            window.clearTimeout(timeout)
            resolve()
          }
          if (pc.connectionState === 'failed' || pc.connectionState === 'closed') {
            window.clearTimeout(timeout)
            reject(new Error(`RTC connection ${pc.connectionState}`))
          }
        })
      })
    }

    function waitForDataChannel(channel: RTCDataChannel): Promise<void> {
      if (channel.readyState === 'open') return Promise.resolve()
      return new Promise((resolve, reject) => {
        const timeout = window.setTimeout(() => reject(new Error('Data channel timed out')), 30_000)
        channel.addEventListener('open', () => {
          window.clearTimeout(timeout)
          resolve()
        }, { once: true })
      })
    }
  }, answers)
}

async function runChromeSender(page: Page): Promise<SenderResult> {
  return page.evaluate(
    async ({ bufferPollMs, bytes, chunkBytes, highWater, lowWater, payloadType }) => {
      const baseline = (
        window as Window & typeof globalThis & { __rtcBaseline?: { channels: RTCDataChannel[] } }
      ).__rtcBaseline
      if (!baseline) throw new Error('Chrome sender is not installed')
      const startedAt = performance.now()
      const channels = baseline.channels
      for (const channel of channels) channel.bufferedAmountLowThreshold = lowWater
      const chunk = new Uint8Array(chunkBytes)
      for (let index = 0; index < chunk.length; index++) chunk[index] = index % 251
      const chunkBuffer = chunk.buffer.slice(chunk.byteOffset, chunk.byteOffset + chunk.byteLength)
      let sentBytes = 0
      let sendCalls = 0
      let maxBufferedAmount = Math.max(...channels.map((channel) => channel.bufferedAmount))
      let maxTotalBufferedAmount = channels.reduce((sum, channel) => sum + channel.bufferedAmount, 0)
      let maxBufferedOverHighWater = Math.max(0, maxBufferedAmount - highWater)
      let waits = 0
      let waitMs = 0
      let nextChannelIndex = 0
      const observe = () => {
        const bufferedAmounts = channels.map((channel) => channel.bufferedAmount)
        maxBufferedAmount = Math.max(maxBufferedAmount, ...bufferedAmounts)
        maxTotalBufferedAmount = Math.max(maxTotalBufferedAmount, bufferedAmounts.reduce((sum, value) => sum + value, 0))
        maxBufferedOverHighWater = Math.max(maxBufferedOverHighWater, ...bufferedAmounts.map((value) => Math.max(0, value - highWater)))
      }
      const waitForSignal = (channel: RTCDataChannel) =>
        new Promise<void>((resolve) => {
          const done = () => {
            window.clearTimeout(timer)
            channel.removeEventListener('bufferedamountlow', done)
            resolve()
          }
          const timer = window.setTimeout(done, bufferPollMs)
          channel.addEventListener('bufferedamountlow', done, { once: true })
        })
      while (sentBytes < bytes) {
        const nextBytes = Math.min(chunk.byteLength, bytes - sentBytes)
        const channel = channels[nextChannelIndex]
        nextChannelIndex = (nextChannelIndex + 1) % channels.length
        if (channel.bufferedAmount + nextBytes > highWater) {
          waits += 1
          const start = performance.now()
          while (channel.readyState === 'open' && channel.bufferedAmount > lowWater) {
            await waitForSignal(channel)
            observe()
          }
          waitMs += performance.now() - start
        }
        observe()
        if (payloadType === 'arraybuffer') {
          channel.send(nextBytes === chunk.byteLength ? chunkBuffer : chunkBuffer.slice(0, nextBytes))
        } else {
          channel.send(nextBytes === chunk.byteLength ? chunk : chunk.subarray(0, nextBytes))
        }
        sentBytes += nextBytes
        sendCalls += 1
        observe()
      }
      const drainStart = performance.now()
      for (const channel of channels) channel.bufferedAmountLowThreshold = 0
      while (channels.some((channel) => channel.readyState === 'open' && channel.bufferedAmount > 0)) {
        await new Promise<void>((resolve) => window.setTimeout(resolve, bufferPollMs))
      }
      return {
        bytes: sentBytes,
        drainWaitMs: performance.now() - drainStart,
        elapsedMs: performance.now() - startedAt,
        maxBufferedAmount,
        maxBufferedOverHighWater,
        maxTotalBufferedAmount,
        sendCalls,
        waitMs,
        waits,
      }
    },
    {
      bufferPollMs,
      bytes: transferBytes,
      chunkBytes,
      highWater: sendBufferHighWaterBytes,
      lowWater: sendBufferLowWaterBytes,
      payloadType,
    },
  )
}

async function waitForChromeReceiver(page: Page): Promise<ReceiverResult> {
  return page.evaluate((bytes) => {
    const baseline = (
      window as Window &
        typeof globalThis & { __rtcBaseline?: { waitForBytes: (targetBytes: number) => Promise<ReceiverResult> } }
    ).__rtcBaseline
    if (!baseline) throw new Error('Chrome receiver is not installed')
    return baseline.waitForBytes(bytes)
  }, transferBytes)
}

async function warmupChromeSender(page: Page): Promise<void> {
  if (warmupPackets <= 0 || warmupBytes <= 0) return
  await page.evaluate(
    async ({ packetBytes, packets }) => {
      const baseline = (
        window as Window & typeof globalThis & { __rtcBaseline?: { channels: RTCDataChannel[] } }
      ).__rtcBaseline
      if (!baseline) throw new Error('Chrome sender is not installed')
      const payload = new Uint8Array(packetBytes)
      for (let index = 0; index < packets; index += 1) {
        baseline.channels[index % baseline.channels.length].send(payload)
      }
      while (baseline.channels.some((channel) => channel.readyState === 'open' && channel.bufferedAmount > 0)) {
        await new Promise<void>((resolve) => window.setTimeout(resolve, 20))
      }
    },
    { packetBytes: warmupBytes, packets: warmupPackets },
  )
}

async function runPionSender(peer: PionPeer): Promise<SenderResult> {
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

async function waitForPionReceiver(peer: PionPeer): Promise<ReceiverResult> {
  return pionRequest(peer, '/wait', {
    body: { bytes: transferBytes },
    timeoutMs: 10 * 60_000,
  })
}

async function warmupPionSender(peer: PionPeer): Promise<void> {
  await pionRequest(peer, '/warmup', {
    body: { bytes: warmupBytes, packets: warmupPackets },
    timeoutMs: 120_000,
  })
}

async function connectPeers(lab: MixedWebRtcLab, chromePage: Page): Promise<PacketDelayHandle> {
  if (lab.implementation === 'chrome-pion') {
    await Promise.all([setupChromeSender(chromePage), setupPionPeer(lab.pion, 'receiver')])
    const offers = await createChromeOffers(chromePage)
    const packetDelaySetup = await maybePrepareRelayPacketDelay(offers)
    const answers = (await pionRequest<DescriptionList>(lab.pion, '/answers', {
      body: { descriptions: packetDelaySetup.offers },
    })).descriptions
    const { answers: acceptedAnswers, packetDelay } = await packetDelaySetup.complete(answers)
    await acceptChromeAnswers(chromePage, acceptedAnswers)
    return packetDelay
  }

  await Promise.all([setupPionPeer(lab.pion, 'sender'), setupChromeReceiver(chromePage)])
  const offers = (await pionRequest<DescriptionList>(lab.pion, '/offers', { body: {} })).descriptions
  const packetDelaySetup = await maybePrepareRelayPacketDelay(offers)
  const answers = await createChromeAnswers(chromePage, packetDelaySetup.offers)
  const { answers: acceptedAnswers, packetDelay } = await packetDelaySetup.complete(answers)
  await pionRequest(lab.pion, '/accept-answers', { body: { descriptions: acceptedAnswers } })
  return packetDelay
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
      if (protocol !== 'udp' || candidateType !== 'host' || !address || address === '0.0.0.0' || address === '::' || !Number.isInteger(port)) {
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

function selectSdpUdpCandidate(description: RTCSessionDescriptionInit, descriptionIndex: number, role: string): SdpUdpCandidate {
  const candidates = parseSdpUdpCandidates([description])
  const candidate = candidates.find((entry) => !entry.address.includes(':')) ?? candidates[0]
  if (!candidate) throw new Error(`Could not find a UDP host candidate in ${role} SDP ${descriptionIndex}`)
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

async function bindUdpProxySocket(candidate: SdpUdpCandidate): Promise<{ candidate: SdpUdpCandidate; socket: Socket }> {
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
  return { candidate: { ...candidate, port: address.port }, socket }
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
  const senderCandidates = offers.map((offer, index) => selectSdpUdpCandidate(offer, index, 'offer'))
  const visibleToReceiver = await Promise.all(senderCandidates.map(bindUdpProxySocket))
  const proxiedOffers = offers.map((offer, index) =>
    rewriteSdpToSingleCandidate(offer, senderCandidates[index], visibleToReceiver[index].candidate),
  )

  return {
    offers: proxiedOffers,
    complete: async (answers) => {
      const receiverCandidates = answers.map((answer, index) => selectSdpUdpCandidate(answer, index, 'answer'))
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
      const cleanup = async () => {
        for (const timer of timers) clearTimeout(timer)
        timers.clear()
        await Promise.allSettled([
          ...visibleToReceiver.map((entry) => closeUdpSocket(entry.socket)),
          ...visibleToSender.map((entry) => closeUdpSocket(entry.socket)),
        ])
      }
      const readStatus = async () => {
        const lines = ['# UDP packet proxy', `backend=udp-proxy oneWayMs=${oneWayMs} rttMs=${oneWayMs * 2}`]
        for (const [index, pair] of pairs.entries()) {
          lines.push(`pair ${index} sender->receiver ${pair.sender.address}:${pair.sender.port} -> ${pair.visibleToSender.address}:${pair.visibleToSender.port} -> ${pair.receiver.address}:${pair.receiver.port} Packets: ${pair.senderToReceiver.packets} Bytes: ${pair.senderToReceiver.bytes} Dropped: ${pair.senderToReceiver.dropped}`)
          lines.push(`pair ${index} receiver->sender ${pair.receiver.address}:${pair.receiver.port} -> ${pair.visibleToReceiver.address}:${pair.visibleToReceiver.port} -> ${pair.sender.address}:${pair.sender.port} Packets: ${pair.receiverToSender.packets} Bytes: ${pair.receiverToSender.bytes} Dropped: ${pair.receiverToSender.dropped}`)
        }
        return lines.join('\n')
      }
      return {
        answers: proxiedAnswers,
        packetDelay: {
          applyOutput: await readStatus(),
          cleanup,
          flows: pairs.map((pair) => ({
            dstAddress: pair.receiver.address,
            dstPort: pair.receiver.port,
            srcAddress: pair.sender.address,
            srcPort: pair.sender.port,
          })),
          readStatus,
        },
      }
    },
  }
}

test.describe('Mixed RTCDataChannel baseline benchmark', () => {
  test.skip(!enabled, 'Set MIXED_RTC_BASELINE_BENCH=1 to run the mixed RTC baseline')

  test('sends generated bytes over a mixed Chrome/Pion RTCDataChannel pair', async () => {
    test.setTimeout(20 * 60_000)

    const lab = await startMixedWebRtcLab(peerImplementation)
    try {
      const chromePage = await lab.newChromePage()
      const trafficControl = await lab.readTrafficControl()
      console.log('\nMixed RTCDataChannel baseline traffic shaping')
      console.table(trafficControl)

      const packetDelay = await connectPeers(lab, chromePage)
      try {
        if (lab.implementation === 'chrome-pion') {
          await warmupChromeSender(chromePage)
        } else {
          await warmupPionSender(lab.pion)
        }
        const startedAt = performance.now()
        const [senderResult, receiverResult] =
          lab.implementation === 'chrome-pion'
            ? await Promise.all([runChromeSender(chromePage), waitForPionReceiver(lab.pion)])
            : await Promise.all([runPionSender(lab.pion), waitForChromeReceiver(chromePage)])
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
          peerImplementation: lab.implementation,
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
          senderMaxTotalBufferedMiB: Number((senderResult.maxTotalBufferedAmount / 1024 / 1024).toFixed(2)),
          senderWaitMs: Math.round(senderResult.waitMs),
          senderWaits: senderResult.waits,
          packetDelayApplyOutput: packetDelay.applyOutput,
          packetDelayFlows: packetDelay.flows,
          packetDelayStatus,
          trafficControl,
          warmupBytes,
          warmupPackets,
        }
        console.log('\nMixed RTCDataChannel baseline sender')
        console.table([senderResult])
        console.log('\nMixed RTCDataChannel baseline throughput')
        console.table([result])
        if (jsonlPath) await appendFile(jsonlPath, `${JSON.stringify(result)}\n`)

        expect(senderResult.bytes).toBe(transferBytes)
        expect(receiverResult.bytes).toBe(transferBytes)
        expect(result.mibPerSecond).toBeGreaterThan(0)
      } finally {
        await packetDelay.cleanup()
        await chromePage.close().catch(() => {})
      }
    } finally {
      await lab.close()
    }
  })
})
