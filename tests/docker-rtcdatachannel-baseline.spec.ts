import dgram, { type Socket } from 'node:dgram'
import { appendFile, mkdir, writeFile } from 'node:fs/promises'
import type { AddressInfo } from 'node:net'
import path from 'node:path'
import { expect, test, type CDPSession, type Page } from '@playwright/test'
import { startDockerWebRtcLab, type DockerWebRtcLab } from './helpers/docker-webrtc-lab'
import { startHostWebRtcLab, type HostWebRtcLab } from './helpers/host-webrtc-lab'

type CpuProfile = {
  nodes: Array<{
    id: number
    callFrame: {
      functionName: string
      url: string
      lineNumber: number
      columnNumber: number
    }
  }>
  samples?: number[]
  timeDeltas?: number[]
}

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
  stats?: RtcStatsSnapshot
  statsTrace?: RtcStatsTraceSample[]
  packetDelayApplyOutput?: string
  packetDelayFlows?: PacketDelayFlow[]
  packetDelaySelectedFlows?: PacketDelayFlow[]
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

type WebRtcLab = {
  bandwidth: string
  peers: {
    receiver: unknown
    sender: unknown
  }
  rttMs: number
  newPage: (peer: unknown) => Promise<Page>
  readTrafficControl: () => Promise<Record<string, string>>
  close: () => Promise<void>
}

type RtcStatsSummary = {
  candidateType: string | null
  rttMs: number | null
}

type RtcStatsSnapshot = {
  dataChannels: Record<string, unknown>[]
  localCandidates: Record<string, unknown>[]
  remoteCandidates: Record<string, unknown>[]
  selectedCandidatePair: Record<string, unknown> | null
  selectedCandidatePairs: Record<string, unknown>[]
  sctpTransports: Record<string, unknown>[]
  transports: Record<string, unknown>[]
}

type RtcStatsTraceSample = {
  candidatePairBytesReceived: number | null
  candidatePairBytesSent: number | null
  currentRoundTripTimeMs: number | null
  dataChannelBytesReceived: number
  dataChannelBytesSent: number
  dataChannelMessagesReceived: number
  dataChannelMessagesSent: number
  intervalCandidatePairReceiveBps: number | null
  intervalCandidatePairSendBps: number | null
  intervalDataChannelReceiveBps: number | null
  intervalDataChannelSendBps: number | null
  packetsDiscardedOnSend: number | null
  tMs: number
  bytesDiscardedOnSend: number | null
}

const enabled = process.env.DOCKER_RTC_BASELINE_BENCH === '1'
const labMode = process.env.WEBRTC_LAB_MODE ?? 'docker'
const defaultBytes = 100 * 1024 * 1024
const transferBytes = Number(
  process.env.DOCKER_RTC_BASELINE_BYTES ?? process.env.DOCKER_WEBRTC_BYTES ?? defaultBytes,
)
const chunkBytes = Number(process.env.DOCKER_RTC_BASELINE_CHUNK_BYTES ?? 224 * 1024)
const sendBufferHighWaterBytes = Number(
  process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    process.env.DOCKER_WEBRTC_SEND_BUFFER_HIGH_WATER_BYTES ??
    8 * 1024 * 1024,
)
const sendBufferLowWaterBytes = Number(
  process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    process.env.DOCKER_WEBRTC_SEND_BUFFER_LOW_WATER_BYTES ??
    4 * 1024 * 1024,
)
const ordered = process.env.DOCKER_RTC_BASELINE_ORDERED !== '0'
const payloadType = process.env.DOCKER_RTC_BASELINE_PAYLOAD ?? 'uint8array'
const receiverBinaryType =
  process.env.DOCKER_RTC_BASELINE_RECEIVER_BINARY_TYPE === 'blob' ? 'blob' : 'arraybuffer'
const profileEnabled = process.env.DOCKER_RTC_BASELINE_PROFILE !== '0'
const channelCount = Math.max(1, Number(process.env.DOCKER_RTC_BASELINE_CHANNELS ?? 1))
const peerConnectionCount = Math.max(
  1,
  Math.min(channelCount, Number(process.env.DOCKER_RTC_BASELINE_PEER_CONNECTIONS ?? 1)),
)
const maxRetransmits =
  process.env.DOCKER_RTC_BASELINE_MAX_RETRANSMITS === undefined
    ? undefined
    : Number(process.env.DOCKER_RTC_BASELINE_MAX_RETRANSMITS)
const maxPacketLifeTime =
  process.env.DOCKER_RTC_BASELINE_MAX_PACKET_LIFETIME_MS === undefined
    ? undefined
    : Number(process.env.DOCKER_RTC_BASELINE_MAX_PACKET_LIFETIME_MS)
const jsonlPath = process.env.DOCKER_RTC_BASELINE_JSONL
const experimentName = process.env.DOCKER_RTC_BASELINE_EXPERIMENT ?? 'default'
const collectStats = process.env.DOCKER_RTC_BASELINE_STATS !== '0'
const statsTraceIntervalMs = Number(process.env.DOCKER_RTC_BASELINE_STATS_TRACE_INTERVAL_MS ?? 1000)
const collectStatsTrace =
  collectStats && process.env.DOCKER_RTC_BASELINE_STATS_TRACE !== '0' && statsTraceIntervalMs > 0
const dataChannelPriority = process.env.DOCKER_RTC_BASELINE_PRIORITY ?? 'default'
const delayMode = process.env.DOCKER_RTC_BASELINE_DELAY_MODE ?? 'tc'
const configuredRttMs = Number(process.env.DOCKER_WEBRTC_RTT_MS ?? 40)
const sdpBandwidth = process.env.DOCKER_RTC_BASELINE_SDP_BANDWIDTH ?? 'none'
const sdpBandwidthAsKbps = Number(
  process.env.DOCKER_RTC_BASELINE_SDP_BANDWIDTH_AS_KBPS ?? 1_000_000,
)
const sdpBandwidthTiasBps = Number(
  process.env.DOCKER_RTC_BASELINE_SDP_BANDWIDTH_TIAS_BPS ?? 1_000_000_000,
)
const mockAudio = process.env.DOCKER_RTC_BASELINE_MOCK_AUDIO === '1'
const mockAudioContentHint = process.env.DOCKER_RTC_BASELINE_MOCK_AUDIO_CONTENT_HINT ?? ''
const sdpStripMedia = process.env.DOCKER_RTC_BASELINE_SDP_STRIP_MEDIA === '1'
const warmupPackets = Math.max(0, Number(process.env.DOCKER_RTC_BASELINE_WARMUP_PACKETS ?? 0))
const warmupBytes = Math.max(0, Number(process.env.DOCKER_RTC_BASELINE_WARMUP_BYTES ?? 1200))
const bufferPollMs = Math.max(1, Number(process.env.DOCKER_RTC_BASELINE_BUFFER_POLL_MS ?? 10))

async function setupReceiver(page: Page): Promise<void> {
  await page.evaluate(
    ({ binaryType, peerConnectionCount }) => {
      const receiveBinaryType: BinaryType = binaryType === 'blob' ? 'blob' : 'arraybuffer'
      type BaselineWindow = Window &
        typeof globalThis & {
          __rtcBaseline?: {
            channel?: RTCDataChannel
            channels: RTCDataChannel[]
            pc?: RTCPeerConnection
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
      const baseline: {
        channel?: RTCDataChannel
        channels: RTCDataChannel[]
        pc?: RTCPeerConnection
        pcs: RTCPeerConnection[]
        receivedBytes: number
        receivedMessages: number
        waitForBytes: (targetBytes: number) => Promise<ReceiverResult>
      } = {
        channels: [],
        pcs: [],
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

      function installDataChannelHandler(pc: RTCPeerConnection) {
        pc.ondatachannel = (event) => {
          const channel = event.channel
          channel.binaryType = receiveBinaryType
          let channelReceivedBytes = 0
          baseline.channel = channel
          baseline.channels.push(channel)
          channel.onmessage = (message) => {
            const deliver = () => {
              const data = message.data as ArrayBuffer | Blob | string
              const bytes =
                data instanceof ArrayBuffer
                  ? data.byteLength
                  : data instanceof Blob
                    ? data.size
                    : data.length
              channelReceivedBytes += bytes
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
            deliver()
          }
        }
      }

      for (let index = 0; index < peerConnectionCount; index += 1) {
        const pc = new RTCPeerConnection({ iceServers: [] })
        installDataChannelHandler(pc)
        baseline.pcs.push(pc)
      }
      baseline.pc = baseline.pcs[0]
      ;(window as BaselineWindow).__rtcBaseline = baseline
    },
    { binaryType: receiverBinaryType, peerConnectionCount },
  )
}

async function setupSender(
  page: Page,
  options: {
    channelCount: number
    dataChannelPriority: string
    maxPacketLifeTime?: number
    maxRetransmits?: number
    mockAudio: boolean
    mockAudioContentHint: string
    ordered: boolean
    peerConnectionCount: number
  },
): Promise<void> {
  await page.evaluate(
    ({
      channelCount,
      dataChannelPriority,
      maxPacketLifeTime,
      maxRetransmits,
      mockAudio,
      mockAudioContentHint,
      ordered,
      peerConnectionCount,
    }) => {
      type BaselineWindow = Window &
        typeof globalThis & {
          __rtcBaseline?: {
            channel: RTCDataChannel
            channels: RTCDataChannel[]
            pc: RTCPeerConnection
            pcs: RTCPeerConnection[]
            audioContexts: AudioContext[]
          }
        }

      const channelOptions: RTCDataChannelInit & { priority?: string } = { ordered }
      if (typeof maxRetransmits === 'number' && Number.isFinite(maxRetransmits)) {
        channelOptions.maxRetransmits = maxRetransmits
      }
      if (typeof maxPacketLifeTime === 'number' && Number.isFinite(maxPacketLifeTime)) {
        channelOptions.maxPacketLifeTime = maxPacketLifeTime
      }
      if (dataChannelPriority !== 'default') {
        channelOptions.priority = dataChannelPriority
      }

      const pcs = Array.from(
        { length: peerConnectionCount },
        () => new RTCPeerConnection({ iceServers: [] }),
      )
      const audioContexts: AudioContext[] = []
      if (mockAudio) {
        for (const pc of pcs) {
          const context = new AudioContext()
          const destination = context.createMediaStreamDestination()
          const track = destination.stream.getAudioTracks()[0]
          if (mockAudioContentHint && track && 'contentHint' in track) {
            ;(track as MediaStreamTrack & { contentHint?: string }).contentHint =
              mockAudioContentHint
          }
          if (track) pc.addTrack(track, destination.stream)
          audioContexts.push(context)
        }
      }

      const channels: RTCDataChannel[] = []
      for (let index = 0; index < channelCount; index += 1) {
        const pc = pcs[index % pcs.length]
        const channel = pc.createDataChannel(`filesplus-baseline-bytes-${index}`, channelOptions)
        channel.binaryType = 'arraybuffer'
        channels.push(channel)
      }

      ;(window as BaselineWindow).__rtcBaseline = {
        audioContexts,
        channel: channels[0],
        channels,
        pc: pcs[0],
        pcs,
      }
    },
    options,
  )
}

async function createOffers(page: Page): Promise<RTCSessionDescriptionInit[]> {
  return page.evaluate(
    async ({ sdpBandwidth, sdpBandwidthAsKbps, sdpBandwidthTiasBps, sdpStripMedia }) => {
      const baseline = (
        window as Window &
          typeof globalThis & {
            __rtcBaseline?: { pc?: RTCPeerConnection; pcs?: RTCPeerConnection[] }
          }
      ).__rtcBaseline
      if (!baseline) throw new Error('RTC baseline sender is not installed')
      const pcs = baseline.pcs ?? (baseline.pc ? [baseline.pc] : [])
      const descriptions: RTCSessionDescriptionInit[] = []
      for (const pc of pcs) {
        const offer = await pc.createOffer()
        offer.sdp = mungeSdp(offer.sdp ?? '')
        await pc.setLocalDescription(offer)
        await waitForIceGatheringComplete(pc)
        const description = pc.localDescription
        if (!description) throw new Error('Sender did not create a local description')
        descriptions.push(description.toJSON())
      }
      return descriptions

      function waitForIceGatheringComplete(pc: RTCPeerConnection): Promise<void> {
        if (pc.iceGatheringState === 'complete') return Promise.resolve()
        return new Promise((resolve) => {
          pc.addEventListener(
            'icegatheringstatechange',
            () => {
              if (pc.iceGatheringState === 'complete') resolve()
            },
            { once: false },
          )
        })
      }

      function mungeSdp(sdp: string): string {
        let next = sdp
        if (sdpBandwidth === 'as') {
          next = next.replace(
            /m=application(.*)\r\n/g,
            `m=application$1\r\nb=AS:${sdpBandwidthAsKbps}\r\n`,
          )
        } else if (sdpBandwidth === 'tias') {
          next = next.replace(
            /m=application(.*)\r\n/g,
            `m=application$1\r\nb=TIAS:${sdpBandwidthTiasBps}\r\n`,
          )
        }
        if (sdpStripMedia) {
          next = stripNonOpusMediaSdp(next)
        }
        return next
      }

      function stripNonOpusMediaSdp(sdp: string): string {
        const opusPayloads = new Set<string>()
        for (const line of sdp.split('\r\n')) {
          const match = /^a=rtpmap:(\d+) opus\//i.exec(line)
          if (match) opusPayloads.add(match[1])
        }
        return sdp
          .split('\r\n')
          .filter((line) => {
            if (line.startsWith('m=video')) return false
            const payloadLine = /^a=(rtpmap|fmtp|rtcp-fb):(\d+)/.exec(line)
            return !payloadLine || opusPayloads.has(payloadLine[2])
          })
          .join('\r\n')
      }
    },
    { sdpBandwidth, sdpBandwidthAsKbps, sdpBandwidthTiasBps, sdpStripMedia },
  )
}

async function createAnswers(
  page: Page,
  offers: RTCSessionDescriptionInit[],
): Promise<RTCSessionDescriptionInit[]> {
  return page.evaluate(
    async ({ offers, sdpBandwidth, sdpBandwidthAsKbps, sdpBandwidthTiasBps, sdpStripMedia }) => {
      const baseline = (
        window as Window &
          typeof globalThis & {
            __rtcBaseline?: { pc?: RTCPeerConnection; pcs?: RTCPeerConnection[] }
          }
      ).__rtcBaseline
      if (!baseline) throw new Error('RTC baseline receiver is not installed')
      const pcs = baseline.pcs ?? (baseline.pc ? [baseline.pc] : [])
      if (offers.length !== pcs.length)
        throw new Error(
          `Offer count ${offers.length} did not match peer connection count ${pcs.length}`,
        )
      const descriptions: RTCSessionDescriptionInit[] = []
      for (const [index, pc] of pcs.entries()) {
        await pc.setRemoteDescription(offers[index])
        const answer = await pc.createAnswer()
        answer.sdp = mungeSdp(answer.sdp ?? '')
        await pc.setLocalDescription(answer)
        await waitForIceGatheringComplete(pc)
        const description = pc.localDescription
        if (!description) throw new Error('Receiver did not create a local description')
        descriptions.push(description.toJSON())
      }
      return descriptions

      function waitForIceGatheringComplete(pc: RTCPeerConnection): Promise<void> {
        if (pc.iceGatheringState === 'complete') return Promise.resolve()
        return new Promise((resolve) => {
          pc.addEventListener(
            'icegatheringstatechange',
            () => {
              if (pc.iceGatheringState === 'complete') resolve()
            },
            { once: false },
          )
        })
      }

      function mungeSdp(sdp: string): string {
        let next = sdp
        if (sdpBandwidth === 'as') {
          next = next.replace(
            /m=application(.*)\r\n/g,
            `m=application$1\r\nb=AS:${sdpBandwidthAsKbps}\r\n`,
          )
        } else if (sdpBandwidth === 'tias') {
          next = next.replace(
            /m=application(.*)\r\n/g,
            `m=application$1\r\nb=TIAS:${sdpBandwidthTiasBps}\r\n`,
          )
        }
        if (sdpStripMedia) {
          next = stripNonOpusMediaSdp(next)
        }
        return next
      }

      function stripNonOpusMediaSdp(sdp: string): string {
        const opusPayloads = new Set<string>()
        for (const line of sdp.split('\r\n')) {
          const match = /^a=rtpmap:(\d+) opus\//i.exec(line)
          if (match) opusPayloads.add(match[1])
        }
        return sdp
          .split('\r\n')
          .filter((line) => {
            if (line.startsWith('m=video')) return false
            const payloadLine = /^a=(rtpmap|fmtp|rtcp-fb):(\d+)/.exec(line)
            return !payloadLine || opusPayloads.has(payloadLine[2])
          })
          .join('\r\n')
      }
    },
    { offers, sdpBandwidth, sdpBandwidthAsKbps, sdpBandwidthTiasBps, sdpStripMedia },
  )
}

async function acceptAnswers(page: Page, answers: RTCSessionDescriptionInit[]): Promise<void> {
  await page.evaluate(async (answers) => {
    const baseline = (
      window as Window &
        typeof globalThis & {
          __rtcBaseline?: {
            channel: RTCDataChannel
            channels?: RTCDataChannel[]
            pc?: RTCPeerConnection
            pcs?: RTCPeerConnection[]
          }
        }
    ).__rtcBaseline
    if (!baseline) throw new Error('RTC baseline sender is not installed')
    const pcs = baseline.pcs ?? (baseline.pc ? [baseline.pc] : [])
    if (answers.length !== pcs.length)
      throw new Error(
        `Answer count ${answers.length} did not match peer connection count ${pcs.length}`,
      )
    await Promise.all(pcs.map((pc, index) => pc.setRemoteDescription(answers[index])))
    await Promise.all([
      ...pcs.map((pc) => waitForPeerConnection(pc)),
      ...(baseline.channels ?? [baseline.channel]).map((channel) => waitForDataChannel(channel)),
    ])

    function waitForPeerConnection(pc: RTCPeerConnection): Promise<void> {
      if (pc.connectionState === 'connected') return Promise.resolve()
      return new Promise((resolve, reject) => {
        const timeout = window.setTimeout(
          () => reject(new Error('RTC connection timed out')),
          30_000,
        )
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
        channel.addEventListener(
          'open',
          () => {
            window.clearTimeout(timeout)
            resolve()
          },
          { once: true },
        )
      })
    }
  }, answers)
}

async function runSender(page: Page): Promise<SenderResult> {
  return page.evaluate(
    async ({
      bufferPollMs,
      bytes,
      chunkBytes,
      highWater,
      lowWater,
      payloadType,
    }) => {
      const baseline = (
        window as Window &
          typeof globalThis & {
            __rtcBaseline?: { channel: RTCDataChannel; channels?: RTCDataChannel[] }
          }
      ).__rtcBaseline
      if (!baseline) throw new Error('RTC baseline sender is not installed')

      const startedAt = performance.now()
      const channels = baseline.channels ?? [baseline.channel]
      for (const channel of channels) {
        if (channel.readyState !== 'open') throw new Error(`Data channel is ${channel.readyState}`)
        channel.bufferedAmountLowThreshold = lowWater
      }

      const chunk = new Uint8Array(chunkBytes)
      for (let index = 0; index < chunk.length; index++) chunk[index] = index % 251
      const chunkBuffer = chunk.buffer.slice(chunk.byteOffset, chunk.byteOffset + chunk.byteLength)
      const chunkBlob = new Blob([chunkBuffer])
      let sentBytes = 0
      let sendCalls = 0
      let maxBufferedAmount = Math.max(...channels.map((channel) => channel.bufferedAmount))
      let maxTotalBufferedAmount = channels.reduce(
        (sum, channel) => sum + channel.bufferedAmount,
        0,
      )
      let maxBufferedOverHighWater = Math.max(0, maxBufferedAmount - highWater)
      let waits = 0
      let waitMs = 0
      let nextChannelIndex = 0

      function observeBufferedAmount(): void {
        const bufferedAmounts = channels.map((channel) => channel.bufferedAmount)
        maxBufferedAmount = Math.max(maxBufferedAmount, ...bufferedAmounts)
        maxTotalBufferedAmount = Math.max(
          maxTotalBufferedAmount,
          bufferedAmounts.reduce((sum, value) => sum + value, 0),
        )
        maxBufferedOverHighWater = Math.max(
          maxBufferedOverHighWater,
          ...bufferedAmounts.map((value) => Math.max(0, value - highWater)),
        )
      }

      function waitForSignal(channel: RTCDataChannel): Promise<void> {
        return new Promise<void>((resolve) => {
          const done = () => {
            window.clearTimeout(timer)
            channel.removeEventListener('bufferedamountlow', done)
            resolve()
          }
          const timer = window.setTimeout(done, bufferPollMs)
          channel.addEventListener('bufferedamountlow', done, { once: true })
        })
      }

      async function waitForCapacity(channel: RTCDataChannel, nextBytes: number): Promise<void> {
        if (channel.bufferedAmount + nextBytes <= highWater) return

        waits += 1
        const start = performance.now()
        channel.bufferedAmountLowThreshold = lowWater
        while (channel.readyState === 'open' && channel.bufferedAmount > lowWater) {
          await waitForSignal(channel)
          observeBufferedAmount()
        }
        channel.bufferedAmountLowThreshold = lowWater
        waitMs += performance.now() - start
      }

      while (sentBytes < bytes) {
        const nextBytes = Math.min(chunk.byteLength, bytes - sentBytes)
        const channel = channels[nextChannelIndex]
        nextChannelIndex = (nextChannelIndex + 1) % channels.length
        await waitForCapacity(channel, nextBytes)
        observeBufferedAmount()
        if (payloadType === 'blob') {
          channel.send(
            nextBytes === chunk.byteLength ? chunkBlob : new Blob([chunk.subarray(0, nextBytes)]),
          )
        } else if (payloadType === 'arraybuffer') {
          channel.send(
            nextBytes === chunk.byteLength ? chunkBuffer : chunkBuffer.slice(0, nextBytes),
          )
        } else {
          channel.send(nextBytes === chunk.byteLength ? chunk : chunk.subarray(0, nextBytes))
        }
        sentBytes += nextBytes
        sendCalls += 1
        observeBufferedAmount()
      }

      const drainStart = performance.now()
      for (const channel of channels) channel.bufferedAmountLowThreshold = 0
      while (
        channels.some((channel) => channel.readyState === 'open' && channel.bufferedAmount > 0)
      ) {
        await new Promise<void>((resolve) => {
          const timer = window.setTimeout(resolve, bufferPollMs)
          for (const channel of channels) {
            channel.addEventListener(
              'bufferedamountlow',
              () => {
                window.clearTimeout(timer)
                resolve()
              },
              { once: true },
            )
          }
        })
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

async function warmupSender(page: Page): Promise<void> {
  if (warmupPackets <= 0 || warmupBytes <= 0) return

  await page.evaluate(
    async ({ packetBytes, packets }) => {
      const baseline = (
        window as Window &
          typeof globalThis & {
            __rtcBaseline?: { channel: RTCDataChannel; channels?: RTCDataChannel[] }
          }
      ).__rtcBaseline
      if (!baseline) throw new Error('RTC baseline sender is not installed')
      const channels = baseline.channels ?? [baseline.channel]
      const payload = new Uint8Array(packetBytes)
      for (let index = 0; index < packets; index += 1) {
        const channel = channels[index % channels.length]
        if (channel.readyState !== 'open') throw new Error(`Data channel is ${channel.readyState}`)
        channel.send(payload)
      }
      while (
        channels.some((channel) => channel.readyState === 'open' && channel.bufferedAmount > 0)
      ) {
        await new Promise<void>((resolve) => window.setTimeout(resolve, 20))
      }
    },
    { packetBytes: warmupBytes, packets: warmupPackets },
  )
}

async function waitForReceiver(page: Page): Promise<ReceiverResult> {
  return page.evaluate((bytes) => {
    const baseline = (
      window as Window &
        typeof globalThis & {
          __rtcBaseline?: { waitForBytes: (targetBytes: number) => Promise<ReceiverResult> }
        }
    ).__rtcBaseline
    if (!baseline) throw new Error('RTC baseline receiver is not installed')
    return baseline.waitForBytes(bytes)
  }, transferBytes)
}

async function readRtcStats(page: Page): Promise<RtcStatsSummary> {
  return page.evaluate(async () => {
    const baseline = (
      window as Window &
        typeof globalThis & {
          __rtcBaseline?: { pc?: RTCPeerConnection; pcs?: RTCPeerConnection[] }
        }
    ).__rtcBaseline
    if (!baseline) return { candidateType: null, rttMs: null }

    type CandidatePairStats = RTCStats & {
      currentRoundTripTime?: number
      localCandidateId?: string
      nominated?: boolean
      selected?: boolean
      state?: string
    }
    type TransportStats = RTCStats & {
      selectedCandidatePairId?: string
    }

    const pcs = baseline.pcs ?? (baseline.pc ? [baseline.pc] : [])
    const candidateTypes: string[] = []
    const rtts: number[] = []
    for (const pc of pcs) {
      const stats = await pc.getStats()
      let selectedPair: CandidatePairStats | null = null
      for (const report of stats.values()) {
        const transport = report as TransportStats
        if (report.type === 'transport' && typeof transport.selectedCandidatePairId === 'string') {
          selectedPair =
            (stats.get(transport.selectedCandidatePairId) as CandidatePairStats | undefined) ?? null
          break
        }
      }
      if (!selectedPair) {
        for (const report of stats.values()) {
          const candidatePair = report as CandidatePairStats
          if (
            report.type === 'candidate-pair' &&
            (candidatePair.selected ||
              (candidatePair.nominated && candidatePair.state === 'succeeded'))
          ) {
            selectedPair = candidatePair
            break
          }
        }
      }

      if (selectedPair && typeof selectedPair.localCandidateId === 'string') {
        const local = stats.get(selectedPair.localCandidateId)
        if (typeof local?.candidateType === 'string') candidateTypes.push(local.candidateType)
      }
      if (typeof selectedPair?.currentRoundTripTime === 'number') {
        rtts.push(selectedPair.currentRoundTripTime * 1000)
      }
    }

    return {
      candidateType: candidateTypes[0] ?? null,
      rttMs:
        rtts.length === 0
          ? null
          : Math.round(rtts.reduce((sum, value) => sum + value, 0) / rtts.length),
    }
  })
}

async function readRtcStatsSnapshot(page: Page): Promise<RtcStatsSnapshot> {
  return page.evaluate(async () => {
    const baseline = (
      window as Window &
        typeof globalThis & {
          __rtcBaseline?: { pc?: RTCPeerConnection; pcs?: RTCPeerConnection[] }
        }
    ).__rtcBaseline
    if (!baseline) {
      return {
        dataChannels: [],
        localCandidates: [],
        remoteCandidates: [],
        selectedCandidatePair: null,
        selectedCandidatePairs: [],
        sctpTransports: [],
        transports: [],
      }
    }

    const cloneReport = (report: RTCStats): Record<string, unknown> =>
      Object.fromEntries(Object.entries(report).filter(([, value]) => typeof value !== 'function'))

    type CandidatePairStats = RTCStats & {
      nominated?: boolean
      selected?: boolean
      state?: string
    }
    type TransportStats = RTCStats & {
      selectedCandidatePairId?: string
    }

    const dataChannels: Record<string, unknown>[] = []
    const localCandidates: Record<string, unknown>[] = []
    const remoteCandidates: Record<string, unknown>[] = []
    const selectedCandidatePairs: Record<string, unknown>[] = []
    const sctpTransports: Record<string, unknown>[] = []
    const transports: Record<string, unknown>[] = []
    const pcs = baseline.pcs ?? (baseline.pc ? [baseline.pc] : [])

    for (const pc of pcs) {
      const stats = await pc.getStats()
      let selectedCandidatePair: Record<string, unknown> | null = null
      for (const report of stats.values()) {
        const transport = report as TransportStats
        if (report.type === 'transport' && typeof transport.selectedCandidatePairId === 'string') {
          const pair = stats.get(transport.selectedCandidatePairId)
          if (pair) selectedCandidatePair = cloneReport(pair)
          break
        }
      }
      if (!selectedCandidatePair) {
        for (const report of stats.values()) {
          const pair = report as CandidatePairStats
          if (
            report.type === 'candidate-pair' &&
            (pair.selected || (pair.nominated && pair.state === 'succeeded'))
          ) {
            selectedCandidatePair = cloneReport(report)
            break
          }
        }
      }
      if (selectedCandidatePair) selectedCandidatePairs.push(selectedCandidatePair)

      const reportsByType = (type: string): Record<string, unknown>[] =>
        [...stats.values()].filter((report) => report.type === type).map(cloneReport)
      dataChannels.push(...reportsByType('data-channel'))
      localCandidates.push(...reportsByType('local-candidate'))
      remoteCandidates.push(...reportsByType('remote-candidate'))
      sctpTransports.push(...reportsByType('sctp-transport'))
      transports.push(...reportsByType('transport'))
    }

    const aggregateSelectedPair = aggregateReports(selectedCandidatePairs)

    return {
      dataChannels,
      localCandidates,
      remoteCandidates,
      selectedCandidatePair: aggregateSelectedPair,
      selectedCandidatePairs,
      sctpTransports,
      transports,
    }

    function aggregateReports(reports: Record<string, unknown>[]): Record<string, unknown> | null {
      if (reports.length === 0) return null
      const aggregate: Record<string, unknown> = {
        id: 'aggregate-selected-candidate-pair',
        peerConnectionCount: reports.length,
        type: 'candidate-pair',
      }
      const sumKeys = [
        'bytesDiscardedOnSend',
        'bytesReceived',
        'bytesSent',
        'packetsDiscardedOnSend',
        'packetsReceived',
        'packetsSent',
        'requestsReceived',
        'requestsSent',
        'responsesReceived',
        'responsesSent',
      ]
      for (const key of sumKeys) {
        const values = reports
          .map((report) => report[key])
          .filter((value): value is number => typeof value === 'number' && Number.isFinite(value))
        if (values.length > 0) aggregate[key] = values.reduce((sum, value) => sum + value, 0)
      }
      const rtts = reports
        .map((report) => report.currentRoundTripTime)
        .filter((value): value is number => typeof value === 'number' && Number.isFinite(value))
      if (rtts.length > 0) {
        aggregate.currentRoundTripTime = rtts.reduce((sum, value) => sum + value, 0) / rtts.length
      }
      return aggregate
    }
  })
}

async function startRtcStatsSampler(page: Page): Promise<void> {
  if (!collectStatsTrace) return

  await page.evaluate((intervalMs) => {
    type StatsSample = RtcStatsTraceSample & {
      startedAtMs?: number
    }
    type SamplerWindow = Window &
      typeof globalThis & {
        __rtcBaseline?: { pc?: RTCPeerConnection; pcs?: RTCPeerConnection[] }
        __rtcStatsSampler?: {
          samples: RtcStatsTraceSample[]
          stop: () => Promise<RtcStatsTraceSample[]>
        }
      }

    const baseline = (window as SamplerWindow).__rtcBaseline
    if (!baseline) throw new Error('RTC baseline sender is not installed')

    const samples: RtcStatsTraceSample[] = []
    let previous: StatsSample | null = null
    let stopped = false
    let timer: number | undefined
    const startedAt = performance.now()

    const numberOrNull = (value: unknown): number | null =>
      typeof value === 'number' && Number.isFinite(value) ? value : null
    const numberOrZero = (value: unknown): number =>
      typeof value === 'number' && Number.isFinite(value) ? value : 0

    const addNullable = (left: number | null, right: number | null): number | null => {
      if (left === null) return right
      if (right === null) return left
      return left + right
    }

    const intervalBps = (
      current: number | null,
      prior: number | null,
      elapsedMs: number,
    ): number | null => {
      if (current === null || prior === null || elapsedMs <= 0) return null
      return Math.round(((current - prior) * 8 * 1000) / elapsedMs)
    }

    const cloneSample = async (): Promise<RtcStatsTraceSample> => {
      type CandidatePairStats = RTCStats & {
        bytesDiscardedOnSend?: number
        bytesReceived?: number
        bytesSent?: number
        currentRoundTripTime?: number
        nominated?: boolean
        packetsDiscardedOnSend?: number
        selected?: boolean
        state?: string
      }
      type DataChannelStats = RTCStats & {
        bytesReceived?: number
        bytesSent?: number
        messagesReceived?: number
        messagesSent?: number
      }
      type TransportStats = RTCStats & {
        selectedCandidatePairId?: string
      }

      let candidatePairBytesReceived: number | null = null
      let candidatePairBytesSent: number | null = null
      let bytesDiscardedOnSend: number | null = null
      let packetsDiscardedOnSend: number | null = null
      let dataChannelBytesReceived = 0
      let dataChannelBytesSent = 0
      let dataChannelMessagesReceived = 0
      let dataChannelMessagesSent = 0
      const rtts: number[] = []
      const pcs = baseline.pcs ?? (baseline.pc ? [baseline.pc] : [])

      for (const pc of pcs) {
        const stats = await pc.getStats()
        let selectedPair: CandidatePairStats | null = null
        for (const report of stats.values()) {
          const transport = report as TransportStats
          if (
            report.type === 'transport' &&
            typeof transport.selectedCandidatePairId === 'string'
          ) {
            selectedPair =
              (stats.get(transport.selectedCandidatePairId) as CandidatePairStats | undefined) ??
              null
            break
          }
        }
        if (!selectedPair) {
          for (const report of stats.values()) {
            const pair = report as CandidatePairStats
            if (
              report.type === 'candidate-pair' &&
              (pair.selected || (pair.nominated && pair.state === 'succeeded'))
            ) {
              selectedPair = pair
              break
            }
          }
        }

        candidatePairBytesReceived = addNullable(
          candidatePairBytesReceived,
          numberOrNull(selectedPair?.bytesReceived),
        )
        candidatePairBytesSent = addNullable(
          candidatePairBytesSent,
          numberOrNull(selectedPair?.bytesSent),
        )
        bytesDiscardedOnSend = addNullable(
          bytesDiscardedOnSend,
          numberOrNull(selectedPair?.bytesDiscardedOnSend),
        )
        packetsDiscardedOnSend = addNullable(
          packetsDiscardedOnSend,
          numberOrNull(selectedPair?.packetsDiscardedOnSend),
        )
        if (typeof selectedPair?.currentRoundTripTime === 'number') {
          rtts.push(selectedPair.currentRoundTripTime * 1000)
        }

        for (const report of stats.values()) {
          if (report.type !== 'data-channel') continue
          const dataChannel = report as DataChannelStats
          dataChannelBytesReceived += numberOrZero(dataChannel.bytesReceived)
          dataChannelBytesSent += numberOrZero(dataChannel.bytesSent)
          dataChannelMessagesReceived += numberOrZero(dataChannel.messagesReceived)
          dataChannelMessagesSent += numberOrZero(dataChannel.messagesSent)
        }
      }

      const now = performance.now()
      const tMs = Math.round(now - startedAt)
      const elapsedFromPrevious =
        previous?.startedAtMs === undefined ? 0 : now - previous.startedAtMs
      const sample: RtcStatsTraceSample = {
        candidatePairBytesReceived,
        candidatePairBytesSent,
        currentRoundTripTimeMs:
          rtts.length === 0
            ? null
            : Math.round(rtts.reduce((sum, value) => sum + value, 0) / rtts.length),
        dataChannelBytesReceived,
        dataChannelBytesSent,
        dataChannelMessagesReceived,
        dataChannelMessagesSent,
        intervalCandidatePairReceiveBps: intervalBps(
          candidatePairBytesReceived,
          previous?.candidatePairBytesReceived ?? null,
          elapsedFromPrevious,
        ),
        intervalCandidatePairSendBps: intervalBps(
          candidatePairBytesSent,
          previous?.candidatePairBytesSent ?? null,
          elapsedFromPrevious,
        ),
        intervalDataChannelReceiveBps: intervalBps(
          dataChannelBytesReceived,
          previous?.dataChannelBytesReceived ?? null,
          elapsedFromPrevious,
        ),
        intervalDataChannelSendBps: intervalBps(
          dataChannelBytesSent,
          previous?.dataChannelBytesSent ?? null,
          elapsedFromPrevious,
        ),
        packetsDiscardedOnSend,
        tMs,
        bytesDiscardedOnSend,
      }
      previous = { ...sample, startedAtMs: now }
      samples.push(sample)
      return sample
    }

    const sampleLoop = async () => {
      if (stopped) return
      await cloneSample().catch(() => {})
      if (!stopped) timer = window.setTimeout(sampleLoop, intervalMs)
    }

    void cloneSample().finally(() => {
      if (!stopped) timer = window.setTimeout(sampleLoop, intervalMs)
    })
    ;(window as SamplerWindow).__rtcStatsSampler = {
      samples,
      stop: async () => {
        stopped = true
        if (timer !== undefined) window.clearTimeout(timer)
        await cloneSample().catch(() => undefined)
        return samples
      },
    }
  }, statsTraceIntervalMs)
}

async function stopRtcStatsSampler(page: Page): Promise<RtcStatsTraceSample[] | undefined> {
  if (!collectStatsTrace) return undefined

  return page.evaluate(async () => {
    const sampler = (
      window as Window &
        typeof globalThis & {
          __rtcStatsSampler?: { stop: () => Promise<RtcStatsTraceSample[]> }
        }
    ).__rtcStatsSampler
    return sampler ? sampler.stop() : []
  })
}

async function startProfileCapture(
  receiver: Page,
  sender: Page,
): Promise<{ stop: () => Promise<{ receiver: CpuProfile; sender: CpuProfile }> } | null> {
  if (!profileEnabled) return null

  const [receiverSession, senderSession] = await Promise.all([
    receiver.context().newCDPSession(receiver),
    sender.context().newCDPSession(sender),
  ])
  await Promise.all([
    receiverSession.send('Profiler.enable'),
    senderSession.send('Profiler.enable'),
  ])
  await Promise.all([receiverSession.send('Profiler.start'), senderSession.send('Profiler.start')])

  return {
    stop: async () => {
      const [receiverResult, senderResult] = await Promise.all([
        stopProfile(receiverSession),
        stopProfile(senderSession),
      ])
      return { receiver: receiverResult.profile, sender: senderResult.profile }
    },
  }
}

async function stopProfile(session: CDPSession): Promise<{ profile: CpuProfile }> {
  try {
    return await session.send('Profiler.stop')
  } finally {
    await session.detach().catch(() => {})
  }
}

function summarizeProfile(profile: CpuProfile): Array<{
  function: string
  samples: number
  selfMs: number
  url: string
}> {
  const nodeById = new Map(profile.nodes.map((node) => [node.id, node]))
  const timeDeltas = profile.timeDeltas ?? []
  const byNode = new Map<number, { samples: number; us: number }>()
  for (const [sampleIndex, nodeId] of (profile.samples ?? []).entries()) {
    const current = byNode.get(nodeId) ?? { samples: 0, us: 0 }
    current.samples += 1
    current.us += timeDeltas[sampleIndex] ?? 0
    byNode.set(nodeId, current)
  }

  return [...byNode.entries()]
    .map(([nodeId, timing]) => {
      const node = nodeById.get(nodeId)
      const rawUrl = node?.callFrame.url || '(runtime)'
      return {
        function: node?.callFrame.functionName || '(anonymous)',
        samples: timing.samples,
        selfMs: Number((timing.us / 1000).toFixed(1)),
        url: rawUrl.includes('/tests/')
          ? rawUrl.slice(rawUrl.indexOf('/tests/') + 1)
          : path.basename(rawUrl) || rawUrl,
      }
    })
    .filter((row) => row.selfMs > 0)
    .sort((a, b) => b.selfMs - a.selfMs)
    .slice(0, 12)
}

async function saveProfiles(profiles: { receiver: CpuProfile; sender: CpuProfile }): Promise<void> {
  const dir = path.join(process.cwd(), 'test-results', 'docker-rtcdatachannel-baseline-profiles')
  await mkdir(dir, { recursive: true })
  await Promise.all([
    writeFile(path.join(dir, 'baseline-receiver.cpuprofile'), JSON.stringify(profiles.receiver)),
    writeFile(path.join(dir, 'baseline-sender.cpuprofile'), JSON.stringify(profiles.sender)),
  ])
}

async function startWebRtcLab(): Promise<WebRtcLab> {
  if (labMode === 'host') {
    const hostLab = await startHostWebRtcLab()
    return {
      ...hostLab,
      newPage: (peer: unknown) => hostLab.newPage(peer as HostWebRtcLab['peers']['sender']),
    }
  }
  const dockerLab = await startDockerWebRtcLab()
  return {
    ...dockerLab,
    newPage: (peer: unknown) => dockerLab.newPage(peer as DockerWebRtcLab['peers']['sender']),
  }
}

async function connectPeers(lab: WebRtcLab): Promise<{
  packetDelay: PacketDelayHandle
  receiver: Page
  sender: Page
}> {
  const [receiver, sender] = await Promise.all([
    lab.newPage(lab.peers.receiver),
    lab.newPage(lab.peers.sender),
  ])
  await Promise.all([
    setupReceiver(receiver),
    setupSender(sender, {
      channelCount,
      dataChannelPriority,
      maxPacketLifeTime,
      maxRetransmits,
      mockAudio,
      mockAudioContentHint,
      ordered,
      peerConnectionCount,
    }),
  ])
  const offers = await createOffers(sender)
  const packetDelaySetup = await maybePrepareRelayPacketDelay(offers)
  const answers = await createAnswers(receiver, packetDelaySetup.offers)
  const { answers: acceptedAnswers, packetDelay } = await packetDelaySetup.complete(answers)
  await acceptAnswers(sender, acceptedAnswers)
  return { packetDelay, receiver, sender }
}

async function readSelectedPacketDelayFlows(page: Page): Promise<PacketDelayFlow[]> {
  return page.evaluate(async () => {
    const baseline = (
      window as Window &
        typeof globalThis & {
          __rtcBaseline?: { pc?: RTCPeerConnection; pcs?: RTCPeerConnection[] }
        }
    ).__rtcBaseline
    if (!baseline) throw new Error('RTC baseline sender is not installed')

    type CandidatePairStats = RTCStats & {
      localCandidateId?: string
      nominated?: boolean
      remoteCandidateId?: string
      selected?: boolean
      state?: string
    }
    type CandidateStats = RTCStats & {
      address?: string
      candidateType?: string
      ip?: string
      port?: number
      protocol?: string
    }
    type TransportStats = RTCStats & {
      selectedCandidatePairId?: string
    }
    type Flow = {
      dstAddress: string
      dstPort: number
      srcAddress: string
      srcPort: number
    }

    const flows: Flow[] = []
    const pcs = baseline.pcs ?? (baseline.pc ? [baseline.pc] : [])
    for (const pc of pcs) {
      const stats = await pc.getStats()
      let selectedPair: CandidatePairStats | null = null
      for (const report of stats.values()) {
        const transport = report as TransportStats
        if (report.type === 'transport' && typeof transport.selectedCandidatePairId === 'string') {
          selectedPair =
            (stats.get(transport.selectedCandidatePairId) as CandidatePairStats | undefined) ??
            null
          break
        }
      }
      if (!selectedPair) {
        for (const report of stats.values()) {
          const pair = report as CandidatePairStats
          if (
            report.type === 'candidate-pair' &&
            (pair.selected || (pair.nominated && pair.state === 'succeeded'))
          ) {
            selectedPair = pair
            break
          }
        }
      }
      if (!selectedPair?.localCandidateId || !selectedPair.remoteCandidateId) continue
      const local = stats.get(selectedPair.localCandidateId) as CandidateStats | undefined
      const remote = stats.get(selectedPair.remoteCandidateId) as CandidateStats | undefined
      const srcAddress = local?.address ?? local?.ip
      const dstAddress = remote?.address ?? remote?.ip
      const srcPort = local?.port
      const dstPort = remote?.port
      const protocol = local?.protocol ?? remote?.protocol
      if (
        srcAddress &&
        dstAddress &&
        typeof srcPort === 'number' &&
        typeof dstPort === 'number' &&
        (!protocol || protocol.toLowerCase() === 'udp')
      ) {
        flows.push({ dstAddress, dstPort, srcAddress, srcPort })
      }
    }
    return flows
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
  const lines = sdp.split(/\r?\n/)
  const nextLines: string[] = []
  for (const line of lines) {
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

test.describe('Docker RTCDataChannel baseline benchmark', () => {
  test.skip(!enabled, 'Set DOCKER_RTC_BASELINE_BENCH=1 to run the Docker RTC baseline')

  test('sends generated bytes over a bare RTCDataChannel in shaped containers', async () => {
    test.setTimeout(20 * 60_000)

    const lab = await startWebRtcLab()
    try {
      const trafficControl = await lab.readTrafficControl()
      console.log('\nDocker RTCDataChannel baseline traffic shaping')
      console.table(trafficControl)

      const { packetDelay, receiver, sender } = await connectPeers(lab)
      try {
        await warmupSender(sender)
        const profileCapture = await startProfileCapture(receiver, sender)
        await startRtcStatsSampler(sender)
        const startedAt = performance.now()
        const [senderResult, receiverResult] = await Promise.all([
          runSender(sender),
          waitForReceiver(receiver),
        ])
        const elapsedMs = performance.now() - startedAt
        const statsTrace = await stopRtcStatsSampler(sender)
        const profiles = await profileCapture?.stop()
        if (profiles) {
          await saveProfiles(profiles)
          console.log('\nDocker RTCDataChannel baseline CPU profile / receiver')
          console.table(summarizeProfile(profiles.receiver))
          console.log('\nDocker RTCDataChannel baseline CPU profile / sender')
          console.table(summarizeProfile(profiles.sender))
        }

        const [rtc, stats] = await Promise.all([
          readRtcStats(sender),
          collectStats ? readRtcStatsSnapshot(sender) : Promise.resolve(undefined),
        ])
        const packetDelayStatus = await packetDelay
          .readStatus?.()
          .catch((error) => `Could not read relay packet-delay status: ${String(error)}`)
        const packetDelaySelectedFlows =
          packetDelay.flows === undefined
            ? undefined
            : await readSelectedPacketDelayFlows(sender).catch(() => undefined)
        const result: BaselineResult = {
          bandwidth: lab.bandwidth,
          bytes: transferBytes,
          candidateType: rtc.candidateType,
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
          mockAudio,
          payloadType,
          peerConnectionCount,
          sdpBandwidth,
          sdpStripMedia,
          receiverBinaryType,
          receiverElapsedMs: Math.round(receiverResult.elapsedMs),
          receiverMessages: receiverResult.messages,
          rtcRttMs: rtc.rttMs,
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
          stats,
          statsTrace,
          packetDelayApplyOutput: packetDelay.applyOutput,
          packetDelayFlows: packetDelay.flows,
          packetDelaySelectedFlows,
          packetDelayStatus,
          trafficControl,
          warmupBytes,
          warmupPackets,
        }

        console.log('\nDocker RTCDataChannel baseline sender')
        console.table([senderResult])
        console.log('\nDocker RTCDataChannel baseline throughput')
        console.table([result])
        if (stats) {
          console.log('\nDocker RTCDataChannel selected candidate pair stats')
          console.table(stats.selectedCandidatePair ? [stats.selectedCandidatePair] : [])
          console.log('\nDocker RTCDataChannel transport stats')
          console.table(stats.transports)
          console.log('\nDocker RTCDataChannel SCTP transport stats')
          console.table(stats.sctpTransports)
          console.log('\nDocker RTCDataChannel data-channel stats')
          console.table(stats.dataChannels)
        }
        if (statsTrace) {
          console.log('\nDocker RTCDataChannel stats trace')
          console.table(statsTrace.slice(-10))
        }
        if (jsonlPath) {
          await appendFile(jsonlPath, `${JSON.stringify(result)}\n`)
        }

        expect(senderResult.bytes).toBe(transferBytes)
        expect(receiverResult.bytes).toBe(transferBytes)
        expect(result.mibPerSecond).toBeGreaterThan(0)
      } finally {
        await packetDelay.cleanup()
        await Promise.allSettled([receiver.close(), sender.close()])
      }
    } finally {
      await lab.close()
    }
  })
})
