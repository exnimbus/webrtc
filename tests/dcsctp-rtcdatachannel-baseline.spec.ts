import { appendFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'
import {
  dcsctpRequest,
  dcsctpUdpAddress,
  startDcsctpWebRtcLab,
  type DcsctpPeer,
} from './helpers/dcsctp-webrtc-lab'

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
  status: string
  udpAddress: string
}

type PacketDelayHandle = {
  applyOutput?: string
  cleanup: () => Promise<void>
  flows?: []
  readStatus?: () => Promise<string>
}

const enabled = process.env.DCSCTP_RTC_BASELINE_BENCH === '1'
const peerImplementation = process.env.DCSCTP_RTC_PEER_IMPLEMENTATION ?? 'dcsctp-dcsctp'
const defaultBytes = 100 * 1024 * 1024
const transferBytes = Number(
  process.env.DCSCTP_RTC_BASELINE_BYTES ??
    process.env.DOCKER_RTC_BASELINE_BYTES ??
    process.env.DOCKER_WEBRTC_BYTES ??
    defaultBytes,
)
const chunkBytes = Number(
  process.env.DCSCTP_RTC_BASELINE_CHUNK_BYTES ??
    process.env.DOCKER_RTC_BASELINE_CHUNK_BYTES ??
    224 * 1024,
)
const sendBufferHighWaterBytes = Number(
  process.env.DCSCTP_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES ??
    8 * 1024 * 1024,
)
const sendBufferLowWaterBytes = Number(
  process.env.DCSCTP_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    process.env.DOCKER_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES ??
    4 * 1024 * 1024,
)
const ordered = (process.env.DCSCTP_RTC_BASELINE_ORDERED ?? process.env.DOCKER_RTC_BASELINE_ORDERED) !== '0'
const channelCount = Math.max(
  1,
  Number(process.env.DCSCTP_RTC_BASELINE_CHANNELS ?? process.env.DOCKER_RTC_BASELINE_CHANNELS ?? 1),
)
const jsonlPath = process.env.DCSCTP_RTC_BASELINE_JSONL ?? process.env.DOCKER_RTC_BASELINE_JSONL
const experimentName =
  process.env.DCSCTP_RTC_BASELINE_EXPERIMENT ?? process.env.DOCKER_RTC_BASELINE_EXPERIMENT ?? 'default'
const delayMode: string =
  process.env.DCSCTP_RTC_BASELINE_DELAY_MODE ?? process.env.DOCKER_RTC_BASELINE_DELAY_MODE ?? 'tc'
if (delayMode !== 'tc') {
  throw new Error(`Unsupported DCSCTP_RTC_BASELINE_DELAY_MODE: ${delayMode}. Use "tc".`)
}
const configuredRttMs = Number(
  process.env.DCSCTP_WEBRTC_RTT_MS ?? process.env.DOCKER_WEBRTC_RTT_MS ?? 40,
)
const warmupPackets = Math.max(
  0,
  Number(process.env.DCSCTP_RTC_BASELINE_WARMUP_PACKETS ?? process.env.DOCKER_RTC_BASELINE_WARMUP_PACKETS ?? 0),
)
const warmupBytes = Math.max(
  0,
  Number(process.env.DCSCTP_RTC_BASELINE_WARMUP_BYTES ?? process.env.DOCKER_RTC_BASELINE_WARMUP_BYTES ?? 1200),
)
const bufferPollMs = Math.max(
  1,
  Number(process.env.DCSCTP_RTC_BASELINE_BUFFER_POLL_MS ?? process.env.DOCKER_RTC_BASELINE_BUFFER_POLL_MS ?? 10),
)
const labMode = 'docker' as 'docker' | 'host'

async function resetPeer(peer: DcsctpPeer): Promise<string> {
  const reset = await dcsctpRequest<ResetResponse>(peer, '/reset', {
    body: {
      bindAddress: peer.container ? '0.0.0.0:0' : '127.0.0.1:0',
      channelCount,
      maxMessageSize: Math.max(chunkBytes, 1024 * 1024),
      maxReceiverWindowBufferSize: Math.max(transferBytes, 64 * 1024 * 1024),
      maxSendBufferSize: Math.max(sendBufferHighWaterBytes * channelCount * 2, 64 * 1024 * 1024),
    },
  })
  return dcsctpUdpAddress(peer, reset.udpAddress)
}

async function connectPeers(
  sender: DcsctpPeer,
  receiver: DcsctpPeer,
): Promise<PacketDelayHandle> {
  const [senderAddress, receiverAddress] = await Promise.all([resetPeer(sender), resetPeer(receiver)])
  await dcsctpRequest(receiver, '/connect', {
    body: {
      active: false,
      remoteAddress: senderAddress,
    },
  })
  await dcsctpRequest(sender, '/connect', {
    body: {
      active: true,
      remoteAddress: receiverAddress,
    },
    timeoutMs: 60_000,
  })
  return { cleanup: async () => {} }
}

async function warmupSender(peer: DcsctpPeer): Promise<void> {
  await dcsctpRequest(peer, '/warmup', {
    body: { bytes: warmupBytes, packets: warmupPackets },
    timeoutMs: 120_000,
  })
}

async function runSender(peer: DcsctpPeer): Promise<SenderResult> {
  return dcsctpRequest(peer, '/send', {
    body: {
      bufferPollMs,
      bytes: transferBytes,
      chunkBytes,
      highWater: sendBufferHighWaterBytes,
      lowWater: sendBufferLowWaterBytes,
      ordered,
    },
    timeoutMs: 10 * 60_000,
  })
}

async function waitForReceiver(peer: DcsctpPeer): Promise<ReceiverResult> {
  return dcsctpRequest(peer, '/wait', {
    body: { bytes: transferBytes },
    timeoutMs: 10 * 60_000,
  })
}

test.describe('dcSCTP baseline benchmark', () => {
  test.skip(!enabled, 'Set DCSCTP_RTC_BASELINE_BENCH=1 to run the dcSCTP baseline')
  test.skip(peerImplementation !== 'dcsctp-dcsctp', 'Raw dcSCTP does not implement ICE/DTLS/SDP for Chrome interop')

  test('sends generated bytes over a raw dcSCTP peer pair', async () => {
    test.setTimeout(20 * 60_000)

    const lab = await startDcsctpWebRtcLab()
    try {
      const trafficControl = await lab.readTrafficControl()
      console.log('\ndcSCTP baseline traffic shaping')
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
        const result = {
          bandwidth: lab.bandwidth,
          bytes: transferBytes,
          candidateType: null,
          channelCount,
          chunkBytes,
          dataChannelPriority: 'default',
          delayMode,
          elapsedMs: Math.round(elapsedMs),
          experiment: experimentName,
          labMode,
          maxBufferedMiB: Number((senderResult.maxBufferedAmount / 1024 / 1024).toFixed(2)),
          mibPerSecond: Number((transferBytes / 1024 / 1024 / (elapsedMs / 1000)).toFixed(2)),
          mode: ordered ? 'reliable-ordered' : 'reliable-unordered',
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
          packetDelayStatus,
          trafficControl,
          warmupBytes,
          warmupPackets,
        }
        console.log('\ndcSCTP baseline sender')
        console.table([senderResult])
        console.log('\ndcSCTP baseline throughput')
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
