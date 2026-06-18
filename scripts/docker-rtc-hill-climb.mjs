import { appendFile, mkdir, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'

const execFileAsync = promisify(execFile)
const kib = 1024
const mib = 1024 * 1024
const timestamp = new Date().toISOString().replace(/[:.]/g, '-')

const outputDir =
  process.env.DOCKER_RTC_HILL_OUTPUT_DIR ?? path.join('test-results', 'bdp-search')
const resultsPath =
  process.env.DOCKER_RTC_HILL_JSONL ?? path.join(outputDir, `results-${timestamp}.jsonl`)
const summaryPath =
  process.env.DOCKER_RTC_HILL_SUMMARY ?? path.join(outputDir, `summary-${timestamp}.json`)
const tmpResultsPath = path.join(tmpdir(), `webrtc-bdp-search-${process.pid}.jsonl`)
const durableResultsPath = path.join(
  tmpdir(),
  `webrtc-bdp-search-results-${process.pid}.jsonl`,
)

const maxRuns = envNumber('DOCKER_RTC_HILL_MAX_RUNS', 32)
const repeats = envNumber('DOCKER_RTC_HILL_REPEATS', 1)
const beamWidth = envNumber('DOCKER_RTC_HILL_BEAM_WIDTH', 4)
const transferBytes = envNumber('DOCKER_RTC_HILL_BYTES', 64 * mib)
const rttMs = envNumber('DOCKER_RTC_HILL_RTT_MS', 40)
const targetMiBps = envNumber('DOCKER_RTC_HILL_TARGET_MIBPS', 64)
const peerImplementation = process.env.DOCKER_RTC_HILL_PEER_IMPLEMENTATION ?? 'chrome-chrome'
const isIrohPeer = peerImplementation === 'iroh-iroh'
const delayMode = process.env.DOCKER_RTC_HILL_DELAY_MODE ?? 'tc'
if (delayMode !== 'tc') {
  throw new Error(`Unsupported DOCKER_RTC_HILL_DELAY_MODE: ${delayMode}. Use "tc".`)
}
const networkMode = 'isolated'
const labMode = 'docker'
const spec =
  peerImplementation === 'pion-pion'
    ? 'tests/pion-rtcdatachannel-baseline.spec.ts'
    : peerImplementation === 'dcsctp-dcsctp'
      ? 'tests/dcsctp-rtcdatachannel-baseline.spec.ts'
    : peerImplementation === 'iroh-iroh'
      ? 'tests/iroh-rtcdatachannel-baseline.spec.ts'
    : peerImplementation === 'chrome-pion' || peerImplementation === 'pion-chrome'
      ? 'tests/mixed-rtcdatachannel-baseline.spec.ts'
    : 'tests/docker-rtcdatachannel-baseline.spec.ts'
const timeoutMs = envNumber('DOCKER_RTC_HILL_TIMEOUT_MS', 20 * 60_000)

const requestedChannels = envList('DOCKER_RTC_HILL_CHANNELS', [1, 2, 3, 4, 5, 6, 8, 10])
const requestedPeerConnections = envList('DOCKER_RTC_HILL_PEER_CONNECTIONS', [1, 2, 4])
const webrtcParallelism = [...new Set([...requestedPeerConnections, ...requestedChannels])].sort(
  (a, b) => a - b,
)

const axes = {
  channels: isIrohPeer ? requestedChannels : webrtcParallelism,
  peerConnections: isIrohPeer ? [1] : webrtcParallelism,
  chunks: envList('DOCKER_RTC_HILL_CHUNKS', [
    16 * kib,
    32 * kib,
    64 * kib,
    128 * kib,
    224 * kib,
    240 * kib,
  ]),
  highWater: envList('DOCKER_RTC_HILL_HIGH_WATER', [
    128 * kib,
    192 * kib,
    256 * kib,
    384 * kib,
    512 * kib,
    768 * kib,
    1 * mib,
    2 * mib,
    4 * mib,
  ]),
  lowRatio: envList('DOCKER_RTC_HILL_LOW_RATIOS', [0.25, 0.5, 0.75]),
  ordered: isIrohPeer ? [1] : envList('DOCKER_RTC_HILL_ORDERED', [0, 1]),
  payloads: isIrohPeer
    ? ['arraybuffer']
    : envStrings('DOCKER_RTC_HILL_PAYLOADS', ['arraybuffer', 'uint8array']),
  priorities: isIrohPeer ? ['default'] : envStrings('DOCKER_RTC_HILL_PRIORITIES', ['default', 'high']),
  reliabilities: isIrohPeer ? ['reliable'] : envStrings('DOCKER_RTC_HILL_RELIABILITIES', ['reliable']),
  sdpBandwidths: isIrohPeer
    ? ['none']
    : envStrings('DOCKER_RTC_HILL_SDP_BANDWIDTHS', ['none', 'as', 'tias']),
  mockAudio: isIrohPeer ? [0] : envList('DOCKER_RTC_HILL_MOCK_AUDIO', [0, 1]),
  mockAudioContentHints: isIrohPeer
    ? ['']
    : envStrings('DOCKER_RTC_HILL_MOCK_AUDIO_CONTENT_HINTS', ['', 'speech']),
  sdpStripMedia: isIrohPeer ? [0] : envList('DOCKER_RTC_HILL_SDP_STRIP_MEDIA', [0, 1]),
  warmupPackets: isIrohPeer ? [0] : envList('DOCKER_RTC_HILL_WARMUP_PACKETS', [0, 20]),
}

const targetBdpBytes = Math.round(targetMiBps * mib * (rttMs / 1000))

function envNumber(name, fallback) {
  const raw = process.env[name]
  if (raw === undefined || raw.trim() === '') return fallback
  const value = Number(raw)
  return Number.isFinite(value) ? value : fallback
}

function envList(name, fallback) {
  const raw = process.env[name]
  if (!raw) return fallback
  return raw
    .split(',')
    .map((part) => Number(part.trim()))
    .filter((value) => Number.isFinite(value))
}

function envStrings(name, fallback) {
  const raw = process.env[name]
  if (!raw) return fallback
  return raw
    .split(',')
    .map((part) => part.trim())
    .filter(Boolean)
}

function nearestIndex(values, target) {
  let bestIndex = 0
  let bestDistance = Number.POSITIVE_INFINITY
  for (const [index, value] of values.entries()) {
    if (typeof value === 'string' || typeof target === 'string') {
      if (value === target) return index
      continue
    }
    const distance = Math.abs(value - target)
    if (distance < bestDistance) {
      bestIndex = index
      bestDistance = distance
    }
  }
  return bestIndex
}

function candidateFromIndexes(indexes) {
  const highWaterBytes = axes.highWater[indexes.highWater]
  const peerConnectionCount = axes.peerConnections[indexes.peerConnections]
  const channelCount = isIrohPeer ? axes.channels[indexes.channels] : peerConnectionCount
  const mockAudio = Boolean(axes.mockAudio[indexes.mockAudio])
  const reliability = axes.reliabilities[indexes.reliability]
  return {
    aggregateHighWaterBytes: channelCount * highWaterBytes,
    bdpRatio: targetBdpBytes > 0 ? (channelCount * highWaterBytes) / targetBdpBytes : null,
    channelCount,
    chunkBytes: axes.chunks[indexes.chunk],
    dataChannelPriority: axes.priorities[indexes.priority],
    highWaterBytes,
    indexes,
    lowWaterBytes: Math.max(0, Math.floor(highWaterBytes * axes.lowRatio[indexes.lowRatio])),
    maxRetransmits: reliability === 'unreliable' ? 0 : undefined,
    mockAudio,
    mockAudioContentHint: mockAudio ? axes.mockAudioContentHints[indexes.mockAudioContentHint] : '',
    ordered: Boolean(axes.ordered[indexes.ordered]),
    payloadType: axes.payloads[indexes.payload],
    peerConnectionCount,
    reliability,
    sdpBandwidth: axes.sdpBandwidths[indexes.sdpBandwidth],
    sdpStripMedia: mockAudio && Boolean(axes.sdpStripMedia[indexes.sdpStripMedia]),
    warmupPackets: axes.warmupPackets[indexes.warmupPackets],
  }
}

function keyOf(candidate) {
  if (isIrohPeer) {
    return [
      candidate.channelCount,
      candidate.chunkBytes,
      candidate.highWaterBytes,
      candidate.lowWaterBytes,
      candidate.warmupPackets,
    ].join('|')
  }
  return [
    candidate.peerConnectionCount,
    candidate.channelCount,
    candidate.chunkBytes,
    candidate.highWaterBytes,
    candidate.lowWaterBytes,
    candidate.ordered ? 'ordered' : 'unordered',
    candidate.payloadType,
    candidate.reliability,
    candidate.dataChannelPriority,
    candidate.sdpBandwidth,
    candidate.mockAudio ? 'mock-audio' : 'no-audio',
    candidate.mockAudioContentHint || 'no-hint',
    candidate.sdpStripMedia ? 'strip-media' : 'keep-media',
    candidate.warmupPackets,
  ].join('|')
}

function candidateName(candidate) {
  if (isIrohPeer) {
    return [
      `quic${candidate.channelCount}`,
      `chunk${candidate.chunkBytes}`,
      `buf${candidate.highWaterBytes}-${candidate.lowWaterBytes}`,
      `warm${candidate.warmupPackets}`,
    ].join('_')
  }
  return [
    `pc${candidate.peerConnectionCount}`,
    `ch${candidate.channelCount}`,
    `chunk${candidate.chunkBytes}`,
    `buf${candidate.highWaterBytes}-${candidate.lowWaterBytes}`,
    candidate.ordered ? 'ordered' : 'unordered',
    candidate.payloadType,
    candidate.reliability,
    `prio-${candidate.dataChannelPriority}`,
    `sdp-${candidate.sdpBandwidth}`,
    candidate.mockAudio ? `audio-${candidate.mockAudioContentHint || 'none'}` : 'noaudio',
    candidate.sdpStripMedia ? 'stripmedia' : 'keepmedia',
    `warm${candidate.warmupPackets}`,
  ].join('_')
}

function isValidCandidate(candidate) {
  return (
    candidate.chunkBytes <= candidate.highWaterBytes &&
    (isIrohPeer || candidate.peerConnectionCount === candidate.channelCount) &&
    ['reliable', 'unreliable'].includes(candidate.reliability) &&
    ['default', 'high', 'medium', 'low'].includes(candidate.dataChannelPriority) &&
    ['none', 'as', 'tias'].includes(candidate.sdpBandwidth)
  )
}

function seedIndexes() {
  const desired = [
    [1, 4, 224 * kib, 256 * kib, 0.5, 0, 'arraybuffer', 'reliable', 'default', 'none', 0, '', 0, 0],
    [1, 6, 224 * kib, 256 * kib, 0.5, 0, 'arraybuffer', 'reliable', 'default', 'none', 0, '', 0, 0],
    [4, 4, 224 * kib, 256 * kib, 0.5, 1, 'arraybuffer', 'reliable', 'default', 'none', 0, '', 0, 0],
    [4, 4, 224 * kib, 256 * kib, 0.5, 1, 'arraybuffer', 'reliable', 'high', 'none', 0, '', 0, 0],
    [1, 4, 224 * kib, 256 * kib, 0.5, 0, 'arraybuffer', 'reliable', 'high', 'none', 0, '', 0, 0],
    [1, 4, 224 * kib, 256 * kib, 0.5, 0, 'arraybuffer', 'reliable', 'default', 'as', 0, '', 0, 0],
    [1, 4, 224 * kib, 256 * kib, 0.5, 0, 'arraybuffer', 'reliable', 'default', 'tias', 0, '', 0, 0],
    [
      1,
      4,
      224 * kib,
      256 * kib,
      0.5,
      0,
      'arraybuffer',
      'reliable',
      'default',
      'none',
      0,
      '',
      0,
      20,
    ],
    [
      1,
      4,
      224 * kib,
      256 * kib,
      0.5,
      0,
      'arraybuffer',
      'reliable',
      'high',
      'none',
      1,
      'speech',
      1,
      0,
    ],
    [1, 4, 128 * kib, 256 * kib, 0.5, 0, 'arraybuffer', 'reliable', 'default', 'none', 0, '', 0, 0],
    [1, 6, 128 * kib, 256 * kib, 0.5, 0, 'arraybuffer', 'reliable', 'default', 'none', 0, '', 0, 0],
    [1, 2, 224 * kib, 512 * kib, 0.5, 0, 'arraybuffer', 'reliable', 'default', 'none', 0, '', 0, 0],
  ]

  return desired.map(
    ([
      peerConnections,
      channels,
      chunk,
      highWater,
      lowRatio,
      ordered,
      payload,
      reliability,
      priority,
      sdpBandwidth,
      mockAudio,
      mockAudioContentHint,
      sdpStripMedia,
      warmupPackets,
    ]) => ({
      peerConnections: nearestIndex(axes.peerConnections, peerConnections),
      channels: nearestIndex(axes.channels, channels),
      chunk: nearestIndex(axes.chunks, chunk),
      highWater: nearestIndex(axes.highWater, highWater),
      lowRatio: nearestIndex(axes.lowRatio, lowRatio),
      ordered: nearestIndex(axes.ordered, ordered),
      payload: nearestIndex(axes.payloads, payload),
      reliability: nearestIndex(axes.reliabilities, reliability),
      priority: nearestIndex(axes.priorities, priority),
      sdpBandwidth: nearestIndex(axes.sdpBandwidths, sdpBandwidth),
      mockAudio: nearestIndex(axes.mockAudio, mockAudio),
      mockAudioContentHint: nearestIndex(axes.mockAudioContentHints, mockAudioContentHint),
      sdpStripMedia: nearestIndex(axes.sdpStripMedia, sdpStripMedia),
      warmupPackets: nearestIndex(axes.warmupPackets, warmupPackets),
    }),
  )
}

function neighborIndexes(indexes) {
  const dimensions = [
    ['channels', axes.channels.length],
    ...(isIrohPeer ? [] : [['peerConnections', axes.peerConnections.length]]),
    ['chunk', axes.chunks.length],
    ['highWater', axes.highWater.length],
    ['lowRatio', axes.lowRatio.length],
    ['ordered', axes.ordered.length],
    ['payload', axes.payloads.length],
    ['reliability', axes.reliabilities.length],
    ['priority', axes.priorities.length],
    ['sdpBandwidth', axes.sdpBandwidths.length],
    ['mockAudio', axes.mockAudio.length],
    ['mockAudioContentHint', axes.mockAudioContentHints.length],
    ['sdpStripMedia', axes.sdpStripMedia.length],
    ['warmupPackets', axes.warmupPackets.length],
  ]
  const neighbors = []
  for (const [dimension, length] of dimensions) {
    for (const delta of [-1, 1]) {
      const nextValue = indexes[dimension] + delta
      if (nextValue < 0 || nextValue >= length) continue
      neighbors.push({ ...indexes, [dimension]: nextValue })
    }
  }
  return neighbors
}

function numberAt(object, key) {
  const value = object?.[key]
  return typeof value === 'number' && Number.isFinite(value) ? value : 0
}

function scoreResult(result) {
  if (result.failed || !Number.isFinite(result.mibPerSecond)) return Number.NEGATIVE_INFINITY

  const selected = result.stats?.selectedCandidatePair ?? {}
  const bytesSent = numberAt(selected, 'bytesSent')
  const discardedBytes = numberAt(selected, 'bytesDiscardedOnSend')
  const packetsSent = numberAt(selected, 'packetsSent')
  const discardedPackets = numberAt(selected, 'packetsDiscardedOnSend')
  const discardByteRatio = discardedBytes / Math.max(1, bytesSent + discardedBytes)
  const discardPacketRatio = discardedPackets / Math.max(1, packetsSent + discardedPackets)
  const rtt = numberAt(selected, 'currentRoundTripTime') * 1000 || result.rtcRttMs || 0
  const drainRatio = result.senderDrainWaitMs / Math.max(1, result.elapsedMs)

  const discardPenalty =
    result.mibPerSecond * Math.min(0.8, discardByteRatio * 12 + discardPacketRatio * 4)
  const drainPenalty = result.mibPerSecond * Math.min(0.4, Math.max(0, drainRatio - 0.05) * 2)
  const rttPenalty = delayMode === 'tc' ? Math.max(0, rtt - rttMs * 1.5) * 0.02 : 0

  return result.mibPerSecond - discardPenalty - drainPenalty - rttPenalty
}

function summarizeRun(result, candidate) {
  const selected = result.stats?.selectedCandidatePair ?? {}
  return {
    ...result,
    aggregateHighWaterBytes: candidate.aggregateHighWaterBytes,
    bdpRatio: candidate.bdpRatio,
    discardBytes: numberAt(selected, 'bytesDiscardedOnSend'),
    discardPackets: numberAt(selected, 'packetsDiscardedOnSend'),
    key: keyOf(candidate),
    params: candidate,
    score: scoreResult(result),
  }
}

async function readJsonl(filePath) {
  try {
    const content = await readFile(filePath, 'utf8')
    return content
      .trim()
      .split('\n')
      .filter(Boolean)
      .map((line) => JSON.parse(line))
  } catch {
    return []
  }
}

async function runCandidate(candidate, runIndex) {
  const experiment = `${String(runIndex).padStart(2, '0')}_${candidateName(candidate)}`
  const env = {
    ...process.env,
    DOCKER_RTC_BASELINE_BENCH: '1',
    DOCKER_WEBRTC_NETWORK_MODE: networkMode,
    DOCKER_WEBRTC_SHAPE: delayMode === 'tc' ? '1' : '0',
    DOCKER_WEBRTC_RTT_MS: String(rttMs),
    DOCKER_RTC_BASELINE_BYTES: String(transferBytes),
    DOCKER_RTC_BASELINE_DELAY_MODE: delayMode,
    DOCKER_RTC_BASELINE_CHANNELS: String(candidate.channelCount),
    DOCKER_RTC_BASELINE_PEER_CONNECTIONS: String(candidate.peerConnectionCount),
    DOCKER_RTC_BASELINE_CHUNK_BYTES: String(candidate.chunkBytes),
    DOCKER_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES: String(candidate.highWaterBytes),
    DOCKER_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES: String(candidate.lowWaterBytes),
    DOCKER_RTC_BASELINE_ORDERED: candidate.ordered ? '1' : '0',
    DOCKER_RTC_BASELINE_PAYLOAD: candidate.payloadType,
    DOCKER_RTC_BASELINE_PRIORITY: candidate.dataChannelPriority,
    DOCKER_RTC_BASELINE_SDP_BANDWIDTH: candidate.sdpBandwidth,
    DOCKER_RTC_BASELINE_MOCK_AUDIO: candidate.mockAudio ? '1' : '0',
    DOCKER_RTC_BASELINE_MOCK_AUDIO_CONTENT_HINT: candidate.mockAudioContentHint,
    DOCKER_RTC_BASELINE_SDP_STRIP_MEDIA: candidate.sdpStripMedia ? '1' : '0',
    DOCKER_RTC_BASELINE_WARMUP_PACKETS: String(candidate.warmupPackets),
    DOCKER_RTC_BASELINE_WARMUP_BYTES: '1200',
    DOCKER_RTC_BASELINE_PROFILE: '0',
    DOCKER_RTC_BASELINE_STATS: '1',
    DOCKER_RTC_BASELINE_JSONL: tmpResultsPath,
    DOCKER_RTC_BASELINE_EXPERIMENT: experiment,
    PION_RTC_BASELINE_BENCH: peerImplementation === 'pion-pion' ? '1' : '0',
    PION_RTC_BASELINE_BYTES: String(transferBytes),
    PION_RTC_BASELINE_DELAY_MODE: delayMode,
    PION_RTC_BASELINE_CHANNELS: String(candidate.channelCount),
    PION_RTC_BASELINE_PEER_CONNECTIONS: String(candidate.peerConnectionCount),
    PION_RTC_BASELINE_CHUNK_BYTES: String(candidate.chunkBytes),
    PION_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES: String(candidate.highWaterBytes),
    PION_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES: String(candidate.lowWaterBytes),
    PION_RTC_BASELINE_ORDERED: candidate.ordered ? '1' : '0',
    PION_RTC_BASELINE_PAYLOAD: candidate.payloadType,
    PION_RTC_BASELINE_PRIORITY: candidate.dataChannelPriority,
    PION_RTC_BASELINE_WARMUP_PACKETS: String(candidate.warmupPackets),
    PION_RTC_BASELINE_WARMUP_BYTES: '1200',
    PION_RTC_BASELINE_JSONL: tmpResultsPath,
    PION_RTC_BASELINE_EXPERIMENT: experiment,
    PION_WEBRTC_NETWORK_MODE: networkMode,
    PION_WEBRTC_RTT_MS: String(rttMs),
    PION_WEBRTC_SHAPE: delayMode === 'tc' ? '1' : '0',
    MIXED_RTC_BASELINE_BENCH:
      peerImplementation === 'chrome-pion' || peerImplementation === 'pion-chrome' ? '1' : '0',
    MIXED_RTC_BASELINE_BYTES: String(transferBytes),
    MIXED_RTC_BASELINE_DELAY_MODE: delayMode,
    MIXED_RTC_BASELINE_CHANNELS: String(candidate.channelCount),
    MIXED_RTC_BASELINE_PEER_CONNECTIONS: String(candidate.peerConnectionCount),
    MIXED_RTC_BASELINE_CHUNK_BYTES: String(candidate.chunkBytes),
    MIXED_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES: String(candidate.highWaterBytes),
    MIXED_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES: String(candidate.lowWaterBytes),
    MIXED_RTC_BASELINE_ORDERED: candidate.ordered ? '1' : '0',
    MIXED_RTC_BASELINE_PAYLOAD: candidate.payloadType,
    MIXED_RTC_BASELINE_PRIORITY: candidate.dataChannelPriority,
    MIXED_RTC_BASELINE_WARMUP_PACKETS: String(candidate.warmupPackets),
    MIXED_RTC_BASELINE_WARMUP_BYTES: '1200',
    MIXED_RTC_BASELINE_JSONL: tmpResultsPath,
    MIXED_RTC_BASELINE_EXPERIMENT: experiment,
    MIXED_RTC_PEER_IMPLEMENTATION: peerImplementation,
    MIXED_WEBRTC_NETWORK_MODE: networkMode,
    MIXED_WEBRTC_RTT_MS: String(rttMs),
    MIXED_WEBRTC_SHAPE: delayMode === 'tc' ? '1' : '0',
    DCSCTP_RTC_BASELINE_BENCH: peerImplementation === 'dcsctp-dcsctp' ? '1' : '0',
    DCSCTP_RTC_BASELINE_BYTES: String(transferBytes),
    DCSCTP_RTC_BASELINE_DELAY_MODE: delayMode,
    DCSCTP_RTC_BASELINE_CHANNELS: String(candidate.channelCount),
    DCSCTP_RTC_BASELINE_CHUNK_BYTES: String(candidate.chunkBytes),
    DCSCTP_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES: String(candidate.highWaterBytes),
    DCSCTP_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES: String(candidate.lowWaterBytes),
    DCSCTP_RTC_BASELINE_ORDERED: candidate.ordered ? '1' : '0',
    DCSCTP_RTC_BASELINE_WARMUP_PACKETS: String(candidate.warmupPackets),
    DCSCTP_RTC_BASELINE_WARMUP_BYTES: '1200',
    DCSCTP_RTC_BASELINE_JSONL: tmpResultsPath,
    DCSCTP_RTC_BASELINE_EXPERIMENT: experiment,
    DCSCTP_RTC_PEER_IMPLEMENTATION: peerImplementation,
    DCSCTP_WEBRTC_NETWORK_MODE: networkMode,
    DCSCTP_WEBRTC_RTT_MS: String(rttMs),
    DCSCTP_WEBRTC_SHAPE: delayMode === 'tc' ? '1' : '0',
    IROH_RTC_BASELINE_BENCH: peerImplementation === 'iroh-iroh' ? '1' : '0',
    IROH_RTC_BASELINE_BYTES: String(transferBytes),
    IROH_RTC_BASELINE_DELAY_MODE: delayMode,
    IROH_RTC_BASELINE_STREAMS: String(candidate.channelCount),
    IROH_RTC_BASELINE_CHUNK_BYTES: String(candidate.chunkBytes),
    IROH_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES: String(candidate.highWaterBytes),
    IROH_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES: String(candidate.lowWaterBytes),
    IROH_RTC_BASELINE_WARMUP_PACKETS: String(candidate.warmupPackets),
    IROH_RTC_BASELINE_WARMUP_BYTES: '1200',
    IROH_RTC_BASELINE_JSONL: tmpResultsPath,
    IROH_RTC_BASELINE_EXPERIMENT: experiment,
    IROH_RTC_PEER_IMPLEMENTATION: peerImplementation,
    IROH_WEBRTC_NETWORK_MODE: networkMode,
    IROH_WEBRTC_RTT_MS: String(rttMs),
    IROH_WEBRTC_SHAPE: delayMode === 'tc' ? '1' : '0',
    WEBRTC_LAB_MODE: labMode,
  }
  if (candidate.maxRetransmits === undefined) {
    delete env.DOCKER_RTC_BASELINE_MAX_RETRANSMITS
    delete env.PION_RTC_BASELINE_MAX_RETRANSMITS
    delete env.MIXED_RTC_BASELINE_MAX_RETRANSMITS
  } else {
    env.DOCKER_RTC_BASELINE_MAX_RETRANSMITS = String(candidate.maxRetransmits)
    env.PION_RTC_BASELINE_MAX_RETRANSMITS = String(candidate.maxRetransmits)
    env.MIXED_RTC_BASELINE_MAX_RETRANSMITS = String(candidate.maxRetransmits)
  }

  const startedAt = Date.now()
  try {
    await execFileAsync(
      'pnpm',
      [
        'exec',
        'playwright',
        'test',
        '--config',
        'playwright.raw.config.ts',
        spec,
        '--reporter=line',
      ],
      {
        env,
        maxBuffer: 20 * mib,
        timeout: timeoutMs,
      },
    )
    const rows = await readJsonl(tmpResultsPath)
    const result = rows.findLast((row) => row.experiment === experiment)
    if (!result) throw new Error(`No JSONL result for ${experiment}`)
    return summarizeRun(
      {
        ...result,
        durationMs: Date.now() - startedAt,
        failed: false,
      },
      candidate,
    )
  } catch (error) {
    return summarizeRun(
      {
        durationMs: Date.now() - startedAt,
        error: error instanceof Error ? error.message : String(error),
        experiment,
        failed: true,
      },
      candidate,
    )
  }
}

function aggregate(results) {
  const byKey = new Map()
  for (const result of results.filter((row) => !row.failed)) {
    const group = byKey.get(result.key) ?? []
    group.push(result)
    byKey.set(result.key, group)
  }
  return [...byKey.entries()]
    .map(([key, rows]) => {
      const speeds = rows.map((row) => row.mibPerSecond)
      const scores = rows.map((row) => row.score)
      return {
        avgMiBps: speeds.reduce((sum, value) => sum + value, 0) / speeds.length,
        avgScore: scores.reduce((sum, value) => sum + value, 0) / scores.length,
        bestMiBps: Math.max(...speeds),
        bestScore: Math.max(...scores),
        key,
        params: rows[0].params,
        runs: rows.length,
        rows,
      }
    })
    .sort((a, b) => b.avgScore - a.avgScore)
}

function enqueue(queue, queuedKeys, indexes) {
  const candidate = candidateFromIndexes(indexes)
  if (!isValidCandidate(candidate)) return
  const key = keyOf(candidate)
  if (queuedKeys.has(key)) return
  queuedKeys.add(key)
  queue.push(indexes)
}

async function main() {
  await mkdir(outputDir, { recursive: true })
  await writeFile(tmpResultsPath, '')
  await writeFile(durableResultsPath, '')
  console.log(
    `${isIrohPeer ? 'Iroh QUIC' : 'WebRTC'} BDP parameter search: delay=${delayMode} lab=${labMode} rtt=${rttMs}ms ` +
      `peers=${peerImplementation} target=${targetMiBps} MiB/s targetBdp=${targetBdpBytes}B`,
  )

  const queue = []
  const queuedKeys = new Set()
  const seenKeys = new Set()
  for (const seed of seedIndexes()) enqueue(queue, queuedKeys, seed)

  const results = []
  let runIndex = 1

  while (queue.length > 0 && runIndex <= maxRuns) {
    const indexes = queue.shift()
    const candidate = candidateFromIndexes(indexes)
    if (!isValidCandidate(candidate)) continue
    const key = keyOf(candidate)
    if (seenKeys.has(key)) continue
    seenKeys.add(key)

    for (let repeat = 0; repeat < repeats && runIndex <= maxRuns; repeat += 1) {
      console.log(
        `RUN ${runIndex}/${maxRuns} ${candidateName(candidate)} ` +
          `delay=${delayMode} lab=${labMode} agg=${candidate.aggregateHighWaterBytes}B ` +
          `bdpRatio=${candidate.bdpRatio?.toFixed(2) ?? 'n/a'}`,
      )
      const result = await runCandidate(candidate, runIndex)
      results.push(result)
      await mkdir(outputDir, { recursive: true })
      await appendFile(durableResultsPath, `${JSON.stringify(result)}\n`)
      if (result.failed) {
        console.log(`FAIL ${candidateName(candidate)} ${result.error}`)
      } else {
        console.log(
          `OK ${candidateName(candidate)} ` +
            `${result.mibPerSecond} MiB/s score=${result.score.toFixed(2)} ` +
            `discard=${result.discardBytes}B/${result.discardPackets}pkts`,
        )
      }
      runIndex += 1
    }

    const top = aggregate(results).slice(0, beamWidth)
    for (const row of top) {
      for (const neighbor of neighborIndexes(row.params.indexes)) {
        if (!seenKeys.has(keyOf(candidateFromIndexes(neighbor)))) {
          enqueue(queue, queuedKeys, neighbor)
        }
      }
    }
  }

  const rankings = aggregate(results)
  const summary = {
    axes,
    best: rankings[0] ?? null,
    description: isIrohPeer
      ? 'Iroh QUIC parameter search over stream count, chunk size, and app-level send watermarks.'
      : 'WebRTC BDP parameter search over data-channel parallelism, chunk size, and bufferedAmount thresholds.',
    failed: results.filter((row) => row.failed),
    labMode,
    maxRuns,
    networkMode,
    delayMode,
    peerImplementation,
    repeats,
    resultsPath,
    rttMs,
    scoring: {
      discardBytes: 'penalized from selectedCandidatePair.bytesDiscardedOnSend',
      discardPackets: 'penalized from selectedCandidatePair.packetsDiscardedOnSend',
      drain: 'penalizes drain time above 5% of elapsed time',
      throughput: 'base score is MiB/s',
    },
    summaryPath,
    targetBdpBytes,
    targetMiBps,
    top: rankings.slice(0, 10),
    transferBytes,
  }
  await mkdir(outputDir, { recursive: true })
  await writeFile(resultsPath, results.map((result) => JSON.stringify(result)).join('\n') + '\n')
  await writeFile(summaryPath, `${JSON.stringify(summary, null, 2)}\n`)

  const displayRows = summary.top.map((row) => {
    const common = {
      avgMiBps: Number(row.avgMiBps.toFixed(2)),
      avgScore: Number(row.avgScore.toFixed(2)),
      bdpRatio: Number(row.params.bdpRatio?.toFixed(2) ?? 0),
      bestMiBps: Number(row.bestMiBps.toFixed(2)),
      aggregateHighWaterMiB: Number((row.params.aggregateHighWaterBytes / mib).toFixed(2)),
      chunkBytes: row.params.chunkBytes,
      delayMode,
      peerImplementation,
      highWaterBytes: row.params.highWaterBytes,
      lowWaterBytes: row.params.lowWaterBytes,
      runs: row.runs,
    }
    if (isIrohPeer) {
      return {
        ...common,
        quicStreams: row.params.channelCount,
      }
    }
    return {
      ...common,
      channels: row.params.channelCount,
      dataChannelPriority: row.params.dataChannelPriority,
      mockAudio: row.params.mockAudio,
      ordered: row.params.ordered,
      payloadType: row.params.payloadType,
      peerConnections: row.params.peerConnectionCount,
      reliability: row.params.reliability,
      sdpBandwidth: row.params.sdpBandwidth,
      sdpStripMedia: row.params.sdpStripMedia,
      warmupPackets: row.params.warmupPackets,
    }
  })
  console.table(displayRows)
  console.log(`results: ${resultsPath}`)
  console.log(`summary: ${summaryPath}`)
}

main().catch((error) => {
  console.error(error)
  process.exitCode = 1
})
