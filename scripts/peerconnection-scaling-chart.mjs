import { execFile } from 'node:child_process'
import { appendFile, mkdir, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { promisify } from 'node:util'

const execFileAsync = promisify(execFile)
const kib = 1024
const mib = 1024 * 1024
const timestamp = new Date().toISOString().replace(/[:.]/g, '-')

const outputDir =
  process.env.WEBRTC_PC_SCALE_OUTPUT_DIR ?? path.join('test-results', 'pc-scaling')
const rawJsonlPath =
  process.env.WEBRTC_PC_SCALE_JSONL ?? path.join(outputDir, `raw-${timestamp}.jsonl`)
const summaryPath =
  process.env.WEBRTC_PC_SCALE_SUMMARY ?? path.join(outputDir, `summary-${timestamp}.json`)
const chartPath =
  process.env.WEBRTC_PC_SCALE_SVG ?? path.join(outputDir, `peerconnection-scaling-${timestamp}.svg`)
const progressJsonlPath = path.join(tmpdir(), `webrtc-pc-scaling-${process.pid}.jsonl`)

const counts = envList('WEBRTC_PC_SCALE_COUNTS', [4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 48, 56, 64])
const repeats = envNumber('WEBRTC_PC_SCALE_REPEATS', 3)
const transferBytes = envNumber('WEBRTC_PC_SCALE_BYTES', 64 * mib)
const timeoutMs = envNumber('WEBRTC_PC_SCALE_TIMEOUT_MS', 20 * 60_000)
const rttMs = envNumber('WEBRTC_PC_SCALE_RTT_MS', 40)
const chunkBytes = envNumber('WEBRTC_PC_SCALE_CHUNK_BYTES', 32 * kib)
const highWaterBytes = envNumber('WEBRTC_PC_SCALE_HIGH_WATER_BYTES', 256 * kib)
const lowWaterBytes = envNumber('WEBRTC_PC_SCALE_LOW_WATER_BYTES', 128 * kib)
const ordered = envBoolean('WEBRTC_PC_SCALE_ORDERED', false)
const bandwidth = process.env.WEBRTC_PC_SCALE_BANDWIDTH ?? 'none'
const peerImplementation = process.env.WEBRTC_PC_SCALE_PEER_IMPLEMENTATION ?? 'chrome-chrome'
const openChart = envBoolean('WEBRTC_PC_SCALE_OPEN', !envBoolean('CI', false))

if (peerImplementation !== 'chrome-chrome') {
  throw new Error('WEBRTC_PC_SCALE_PEER_IMPLEMENTATION currently supports only chrome-chrome')
}

function envNumber(name, fallback) {
  const raw = process.env[name]
  if (raw === undefined || raw.trim() === '') return fallback
  const value = Number(raw)
  return Number.isFinite(value) ? value : fallback
}

function envList(name, fallback) {
  const raw = process.env[name]
  if (!raw) return fallback
  const values = raw
    .split(',')
    .map((part) => Number(part.trim()))
    .filter((value) => Number.isFinite(value) && value > 0)
  return values.length > 0 ? values : fallback
}

function envBoolean(name, fallback) {
  const raw = process.env[name]
  if (raw === undefined || raw.trim() === '') return fallback
  return raw !== '0' && raw.toLowerCase() !== 'false'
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

async function runCount({ count, repeat }) {
  const experiment = `pc-scale_${String(count).padStart(3, '0')}pc_r${repeat}`
  const baselineJsonlPath = path.join(
    tmpdir(),
    `webrtc-pc-scale-${process.pid}-${count}-${repeat}.jsonl`,
  )
  const env = {
    ...process.env,
    DOCKER_RTC_BASELINE_BENCH: '1',
    DOCKER_RTC_BASELINE_BYTES: String(transferBytes),
    DOCKER_RTC_BASELINE_CHANNELS: String(count),
    DOCKER_RTC_BASELINE_CHUNK_BYTES: String(chunkBytes),
    DOCKER_RTC_BASELINE_DELAY_MODE: 'tc',
    DOCKER_RTC_BASELINE_EXPERIMENT: experiment,
    DOCKER_RTC_BASELINE_JSONL: baselineJsonlPath,
    DOCKER_RTC_BASELINE_MOCK_AUDIO: '0',
    DOCKER_RTC_BASELINE_ORDERED: ordered ? '1' : '0',
    DOCKER_RTC_BASELINE_PAYLOAD: 'arraybuffer',
    DOCKER_RTC_BASELINE_PEER_CONNECTIONS: String(count),
    DOCKER_RTC_BASELINE_PRIORITY: 'default',
    DOCKER_RTC_BASELINE_PROFILE: '0',
    DOCKER_RTC_BASELINE_SDP_BANDWIDTH: 'none',
    DOCKER_RTC_BASELINE_SDP_STRIP_MEDIA: '0',
    DOCKER_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES: String(highWaterBytes),
    DOCKER_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES: String(lowWaterBytes),
    DOCKER_RTC_BASELINE_STATS: '1',
    DOCKER_RTC_BASELINE_STATS_TRACE: '0',
    DOCKER_RTC_BASELINE_WARMUP_PACKETS: '0',
    DOCKER_WEBRTC_BANDWIDTH: bandwidth,
    DOCKER_WEBRTC_NETWORK_MODE: 'isolated',
    DOCKER_WEBRTC_RTT_MS: String(rttMs),
    DOCKER_WEBRTC_SHAPE: '1',
    WEBRTC_LAB_MODE: 'docker',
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
        'tests/docker-rtcdatachannel-baseline.spec.ts',
        '--reporter=line',
      ],
      {
        env,
        maxBuffer: 20 * mib,
        timeout: timeoutMs,
      },
    )
    const rows = await readJsonl(baselineJsonlPath)
    const result = rows.findLast((row) => row.experiment === experiment)
    if (!result) throw new Error(`No JSONL result for ${experiment}`)
    const enriched = {
      ...result,
      count,
      durationMs: Date.now() - startedAt,
      failed: false,
      repeat,
    }
    await appendFile(progressJsonlPath, `${JSON.stringify(enriched)}\n`)
    return enriched
  } catch (error) {
    const failed = {
      count,
      durationMs: Date.now() - startedAt,
      error: error instanceof Error ? error.message : String(error),
      experiment,
      failed: true,
      repeat,
    }
    await appendFile(progressJsonlPath, `${JSON.stringify(failed)}\n`)
    return failed
  }
}

function aggregate(results) {
  return counts.map((count) => {
    const rows = results.filter((row) => row.count === count && !row.failed)
    if (rows.length === 0) {
      return emptyPoint(count)
    }
    const speeds = rows.map((row) => row.mibPerSecond)
    const scores = rows.map((row) => scoreResult(row))
    const discardBytes = rows.map((row) => numberAt(row, 'discardBytes')).filter(Number.isFinite)
    const discardPackets = rows.map((row) => numberAt(row, 'discardPackets')).filter(Number.isFinite)
    return {
      count,
      runs: rows.length,
      avgDiscardBytes: averageOrNull(discardBytes),
      avgDiscardPackets: averageOrNull(discardPackets),
      avgMiBps: averageOrNull(speeds),
      avgScore: averageOrNull(scores),
      bestMiBps: round2(Math.max(...speeds)),
      medianMiBps: medianOrNull(speeds),
      minMiBps: round2(Math.min(...speeds)),
    }
  })
}

function emptyPoint(count) {
  return {
    count,
    runs: 0,
    avgDiscardBytes: null,
    avgDiscardPackets: null,
    avgMiBps: null,
    avgScore: null,
    bestMiBps: null,
    medianMiBps: null,
    minMiBps: null,
  }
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
  const drainRatio = numberAt(result, 'senderDrainWaitMs') / Math.max(1, numberAt(result, 'elapsedMs'))
  const discardPenalty =
    result.mibPerSecond * Math.min(0.8, discardByteRatio * 12 + discardPacketRatio * 4)
  const drainPenalty = result.mibPerSecond * Math.min(0.4, Math.max(0, drainRatio - 0.05) * 2)
  return round2(result.mibPerSecond - discardPenalty - drainPenalty)
}

function numberAt(object, key) {
  const value = object?.[key]
  return typeof value === 'number' && Number.isFinite(value) ? value : 0
}

function averageOrNull(values) {
  if (values.length === 0) return null
  return round2(values.reduce((sum, value) => sum + value, 0) / values.length)
}

function medianOrNull(values) {
  if (values.length === 0) return null
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  if (sorted.length % 2 === 1) return round2(sorted[middle])
  return round2((sorted[middle - 1] + sorted[middle]) / 2)
}

function round2(value) {
  return Number(value.toFixed(2))
}

function svgChart(points) {
  const width = 980
  const height = 560
  const margin = { bottom: 74, left: 84, right: 38, top: 96 }
  const plotWidth = width - margin.left - margin.right
  const plotHeight = height - margin.top - margin.bottom
  const valid = points.filter((point) => point.medianMiBps !== null)
  const maxCount = Math.max(...counts, 1)
  const maxSpeed = Math.max(...valid.map((point) => point.bestMiBps ?? 0), 1)
  const yMax = Math.ceil((maxSpeed * 1.12) / 10) * 10 || 10
  const x = (count) => margin.left + (count / maxCount) * plotWidth
  const y = (speed) => margin.top + plotHeight - (speed / yMax) * plotHeight
  const lineFor = (key) =>
    points
      .filter((point) => point[key] !== null)
      .map((point, index) => `${index === 0 ? 'M' : 'L'} ${x(point.count)} ${y(point[key])}`)
      .join(' ')
  const medianLine = lineFor('medianMiBps')
  const scoreLine = lineFor('avgScore')
  const bestLine = lineFor('bestMiBps')

  const dots = points
    .filter((point) => point.medianMiBps !== null)
    .map(
      (point) =>
        `<circle cx="${x(point.count)}" cy="${y(point.medianMiBps)}" r="4.5" fill="#1f77b4"><title>${point.count} PeerConnections: ${point.medianMiBps} MiB/s median, ${point.bestMiBps} MiB/s best</title></circle>`,
    )
    .join('\n')

  const xTicks = counts
    .map(
      (count) => `
<line x1="${x(count)}" y1="${margin.top}" x2="${x(count)}" y2="${margin.top + plotHeight}" stroke="#e6e8eb" />
<text x="${x(count)}" y="${margin.top + plotHeight + 28}" text-anchor="middle">${count}</text>`,
    )
    .join('\n')
  const yTickCount = 5
  const yTicks = Array.from({ length: yTickCount + 1 }, (_, index) => (yMax / yTickCount) * index)
    .map(
      (speed) => `
<line x1="${margin.left}" y1="${y(speed)}" x2="${margin.left + plotWidth}" y2="${y(speed)}" stroke="#e6e8eb" />
<text x="${margin.left - 12}" y="${y(speed) + 5}" text-anchor="end">${round2(speed)}</text>`,
    )
    .join('\n')

  return `<?xml version="1.0" encoding="UTF-8"?>
<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-labelledby="title desc">
<title id="title">Chrome RTCDataChannel throughput by PeerConnection count</title>
<desc id="desc">Throughput as one-channel-per-PeerConnection count scales under Docker tc delay.</desc>
<rect width="100%" height="100%" fill="#ffffff" />
<style>
text { font-family: Arial, sans-serif; fill: #20242a; font-size: 14px; }
.axis { stroke: #20242a; stroke-width: 1.5; }
.label { font-size: 16px; font-weight: 700; }
.title { font-size: 20px; font-weight: 700; }
.note { fill: #4d5663; }
</style>
<text x="${margin.left}" y="32" class="title">Chrome DataChannel Scaling At ${rttMs}ms RTT</text>
<text x="${margin.left}" y="56" class="note">One unordered reliable channel per PeerConnection, ${chunkBytes}B chunks, ${Math.round(highWaterBytes / kib)} KiB high water.</text>
<line x1="${margin.left}" y1="78" x2="${margin.left + 34}" y2="78" stroke="#1f77b4" stroke-width="3" />
<text x="${margin.left + 44}" y="83">median MiB/s</text>
<line x1="${margin.left + 190}" y1="78" x2="${margin.left + 224}" y2="78" stroke="#7f7f7f" stroke-width="2" stroke-dasharray="6 5" />
<text x="${margin.left + 234}" y="83">best MiB/s</text>
<line x1="${margin.left + 360}" y1="78" x2="${margin.left + 394}" y2="78" stroke="#d62728" stroke-width="2" stroke-dasharray="3 5" />
<text x="${margin.left + 404}" y="83">avg score with discard/drain penalty</text>
${xTicks}
${yTicks}
<line class="axis" x1="${margin.left}" y1="${margin.top + plotHeight}" x2="${margin.left + plotWidth}" y2="${margin.top + plotHeight}" />
<line class="axis" x1="${margin.left}" y1="${margin.top}" x2="${margin.left}" y2="${margin.top + plotHeight}" />
<path d="${bestLine}" fill="none" stroke="#7f7f7f" stroke-width="2" stroke-dasharray="6 5" />
<path d="${scoreLine}" fill="none" stroke="#d62728" stroke-width="2" stroke-dasharray="3 5" />
<path d="${medianLine}" fill="none" stroke="#1f77b4" stroke-width="3" />
${dots}
<text x="${margin.left + plotWidth / 2}" y="${height - 18}" text-anchor="middle" class="label">PeerConnections and channels</text>
<text x="22" y="${margin.top + plotHeight / 2}" text-anchor="middle" transform="rotate(-90 22 ${margin.top + plotHeight / 2})" class="label">Payload throughput (MiB/s)</text>
</svg>
`
}

async function showChart(filePath) {
  if (!openChart) return false
  const chartUrl = pathToFileURL(path.resolve(filePath)).href
  const commands =
    process.platform === 'darwin'
      ? [
          { command: 'open', args: ['-b', 'com.google.Chrome', chartUrl] },
          { command: 'open', args: ['-b', 'com.apple.Safari', chartUrl] },
        ]
      : process.platform === 'win32'
        ? [{ command: 'cmd', args: ['/c', 'start', '', chartUrl] }]
        : [
            { command: 'google-chrome', args: [chartUrl] },
            { command: 'chromium', args: [chartUrl] },
            { command: 'firefox', args: [chartUrl] },
          ]
  for (const { args, command } of commands) {
    try {
      await execFileAsync(command, args)
      return true
    } catch {}
  }
  return false
}

async function main() {
  await writeFile(progressJsonlPath, '')
  const results = []
  for (const count of counts) {
    for (let repeat = 1; repeat <= repeats; repeat += 1) {
      console.log(`RUN pc=${count} repeat=${repeat}/${repeats}`)
      const result = await runCount({ count, repeat })
      results.push(result)
      if (result.failed) {
        console.log(`FAIL pc=${count} ${result.error}`)
      } else {
        console.log(`OK pc=${count} ${result.mibPerSecond} MiB/s`)
      }
    }
  }

  const points = aggregate(results)
  const summary = {
    bandwidth,
    chartPath,
    chunkBytes,
    counts,
    highWaterBytes,
    lowWaterBytes,
    ordered,
    peerImplementation,
    points,
    progressJsonlPath,
    rawJsonlPath,
    repeats,
    rttMs,
    summaryPath,
    transferBytes,
  }
  await mkdir(outputDir, { recursive: true })
  await writeFile(rawJsonlPath, results.map((result) => JSON.stringify(result)).join('\n') + '\n')
  await writeFile(summaryPath, `${JSON.stringify(summary, null, 2)}\n`)
  await writeFile(chartPath, svgChart(points))

  console.table(
    points.map((point) => ({
      peerConnections: point.count,
      avgMiBps: point.avgMiBps,
      medianMiBps: point.medianMiBps,
      bestMiBps: point.bestMiBps,
      avgScore: point.avgScore,
      avgDiscardMiB:
        point.avgDiscardBytes === null ? null : round2(point.avgDiscardBytes / mib),
      runs: point.runs,
    })),
  )
  console.log(`raw: ${rawJsonlPath}`)
  console.log(`summary: ${summaryPath}`)
  console.log(`chart: ${chartPath}`)
  if (await showChart(chartPath)) {
    console.log('opened chart in a browser')
  }
}

main().catch((error) => {
  console.error(error)
  process.exitCode = 1
})
