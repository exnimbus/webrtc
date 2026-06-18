import { execFile } from 'node:child_process'
import { appendFile, mkdir, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { promisify } from 'node:util'

const execFileAsync = promisify(execFile)
const mib = 1024 * 1024
const timestamp = new Date().toISOString().replace(/[:.]/g, '-')

const outputDir =
  process.env.WEBRTC_RTT_CHART_OUTPUT_DIR ?? path.join('test-results', 'rtt-chart')
const rawJsonlPath =
  process.env.WEBRTC_RTT_CHART_JSONL ?? path.join(outputDir, `raw-${timestamp}.jsonl`)
const summaryPath =
  process.env.WEBRTC_RTT_CHART_SUMMARY ?? path.join(outputDir, `summary-${timestamp}.json`)
const chartPath =
  process.env.WEBRTC_RTT_CHART_SVG ?? path.join(outputDir, `speed-vs-rtt-${timestamp}.svg`)

const rtts = envList('WEBRTC_RTT_CHART_RTTS_MS', [0, 10, 20, 30, 40])
const repeats = envNumber('WEBRTC_RTT_CHART_REPEATS', 1)
const transferBytes = envNumber('WEBRTC_RTT_CHART_BYTES', 64 * mib)
const timeoutMs = envNumber('WEBRTC_RTT_CHART_TIMEOUT_MS', 20 * 60_000)
const bandwidth = process.env.WEBRTC_RTT_CHART_BANDWIDTH ?? 'none'
const openChart = envBoolean('WEBRTC_RTT_CHART_OPEN', !envBoolean('CI', false))
const progressJsonlPath = path.join(tmpdir(), `webrtc-rtt-chart-progress-${process.pid}.jsonl`)
const chartModes = envStrings('WEBRTC_RTT_CHART_MODES', [
  'docker',
  'pion-docker',
  'chrome-pion-docker',
  'pion-chrome-docker',
  'dcsctp-docker',
  'iroh-docker',
])
const modeConfig = {
  docker: {
    baselineDelayMode: 'tc',
    chartMode: 'docker',
    peerImplementation: 'chrome-chrome',
    labMode: 'docker',
    shape: '1',
    spec: 'tests/docker-rtcdatachannel-baseline.spec.ts',
  },
  'pion-docker': {
    baselineDelayMode: 'tc',
    chartMode: 'pion-docker',
    peerImplementation: 'pion-pion',
    labMode: 'docker',
    networkMode: 'isolated',
    shape: '1',
    spec: 'tests/pion-rtcdatachannel-baseline.spec.ts',
  },
  'chrome-pion-docker': {
    baselineDelayMode: 'tc',
    chartMode: 'chrome-pion-docker',
    peerImplementation: 'chrome-pion',
    labMode: 'docker',
    networkMode: 'isolated',
    shape: '1',
    spec: 'tests/mixed-rtcdatachannel-baseline.spec.ts',
  },
  'pion-chrome-docker': {
    baselineDelayMode: 'tc',
    chartMode: 'pion-chrome-docker',
    peerImplementation: 'pion-chrome',
    labMode: 'docker',
    networkMode: 'isolated',
    shape: '1',
    spec: 'tests/mixed-rtcdatachannel-baseline.spec.ts',
  },
  'dcsctp-docker': {
    baselineDelayMode: 'tc',
    chartMode: 'dcsctp-docker',
    peerImplementation: 'dcsctp-dcsctp',
    labMode: 'docker',
    networkMode: 'isolated',
    shape: '1',
    spec: 'tests/dcsctp-rtcdatachannel-baseline.spec.ts',
  },
  'iroh-docker': {
    baselineDelayMode: 'tc',
    chartMode: 'iroh-docker',
    peerImplementation: 'iroh-iroh',
    labMode: 'docker',
    networkMode: 'isolated',
    shape: '1',
    spec: 'tests/iroh-rtcdatachannel-baseline.spec.ts',
  },
}
const seriesConfig = {
  docker: { color: '#1f77b4', label: 'Docker tc delay' },
  'pion-docker': { color: '#d62728', label: 'Pion Docker tc delay' },
  'chrome-pion-docker': { color: '#ff7f0e', label: 'Chrome -> Pion Docker tc' },
  'pion-chrome-docker': { color: '#17becf', label: 'Pion -> Chrome Docker tc' },
  'dcsctp-docker': { color: '#7f7f7f', label: 'dcSCTP Docker tc delay' },
  'iroh-docker': { color: '#003f5c', label: 'Iroh QUIC Docker tc delay' },
}

for (const mode of chartModes) {
  if (!modeConfig[mode]) throw new Error(`Unsupported WEBRTC_RTT_CHART_MODES entry: ${mode}`)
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
    .filter((value) => Number.isFinite(value) && value >= 0)
  return values.length > 0 ? values : fallback
}

function envStrings(name, fallback) {
  const raw = process.env[name]
  if (!raw) return fallback
  const values = raw
    .split(',')
    .map((part) => part.trim())
    .filter(Boolean)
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

async function runBaseline({ mode, repeat, rttMs }) {
  const config = modeConfig[mode]
  if (!config) throw new Error(`Unsupported WEBRTC_RTT_CHART_MODES entry: ${mode}`)
  const experiment = `rtt-chart_${mode}_${String(rttMs).padStart(2, '0')}ms_r${repeat}`
  const baselineJsonlPath = path.join(
    tmpdir(),
    `webrtc-rtt-chart-${process.pid}-${mode}-${rttMs}-${repeat}.jsonl`,
  )
  const env = {
    ...process.env,
    DOCKER_RTC_BASELINE_BENCH: '1',
    DOCKER_RTC_BASELINE_BYTES: String(transferBytes),
    DOCKER_RTC_BASELINE_DELAY_MODE: config.baselineDelayMode,
    DOCKER_RTC_BASELINE_EXPERIMENT: experiment,
    DOCKER_RTC_BASELINE_JSONL: baselineJsonlPath,
    DOCKER_RTC_BASELINE_PROFILE: '0',
    DOCKER_RTC_BASELINE_STATS: '1',
    DOCKER_RTC_BASELINE_STATS_TRACE: '0',
    DOCKER_RTC_BASELINE_BUFFER_POLL_MS: process.env.WEBRTC_RTT_CHART_BUFFER_POLL_MS ?? '5',
    DOCKER_WEBRTC_BANDWIDTH: bandwidth,
    DOCKER_WEBRTC_NETWORK_MODE: 'isolated',
    DOCKER_WEBRTC_RTT_MS: String(rttMs),
    DOCKER_WEBRTC_SHAPE: config.shape,
    PION_RTC_BASELINE_BENCH: config.peerImplementation === 'pion-pion' ? '1' : '0',
    PION_RTC_BASELINE_BYTES: String(transferBytes),
    PION_RTC_BASELINE_DELAY_MODE: config.baselineDelayMode,
    PION_RTC_BASELINE_EXPERIMENT: experiment,
    PION_RTC_BASELINE_JSONL: baselineJsonlPath,
    PION_RTC_BASELINE_PROFILE: '0',
    PION_RTC_BASELINE_BUFFER_POLL_MS: process.env.WEBRTC_RTT_CHART_BUFFER_POLL_MS ?? '5',
    PION_WEBRTC_BANDWIDTH: bandwidth,
    PION_WEBRTC_NETWORK_MODE: config.networkMode ?? 'isolated',
    PION_WEBRTC_RTT_MS: String(rttMs),
    PION_WEBRTC_SHAPE: config.shape,
    MIXED_RTC_BASELINE_BENCH:
      config.peerImplementation === 'chrome-pion' || config.peerImplementation === 'pion-chrome'
        ? '1'
        : '0',
    MIXED_RTC_BASELINE_BYTES: String(transferBytes),
    MIXED_RTC_BASELINE_DELAY_MODE: config.baselineDelayMode,
    MIXED_RTC_BASELINE_EXPERIMENT: experiment,
    MIXED_RTC_BASELINE_JSONL: baselineJsonlPath,
    MIXED_RTC_BASELINE_BUFFER_POLL_MS: process.env.WEBRTC_RTT_CHART_BUFFER_POLL_MS ?? '5',
    MIXED_RTC_PEER_IMPLEMENTATION: config.peerImplementation,
    MIXED_WEBRTC_BANDWIDTH: bandwidth,
    MIXED_WEBRTC_NETWORK_MODE: config.networkMode ?? 'isolated',
    MIXED_WEBRTC_RTT_MS: String(rttMs),
    MIXED_WEBRTC_SHAPE: config.shape,
    DCSCTP_RTC_BASELINE_BENCH: config.peerImplementation === 'dcsctp-dcsctp' ? '1' : '0',
    DCSCTP_RTC_BASELINE_BYTES: String(transferBytes),
    DCSCTP_RTC_BASELINE_DELAY_MODE: config.baselineDelayMode,
    DCSCTP_RTC_BASELINE_EXPERIMENT: experiment,
    DCSCTP_RTC_BASELINE_JSONL: baselineJsonlPath,
    DCSCTP_RTC_BASELINE_BUFFER_POLL_MS: process.env.WEBRTC_RTT_CHART_BUFFER_POLL_MS ?? '5',
    DCSCTP_RTC_PEER_IMPLEMENTATION: config.peerImplementation,
    DCSCTP_WEBRTC_BANDWIDTH: bandwidth,
    DCSCTP_WEBRTC_NETWORK_MODE: config.networkMode ?? 'isolated',
    DCSCTP_WEBRTC_RTT_MS: String(rttMs),
    DCSCTP_WEBRTC_SHAPE: config.shape,
    IROH_RTC_BASELINE_BENCH: config.peerImplementation === 'iroh-iroh' ? '1' : '0',
    IROH_RTC_BASELINE_BYTES: String(transferBytes),
    IROH_RTC_BASELINE_DELAY_MODE: config.baselineDelayMode,
    IROH_RTC_BASELINE_EXPERIMENT: experiment,
    IROH_RTC_BASELINE_JSONL: baselineJsonlPath,
    IROH_RTC_BASELINE_BUFFER_POLL_MS: process.env.WEBRTC_RTT_CHART_BUFFER_POLL_MS ?? '1',
    IROH_RTC_PEER_IMPLEMENTATION: config.peerImplementation,
    IROH_WEBRTC_BANDWIDTH: bandwidth,
    IROH_WEBRTC_NETWORK_MODE: config.networkMode ?? 'isolated',
    IROH_WEBRTC_RTT_MS: String(rttMs),
    IROH_WEBRTC_SHAPE: config.shape,
    WEBRTC_LAB_MODE: config.labMode,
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
        config.spec,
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
      chartMode: config.chartMode,
      durationMs: Date.now() - startedAt,
      failed: false,
      peerImplementation: config.peerImplementation,
      requestedRttMs: rttMs,
      repeat,
    }
    await appendFile(progressJsonlPath, `${JSON.stringify(enriched)}\n`)
    return enriched
  } catch (error) {
    const failed = {
      chartMode: config.chartMode,
      durationMs: Date.now() - startedAt,
      error: error instanceof Error ? error.message : String(error),
      experiment,
      failed: true,
      peerImplementation: config.peerImplementation,
      requestedRttMs: rttMs,
      repeat,
    }
    await appendFile(progressJsonlPath, `${JSON.stringify(failed)}\n`)
    return failed
  }
}

async function showChart(filePath) {
  if (!openChart) return false

  const chartUrl = pathToFileURL(path.resolve(filePath)).href
  const commands = browserOpenCommands(chartUrl)
  let lastError = null

  for (const { args, command } of commands) {
    try {
      await execFileAsync(command, args)
      return true
    } catch (error) {
      lastError = error
    }
  }

  console.warn(
    `Could not open chart in a browser: ${
      lastError instanceof Error ? lastError.message : String(lastError)
    }`,
  )
  return false
}

function browserOpenCommands(chartUrl) {
  const configuredBrowser = process.env.WEBRTC_RTT_CHART_BROWSER?.trim()
  if (configuredBrowser) {
    if (process.platform === 'darwin') {
      return [{ command: 'open', args: ['-a', configuredBrowser, chartUrl] }]
    }
    if (process.platform === 'win32') {
      return [{ command: 'cmd', args: ['/c', 'start', '', configuredBrowser, chartUrl] }]
    }
    return [{ command: configuredBrowser, args: [chartUrl] }]
  }

  if (process.platform === 'darwin') {
    return [
      { command: 'open', args: ['-b', 'com.google.Chrome', chartUrl] },
      { command: 'open', args: ['-b', 'com.microsoft.edgemac', chartUrl] },
      { command: 'open', args: ['-b', 'org.mozilla.firefox', chartUrl] },
      { command: 'open', args: ['-b', 'com.apple.Safari', chartUrl] },
    ]
  }
  if (process.platform === 'win32') {
    return [
      { command: 'cmd', args: ['/c', 'start', '', 'chrome', chartUrl] },
      { command: 'cmd', args: ['/c', 'start', '', 'msedge', chartUrl] },
      { command: 'cmd', args: ['/c', 'start', '', 'firefox', chartUrl] },
      { command: 'cmd', args: ['/c', 'start', '', chartUrl] },
    ]
  }
  return [
    { command: 'google-chrome', args: [chartUrl] },
    { command: 'google-chrome-stable', args: [chartUrl] },
    { command: 'brave-browser', args: [chartUrl] },
    { command: 'chromium', args: [chartUrl] },
    { command: 'chromium-browser', args: [chartUrl] },
    { command: 'microsoft-edge', args: [chartUrl] },
    { command: 'firefox', args: [chartUrl] },
  ]
}

function aggregate(results) {
  const points = []
  for (const rttMs of rtts) {
    for (const chartMode of chartModes.map((mode) => modeConfig[mode]?.chartMode ?? mode)) {
      const rows = results.filter(
        (row) => row.chartMode === chartMode && row.requestedRttMs === rttMs && !row.failed,
      )
      if (rows.length === 0) {
        points.push({
          chartMode,
          rttMs,
          runs: 0,
          avgMiBps: null,
          maxMiBps: null,
          medianMiBps: null,
          minMiBps: null,
        })
        continue
      }
      const speeds = rows.map((row) => row.mibPerSecond)
      const rtcRtts = rows
        .map((row) => row.rtcRttMs)
        .filter((value) => typeof value === 'number' && Number.isFinite(value))
      const elapsedMs = rows
        .map((row) => row.elapsedMs)
        .filter((value) => typeof value === 'number' && Number.isFinite(value))
      const senderWaitMs = rows
        .map((row) => row.senderWaitMs)
        .filter((value) => typeof value === 'number' && Number.isFinite(value))
      const senderElapsedMs = rows
        .map((row) => row.senderElapsedMs)
        .filter((value) => typeof value === 'number' && Number.isFinite(value))
      const receiverElapsedMs = rows
        .map((row) => row.receiverElapsedMs)
        .filter((value) => typeof value === 'number' && Number.isFinite(value))
      const packetDelayPackets = rows
        .map((row) => parsePacketDelayPackets(row.packetDelayStatus))
        .filter((value) => typeof value === 'number' && Number.isFinite(value))
      points.push({
        chartMode,
        rttMs,
        runs: rows.length,
        avgMiBps: round2(speeds.reduce((sum, value) => sum + value, 0) / speeds.length),
        avgElapsedMs: averageOrNull(elapsedMs),
        avgRtcRttMs: averageOrNull(rtcRtts),
        avgSenderWaitMs: averageOrNull(senderWaitMs),
        medianElapsedMs: medianOrNull(elapsedMs),
        medianMiBps: medianOrNull(speeds),
        medianPacketDelayPackets: medianOrNull(packetDelayPackets),
        medianReceiverElapsedMs: medianOrNull(receiverElapsedMs),
        medianRtcRttMs: medianOrNull(rtcRtts),
        medianSenderElapsedMs: medianOrNull(senderElapsedMs),
        medianSenderWaitMs: medianOrNull(senderWaitMs),
        minMiBps: round2(Math.min(...speeds)),
        maxMiBps: round2(Math.max(...speeds)),
      })
    }
  }
  return points
}

function parsePacketDelayPackets(status) {
  if (typeof status !== 'string' || status.trim() === '') return null
  const matches = [...status.matchAll(/Packets:\s*(\d+)/g)]
  if (matches.length === 0) return null
  return matches.reduce((sum, match) => sum + Number(match[1]), 0)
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

function requestedChartModes() {
  return chartModes.map((mode) => modeConfig[mode]?.chartMode ?? mode)
}

function svgChart(points) {
  const width = 960
  const height = 540
  const margin = { bottom: 72, left: 82, right: 34, top: 116 }
  const plotWidth = width - margin.left - margin.right
  const plotHeight = height - margin.top - margin.bottom
  const valid = points.filter((point) => point.medianMiBps !== null)
  const maxRtt = Math.max(...rtts, 1)
  const maxSpeed = Math.max(...valid.map((point) => point.medianMiBps), 1)
  const yMax = Math.ceil((maxSpeed * 1.12) / 10) * 10 || 10
  const x = (rttMs) => margin.left + (rttMs / maxRtt) * plotWidth
  const y = (speed) => margin.top + plotHeight - (speed / yMax) * plotHeight
  const series = requestedChartModes().map((chartMode) => ({
    chartMode,
    ...(seriesConfig[chartMode] ?? { color: '#555555', label: chartMode }),
  }))

  const lines = series
    .map(({ chartMode, color }) => {
      const d = points
        .filter((point) => point.chartMode === chartMode && point.medianMiBps !== null)
        .map(
          (point, index) => `${index === 0 ? 'M' : 'L'} ${x(point.rttMs)} ${y(point.medianMiBps)}`,
        )
        .join(' ')
      return `<path d="${d}" fill="none" stroke="${color}" stroke-width="3" />`
    })
    .join('\n')

  const dots = series
    .flatMap(({ chartMode, color }) =>
      points
        .filter((point) => point.chartMode === chartMode && point.medianMiBps !== null)
        .map(
          (point) =>
            `<circle cx="${x(point.rttMs)}" cy="${y(point.medianMiBps)}" r="4.5" fill="${color}"><title>${chartMode} ${point.rttMs}ms RTT: ${point.medianMiBps} MiB/s median</title></circle>`,
        ),
    )
    .join('\n')

  const xTicks = rtts
    .map(
      (rttMs) => `
<line x1="${x(rttMs)}" y1="${margin.top}" x2="${x(rttMs)}" y2="${margin.top + plotHeight}" stroke="#e6e8eb" />
<text x="${x(rttMs)}" y="${margin.top + plotHeight + 28}" text-anchor="middle">${rttMs}</text>`,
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

  const legendColumns = 2
  const legend = series
    .map(
      ({ color, label }, index) => `
<line x1="${margin.left + (index % legendColumns) * 360}" y1="${92 + Math.floor(index / legendColumns) * 22}" x2="${margin.left + 34 + (index % legendColumns) * 360}" y2="${92 + Math.floor(index / legendColumns) * 22}" stroke="${color}" stroke-width="3" />
<text x="${margin.left + 44 + (index % legendColumns) * 360}" y="${97 + Math.floor(index / legendColumns) * 22}">${label}</text>`,
    )
    .join('\n')

  return `<?xml version="1.0" encoding="UTF-8"?>
<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-labelledby="title desc">
<title id="title">WebRTC RTCDataChannel speed vs RTT</title>
<desc id="desc">Median MiB per second across RTT values for the selected WebRTC delay modes. 0ms is the no-added-delay baseline for each mode.</desc>
<rect width="100%" height="100%" fill="#ffffff" />
<style>
text { font-family: Arial, sans-serif; fill: #20242a; font-size: 14px; }
.axis { stroke: #20242a; stroke-width: 1.5; }
.label { font-size: 16px; font-weight: 700; }
.title { font-size: 20px; font-weight: 700; }
</style>
<text x="${margin.left}" y="31" class="title">RTCDataChannel speed vs RTT</text>
<text x="${margin.left}" y="55">Median payload throughput for selected WebRTC delay modes.</text>
<text x="${margin.left}" y="75" class="note">0ms is the no-added-delay baseline for each mode.</text>
${legend}
${xTicks}
${yTicks}
<line class="axis" x1="${margin.left}" y1="${margin.top + plotHeight}" x2="${margin.left + plotWidth}" y2="${margin.top + plotHeight}" />
<line class="axis" x1="${margin.left}" y1="${margin.top}" x2="${margin.left}" y2="${margin.top + plotHeight}" />
${lines}
${dots}
<text x="${margin.left + plotWidth / 2}" y="${height - 18}" text-anchor="middle" class="label">Configured RTT (ms)</text>
<text x="22" y="${margin.top + plotHeight / 2}" text-anchor="middle" transform="rotate(-90 22 ${margin.top + plotHeight / 2})" class="label">Payload throughput (MiB/s)</text>
</svg>
`
}

async function main() {
  await writeFile(progressJsonlPath, '')

  const results = []
  for (const rttMs of rtts) {
    for (const mode of chartModes) {
      for (let repeat = 1; repeat <= repeats; repeat += 1) {
        const chartMode = modeConfig[mode]?.chartMode ?? mode
        console.log(`RUN ${chartMode} rtt=${rttMs}ms repeat=${repeat}/${repeats}`)
        const result = await runBaseline({ mode, repeat, rttMs })
        results.push(result)
        if (result.failed) {
          console.log(`FAIL ${result.chartMode} rtt=${rttMs}ms ${result.error}`)
        } else {
          console.log(`OK ${result.chartMode} rtt=${rttMs}ms ${result.mibPerSecond} MiB/s`)
        }
      }
    }
  }

  const points = aggregate(results)
  const summary = {
    bandwidth,
    chartPath,
    openChart,
    points,
    progressJsonlPath,
    rawJsonlPath,
    repeats,
    rtts,
    summaryPath,
    transferBytes,
  }
  await mkdir(outputDir, { recursive: true })
  await writeFile(rawJsonlPath, results.map((result) => JSON.stringify(result)).join('\n') + '\n')
  await writeFile(summaryPath, `${JSON.stringify(summary, null, 2)}\n`)
  await writeFile(chartPath, svgChart(points))

  console.table(
    points.map((point) => ({
      mode: point.chartMode,
      rttMs: point.rttMs,
      avgMiBps: point.avgMiBps,
      medianMiBps: point.medianMiBps,
      medianRtcRttMs: point.medianRtcRttMs,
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
