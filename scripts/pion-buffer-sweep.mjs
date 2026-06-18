import { execFile } from 'node:child_process'
import { appendFile, mkdir, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

const execFileAsync = promisify(execFile)
const kib = 1024
const mib = 1024 * 1024
const timestamp = new Date().toISOString().replace(/[:.]/g, '-')

const outputDir =
  process.env.PION_BUFFER_SWEEP_OUTPUT_DIR ?? path.join('test-results', 'pion-buffer-sweep')
const resultsPath =
  process.env.PION_BUFFER_SWEEP_JSONL ?? path.join(outputDir, `results-${timestamp}.jsonl`)
const summaryPath =
  process.env.PION_BUFFER_SWEEP_SUMMARY ?? path.join(outputDir, `summary-${timestamp}.json`)
const tmpResultsPath = path.join(tmpdir(), `pion-buffer-sweep-${process.pid}.jsonl`)

const maxRuns = envNumber('PION_BUFFER_SWEEP_MAX_RUNS', 48)
const repeats = envNumber('PION_BUFFER_SWEEP_REPEATS', 1)
const transferBytes = envNumber('PION_BUFFER_SWEEP_BYTES', 128 * mib)
const rttMs = envNumber('PION_BUFFER_SWEEP_RTT_MS', 40)
const targetMiBps = envNumber('PION_BUFFER_SWEEP_TARGET_MIBPS', 64)
const delayMode = process.env.PION_BUFFER_SWEEP_DELAY_MODE ?? 'tc'
if (delayMode !== 'tc') {
  throw new Error(`Unsupported PION_BUFFER_SWEEP_DELAY_MODE: ${delayMode}. Use "tc".`)
}
const networkMode = 'isolated'
const labMode = 'docker'
const timeoutMs = envNumber('PION_BUFFER_SWEEP_TIMEOUT_MS', 20 * 60_000)
const peerImplementations = envStrings('PION_BUFFER_SWEEP_PEERS', [
  'pion-pion',
  'chrome-pion',
  'pion-chrome',
])
const targetBdpBytes = Math.max(1, Math.round(targetMiBps * mib * (rttMs / 1000)))

const axes = {
  channels: envList('PION_BUFFER_SWEEP_CHANNELS', [1, 2, 4, 8]),
  chunks: envList('PION_BUFFER_SWEEP_CHUNKS', [32 * kib, 64 * kib, 128 * kib, 224 * kib]),
  highWater: envList('PION_BUFFER_SWEEP_HIGH_WATER', [
    128 * kib,
    256 * kib,
    512 * kib,
    1 * mib,
    2 * mib,
    4 * mib,
    8 * mib,
    16 * mib,
    32 * mib,
  ]),
  lowRatio: envList('PION_BUFFER_SWEEP_LOW_RATIOS', [0.25, 0.5, 0.75]),
  ordered: envList('PION_BUFFER_SWEEP_ORDERED', [1]),
  payloads: envStrings('PION_BUFFER_SWEEP_PAYLOADS', ['arraybuffer']),
  peerConnections: envList('PION_BUFFER_SWEEP_PEER_CONNECTIONS', [1, 2, 4]),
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
    .filter((value) => Number.isFinite(value))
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

function specFor(peerImplementation) {
  if (peerImplementation === 'pion-pion') return 'tests/pion-rtcdatachannel-baseline.spec.ts'
  if (peerImplementation === 'chrome-pion' || peerImplementation === 'pion-chrome') {
    return 'tests/mixed-rtcdatachannel-baseline.spec.ts'
  }
  throw new Error(`Unsupported PION_BUFFER_SWEEP_PEERS entry: ${peerImplementation}`)
}

function candidateName(candidate) {
  return [
    candidate.peerImplementation,
    `pc${candidate.peerConnectionCount}`,
    `ch${candidate.channelCount}`,
    `chunk${candidate.chunkBytes}`,
    `buf${candidate.highWaterBytes}-${candidate.lowWaterBytes}`,
    candidate.ordered ? 'ordered' : 'unordered',
    candidate.payloadType,
  ].join('_')
}

function keyOf(candidate) {
  return [
    candidate.peerImplementation,
    candidate.peerConnectionCount,
    candidate.channelCount,
    candidate.chunkBytes,
    candidate.highWaterBytes,
    candidate.lowWaterBytes,
    candidate.ordered ? 'ordered' : 'unordered',
    candidate.payloadType,
  ].join('|')
}

function buildCandidates() {
  const candidates = []
  for (const peerImplementation of peerImplementations) {
    for (const channelCount of axes.channels) {
      for (const requestedPeerConnectionCount of axes.peerConnections) {
        const peerConnectionCount = Math.min(channelCount, requestedPeerConnectionCount)
        for (const chunkBytes of axes.chunks) {
          for (const highWaterBytes of axes.highWater) {
            if (chunkBytes > highWaterBytes) continue
            for (const lowRatio of axes.lowRatio) {
              for (const orderedValue of axes.ordered) {
                for (const payloadType of axes.payloads) {
                  const lowWaterBytes = Math.max(0, Math.floor(highWaterBytes * lowRatio))
                  const aggregateHighWaterBytes = channelCount * highWaterBytes
                  const bdpRatio = aggregateHighWaterBytes / targetBdpBytes
                  candidates.push({
                    aggregateHighWaterBytes,
                    bdpRatio,
                    channelCount,
                    chunkBytes,
                    highWaterBytes,
                    lowRatio,
                    lowWaterBytes,
                    ordered: Boolean(orderedValue),
                    payloadType,
                    peerConnectionCount,
                    peerImplementation,
                  })
                }
              }
            }
          }
        }
      }
    }
  }

  const seen = new Set()
  return candidates
    .filter((candidate) => {
      const key = keyOf(candidate)
      if (seen.has(key)) return false
      seen.add(key)
      return true
    })
    .sort(candidateSort)
    .slice(0, maxRuns)
}

function candidateSort(a, b) {
  const desiredRatios = [0.5, 1, 2, 4, 8, 16]
  const aDistance = Math.min(...desiredRatios.map((ratio) => Math.abs(Math.log2(a.bdpRatio / ratio))))
  const bDistance = Math.min(...desiredRatios.map((ratio) => Math.abs(Math.log2(b.bdpRatio / ratio))))
  if (aDistance !== bDistance) return aDistance - bDistance
  if (a.peerImplementation !== b.peerImplementation) {
    return peerImplementations.indexOf(a.peerImplementation) - peerImplementations.indexOf(b.peerImplementation)
  }
  if (a.peerConnectionCount !== b.peerConnectionCount) return b.peerConnectionCount - a.peerConnectionCount
  if (a.channelCount !== b.channelCount) return b.channelCount - a.channelCount
  return b.highWaterBytes - a.highWaterBytes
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

function scoreResult(result) {
  if (result.failed || !Number.isFinite(result.mibPerSecond)) return Number.NEGATIVE_INFINITY
  const drainRatio = result.senderDrainWaitMs / Math.max(1, result.elapsedMs)
  return result.mibPerSecond - result.mibPerSecond * Math.min(0.4, Math.max(0, drainRatio - 0.05) * 2)
}

function summarizeRun(result, candidate) {
  return {
    ...result,
    aggregateHighWaterBytes: candidate.aggregateHighWaterBytes,
    aggregateHighWaterMiB: Number((candidate.aggregateHighWaterBytes / mib).toFixed(2)),
    bdpRatio: candidate.bdpRatio,
    key: keyOf(candidate),
    params: candidate,
    score: scoreResult(result),
  }
}

async function runCandidate(candidate, runIndex, repeat) {
  const experiment = `${String(runIndex).padStart(3, '0')}_r${repeat}_${candidateName(candidate)}`
  const baselineJsonlPath = path.join(
    tmpdir(),
    `pion-buffer-sweep-${process.pid}-${runIndex}-${repeat}.jsonl`,
  )
  const env = {
    ...process.env,
    DOCKER_RTC_BASELINE_BENCH: '0',
    DOCKER_WEBRTC_NETWORK_MODE: networkMode,
    DOCKER_WEBRTC_RTT_MS: String(rttMs),
    DOCKER_WEBRTC_SHAPE: delayMode === 'tc' ? '1' : '0',
    MIXED_RTC_BASELINE_BENCH:
      candidate.peerImplementation === 'chrome-pion' || candidate.peerImplementation === 'pion-chrome'
        ? '1'
        : '0',
    MIXED_RTC_BASELINE_BYTES: String(transferBytes),
    MIXED_RTC_BASELINE_CHANNELS: String(candidate.channelCount),
    MIXED_RTC_BASELINE_CHUNK_BYTES: String(candidate.chunkBytes),
    MIXED_RTC_BASELINE_DELAY_MODE: delayMode,
    MIXED_RTC_BASELINE_EXPERIMENT: experiment,
    MIXED_RTC_BASELINE_JSONL: baselineJsonlPath,
    MIXED_RTC_BASELINE_ORDERED: candidate.ordered ? '1' : '0',
    MIXED_RTC_BASELINE_PAYLOAD: candidate.payloadType,
    MIXED_RTC_BASELINE_PEER_CONNECTIONS: String(candidate.peerConnectionCount),
    MIXED_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES: String(candidate.highWaterBytes),
    MIXED_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES: String(candidate.lowWaterBytes),
    MIXED_RTC_PEER_IMPLEMENTATION: candidate.peerImplementation,
    MIXED_WEBRTC_NETWORK_MODE: networkMode,
    MIXED_WEBRTC_RTT_MS: String(rttMs),
    MIXED_WEBRTC_SHAPE: delayMode === 'tc' ? '1' : '0',
    PION_RTC_BASELINE_BENCH: candidate.peerImplementation === 'pion-pion' ? '1' : '0',
    PION_RTC_BASELINE_BYTES: String(transferBytes),
    PION_RTC_BASELINE_CHANNELS: String(candidate.channelCount),
    PION_RTC_BASELINE_CHUNK_BYTES: String(candidate.chunkBytes),
    PION_RTC_BASELINE_DELAY_MODE: delayMode,
    PION_RTC_BASELINE_EXPERIMENT: experiment,
    PION_RTC_BASELINE_JSONL: baselineJsonlPath,
    PION_RTC_BASELINE_ORDERED: candidate.ordered ? '1' : '0',
    PION_RTC_BASELINE_PAYLOAD: candidate.payloadType,
    PION_RTC_BASELINE_PEER_CONNECTIONS: String(candidate.peerConnectionCount),
    PION_RTC_BASELINE_SEND_BUFFER_HIGH_WATER_BYTES: String(candidate.highWaterBytes),
    PION_RTC_BASELINE_SEND_BUFFER_LOW_WATER_BYTES: String(candidate.lowWaterBytes),
    PION_WEBRTC_NETWORK_MODE: networkMode,
    PION_WEBRTC_RTT_MS: String(rttMs),
    PION_WEBRTC_SHAPE: delayMode === 'tc' ? '1' : '0',
    WEBRTC_LAB_MODE: labMode,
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
        specFor(candidate.peerImplementation),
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
    return summarizeRun({ ...result, durationMs: Date.now() - startedAt, failed: false }, candidate)
  } catch (error) {
    return summarizeRun(
      {
        durationMs: Date.now() - startedAt,
        error: error instanceof Error ? error.message : String(error),
        experiment,
        failed: true,
        peerImplementation: candidate.peerImplementation,
      },
      candidate,
    )
  }
}

function aggregate(results) {
  const byKey = new Map()
  for (const result of results.filter((row) => !row.failed)) {
    const rows = byKey.get(result.key) ?? []
    rows.push(result)
    byKey.set(result.key, rows)
  }
  return [...byKey.entries()]
    .map(([key, rows]) => {
      const speeds = rows.map((row) => row.mibPerSecond)
      const scores = rows.map((row) => row.score)
      return {
        avgMiBps: speeds.reduce((sum, value) => sum + value, 0) / speeds.length,
        avgScore: scores.reduce((sum, value) => sum + value, 0) / scores.length,
        bestMiBps: Math.max(...speeds),
        key,
        params: rows[0].params,
        runs: rows.length,
        rows,
      }
    })
    .sort((a, b) => b.avgScore - a.avgScore)
}

async function main() {
  await mkdir(outputDir, { recursive: true })
  await writeFile(tmpResultsPath, '')
  const candidates = buildCandidates()
  console.log(
    `Pion buffer sweep: peers=${peerImplementations.join(',')} delay=${delayMode} rtt=${rttMs}ms ` +
      `target=${targetMiBps} MiB/s targetBdp=${targetBdpBytes}B candidates=${candidates.length} repeats=${repeats}`,
  )

  const results = []
  let runIndex = 1
  for (const candidate of candidates) {
    for (let repeat = 1; repeat <= repeats; repeat += 1) {
      console.log(
        `RUN ${runIndex}/${candidates.length * repeats} ${candidateName(candidate)} ` +
          `bdpRatio=${candidate.bdpRatio.toFixed(2)} agg=${candidate.aggregateHighWaterBytes}B`,
      )
      const result = await runCandidate(candidate, runIndex, repeat)
      results.push(result)
      await appendFile(tmpResultsPath, `${JSON.stringify(result)}\n`)
      if (result.failed) {
        console.log(`FAIL ${candidateName(candidate)} ${result.error}`)
      } else {
        console.log(
          `OK ${candidateName(candidate)} ${result.mibPerSecond} MiB/s ` +
            `score=${result.score.toFixed(2)} wait=${result.senderWaitMs}ms drain=${result.senderDrainWaitMs}ms`,
        )
      }
      runIndex += 1
    }
  }

  const rankings = aggregate(results)
  const summary = {
    axes,
    best: rankings[0] ?? null,
    candidates: candidates.length,
    delayMode,
    failed: results.filter((row) => row.failed),
    labMode,
    maxRuns,
    networkMode,
    peerImplementations,
    repeats,
    resultsPath,
    rttMs,
    summaryPath,
    targetBdpBytes,
    targetMiBps,
    top: rankings.slice(0, 20),
    transferBytes,
  }
  await mkdir(outputDir, { recursive: true })
  await writeFile(resultsPath, results.map((result) => JSON.stringify(result)).join('\n') + '\n')
  await writeFile(summaryPath, `${JSON.stringify(summary, null, 2)}\n`)

  console.table(
    summary.top.map((row) => ({
      avgMiBps: Number(row.avgMiBps.toFixed(2)),
      avgScore: Number(row.avgScore.toFixed(2)),
      bdpRatio: Number(row.params.bdpRatio.toFixed(2)),
      bestMiBps: Number(row.bestMiBps.toFixed(2)),
      channels: row.params.channelCount,
      chunkBytes: row.params.chunkBytes,
      highWaterMiB: Number((row.params.highWaterBytes / mib).toFixed(2)),
      lowRatio: row.params.lowRatio,
      peerConnections: row.params.peerConnectionCount,
      peers: row.params.peerImplementation,
      runs: row.runs,
    })),
  )
  console.log(`results: ${resultsPath}`)
  console.log(`summary: ${summaryPath}`)
}

main().catch((error) => {
  console.error(error)
  process.exitCode = 1
})
