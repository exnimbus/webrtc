import { spawn } from 'node:child_process'

const preset = {
  DOCKER_RTC_HILL_DELAY_MODE: 'tc',
  DOCKER_RTC_HILL_RTT_MS: '80',
  DOCKER_RTC_HILL_REPEATS: '3',
  DOCKER_RTC_HILL_MAX_RUNS: '48',
  DOCKER_RTC_HILL_CHANNELS: '4,6,8,10,12',
  DOCKER_RTC_HILL_PEER_CONNECTIONS: '1,2',
  DOCKER_RTC_HILL_CHUNKS: '131072,229376,262144',
  DOCKER_RTC_HILL_HIGH_WATER: '1048576,2097152,4194304,8388608',
  DOCKER_RTC_HILL_LOW_RATIOS: '0.5',
  DOCKER_RTC_HILL_ORDERED: '0',
  DOCKER_RTC_HILL_RELIABILITIES: 'reliable',
  DOCKER_RTC_HILL_PAYLOADS: 'arraybuffer',
  DOCKER_RTC_HILL_PRIORITIES: 'default',
  DOCKER_RTC_HILL_SDP_BANDWIDTHS: 'none',
  DOCKER_RTC_HILL_MOCK_AUDIO: '0',
  DOCKER_RTC_HILL_WARMUP_PACKETS: '20',
}

const child = spawn(process.execPath, ['scripts/docker-rtc-hill-climb.mjs'], {
  cwd: process.cwd(),
  env: { ...preset, ...process.env },
  stdio: 'inherit',
})

child.on('exit', (code, signal) => {
  if (signal) {
    process.kill(process.pid, signal)
    return
  }
  process.exit(code ?? 0)
})
