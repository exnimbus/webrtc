import { chromium, type Browser, type Page } from '@playwright/test'

export type HostPeer = {
  browser: Browser
  label: string
}

export type HostWebRtcLab = {
  bandwidth: string
  peers: {
    receiver: HostPeer
    sender: HostPeer
  }
  rttMs: number
  newPage: (peer: HostPeer) => Promise<Page>
  readTrafficControl: () => Promise<Record<string, string>>
  close: () => Promise<void>
}

function envNumber(name: string, fallback: number): number {
  const raw = process.env[name]
  if (raw === undefined || raw.trim() === '') return fallback
  const value = Number(raw)
  return Number.isFinite(value) ? value : fallback
}

async function newPage(peer: HostPeer): Promise<Page> {
  const context = peer.browser.contexts()[0] ?? (await peer.browser.newContext())
  await Promise.allSettled(context.pages().map((page) => page.close()))
  return context.newPage()
}

export async function startHostWebRtcLab(): Promise<HostWebRtcLab> {
  const launchOptions = {
    headless: true,
    args: [
      '--force-webrtc-ip-handling-policy=default_public_and_private_interfaces',
      '--disable-background-timer-throttling',
      '--disable-backgrounding-occluded-windows',
      '--disable-renderer-backgrounding',
      '--disable-features=WebRtcHideLocalIpsWithMdns',
    ],
  }
  const [receiverBrowser, senderBrowser] = await Promise.all([
    chromium.launch(launchOptions),
    chromium.launch(launchOptions),
  ])
  const receiver = { browser: receiverBrowser, label: 'receiver' }
  const sender = { browser: senderBrowser, label: 'sender' }
  return {
    bandwidth: 'host',
    peers: { receiver, sender },
    rttMs: envNumber('DOCKER_WEBRTC_RTT_MS', 40),
    newPage,
    readTrafficControl: async () => ({
      receiver: 'host browser; no container qdisc',
      sender: 'host browser; no container qdisc',
    }),
    close: async () => {
      await Promise.allSettled([receiverBrowser.close(), senderBrowser.close()])
    },
  }
}
