#!/usr/bin/env node
// B13 timelapse: จับหน้า dashboard ทุก 20 วินาที (JPEG q70 กว้าง 1280) + ภาพ Vast.ai ที่เบลออีเมล/ยอดเงิน/API key
// ใช้: node dashboard/timelapse.mjs --phase train [--url http://127.0.0.1:3440/] [--out frames] [--interval 20] [--count N]
//   env: VAST_STORAGE_STATE (storage state ของ Playwright) · SCP_DEST (เช่น user@host:~/evidence/evidence/live/timelapse/frames/ ; SCP_PORT)
//   ไม่มี VAST_STORAGE_STATE = ข้ามภาพ Vast.ai   สร้างวิดีโอ: --make-video --phase train
import { chromium } from 'playwright';
import { mkdirSync, writeFileSync, renameSync, existsSync, statSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const args = Object.fromEntries(process.argv.slice(2).reduce((a, x, i, arr) => {
  if (x.startsWith('--')) a.push([x.slice(2), arr[i + 1] && !arr[i + 1].startsWith('--') ? arr[i + 1] : true]);
  return a;
}, []));
const phase = args.phase || 'train';
const url = args.url || 'http://127.0.0.1:3440/';
const out = resolve(args.out || join(here, 'frames'));
const interval = Number(args.interval || 20) * 1000;
const count = args.count ? Number(args.count) : Infinity;
const vastImg = process.env.DASH_VAST_IMG || join(here, 'vast/latest.jpg');
const vastUrl = process.env.VAST_URL || 'https://cloud.vast.ai/instances/';
mkdirSync(out, { recursive: true });
mkdirSync(dirname(vastImg), { recursive: true });

if (args['make-video']) {
  execFileSync('ffmpeg', ['-y', '-framerate', '1', '-i', join(out, `${phase}_%04d.jpg`), '-vf', 'scale=1280:-2',
    '-c:v', 'libx264', '-crf', '28', '-preset', 'slow', '-pix_fmt', 'yuv420p', join(out, '..', `${phase}.mp4`)], { stdio: 'inherit' });
  process.exit(0);
}

// เบลอข้อมูลสำคัญก่อนจับทุกภาพ: อีเมล · จำนวนเงิน · key/token + ช่องที่รู้จัก
const BLUR_CSS = `[class*="email" i],[class*="balance" i],[class*="credit" i],[class*="billing" i],[class*="api-key" i],
[data-testid*="email" i],[data-testid*="balance" i],[href*="billing"] , input[type=password]{filter:blur(8px)!important}
.__blur{filter:blur(8px)!important}`;
const BLUR_JS = () => {
  const re = [/[\w.+-]+@[\w-]+\.[\w.-]+/, /[$฿€]\s?\d[\d,]*(\.\d+)?|\d[\d,]*\.\d{2}\s?(USD|credits?)/i, /\b(sk|pk|key|vast)[-_][A-Za-z0-9_-]{12,}|\b[a-f0-9]{32,}\b/i];
  const w = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  const hit = [];
  for (let n = w.nextNode(); n; n = w.nextNode()) if (re.some(r => r.test(n.nodeValue)) && n.parentElement) hit.push(n.parentElement);
  hit.forEach(e => e.classList.add('__blur'));
  return hit.length;
};

async function shootVast(ctx) {
  const page = await ctx.newPage();
  try {
    await page.setViewportSize({ width: 1280, height: 720 });
    await page.goto(vastUrl, { waitUntil: 'domcontentloaded', timeout: 25000 });   // the Vast page never reaches networkidle (live polling)
    await page.waitForTimeout(6000);
    await page.addStyleTag({ content: BLUR_CSS });
    await page.evaluate(BLUR_JS);
    const tmp = vastImg + '.tmp';
    await page.screenshot({ path: tmp, type: 'jpeg', quality: 70 });
    renameSync(tmp, vastImg);
  } catch (e) { console.error('vast:', e.message); }
  finally { await page.close(); }
}

const browser = await chromium.launch();
const dash = await (await browser.newContext({ viewport: { width: 1280, height: 720 } })).newPage();
const vastCtx = process.env.VAST_STORAGE_STATE
  ? await browser.newContext({ bypassCSP: true, storageState: process.env.VAST_STORAGE_STATE, viewport: { width: 1280, height: 720 } }) : null;

let n = Number(args['start-index'] || 1) - 1;   // continue numbering after a restart (frames already on the machine keep their names)
// K15: fixed 20-second cadence. The Vast.ai screenshot is refreshed in its own loop (it takes 8-12 s) and the
// upload runs in the background, so neither can stretch the gap between two dashboard frames.
const sleep = ms => new Promise(r => setTimeout(r, ms));
if (vastCtx) {
  (async () => { for (;;) { try { await shootVast(vastCtx); } catch { return; } await sleep(10000); } })();   // stops when the browser closes
  for (let i = 0; i < 40 && !existsSync(vastImg); i++) await sleep(500);   // no blank first frame
}
const { execFile } = await import('node:child_process');
let due = Date.now();
while (n < count) {
  // load and wait for data up to 12 s BEFORE the due time, then shoot exactly at the due time (steady 20 s gaps)
  const lead = due - 12000 - Date.now();
  if (lead > 0) await sleep(lead);
  try {
    await dash.goto(url, { waitUntil: 'load', timeout: 10000 });
    // no blank frame: wait until /api/state has filled the header and nvidia-smi, and the Vast.ai image has loaded
    await dash.waitForFunction(() => { const g = id => document.getElementById(id); const v = g('vimg');
      return g('tag').textContent.length > 0 && g('nvb').textContent.length > 0 && (!v || (v.complete && v.naturalWidth > 0)); },
      null, { timeout: 12000 }).catch(e => console.error('state not ready:', e.message));
  } catch (e) { console.error('dashboard:', e.message); }
  const wait = due - Date.now();
  if (wait > 0) await sleep(wait);
  due += interval;
  n++;
  const f = join(out, `${phase}_${String(n).padStart(4, '0')}.jpg`);
  await dash.screenshot({ path: f, type: 'jpeg', quality: 70, clip: { x: 0, y: 0, width: 1280, height: 720 } });
  console.log(new Date().toISOString(), f, statSync(f).size, 'bytes');
  if (process.env.SCP_DEST) {
    execFile('scp', [...(process.env.SCP_PORT ? ['-P', process.env.SCP_PORT] : []), '-o', 'StrictHostKeyChecking=accept-new', f, process.env.SCP_DEST],
      { timeout: 15000 }, (e) => { if (e) console.error('scp ล้มเหลว:', e.message); });
  }
}
await browser.close();
process.exit(0);
