// audio-master.js
// Levels spoken audio and encodes it to MP3, inside the Worker. ADDED 2026-12-29.
//
// Why: AI Daily Recap episodes came back from ElevenLabs at about -20.5 LUFS
// (podcast target -16) with peaks already near 0 dBFS, and the voice often
// faded over the last few seconds (Dec 28: 9 dB down on the sign-off). Plain
// volume can't fix that: it would clip the peaks and keep the fade.
//
//   1. level:  ride the gain so quiet stretches come up (this fixes the fade)
//   2. gain:   bring the whole episode to TARGET_LUFS
//   3. limit:  look-ahead limiter holds peaks under CEILING_DB
//   4. encode: 128 kbps CBR MP3, so bytes * 8 / 128000 is still the duration
//
// Memory: a Worker is killed at 128 MB, which no try/catch can stop. Four
// minutes is 15 MB as 16-bit samples but 30 MB as floats, so nothing here holds
// a full-length float copy: only the 16-bit input and one 16-bit output.
//
// Loudness is ITU-R BS.1770 (K-weighted, gated), the same measure as LUFS.

import { Mp3Encoder } from '@breezystack/lamejs';

const TARGET_LUFS = -16;
const CEILING_DB = -1.7; // MP3 encoding overshoots a little; this keeps true peak under -1
const ENCODER_SCALE = 0.95; // LAME turns its input down by this much; undone in encode()
const LEVEL_STRENGTH = 0.55; // 1 = perfectly flat, 0 = untouched
const MAX_BOOST_DB = 12;
const MAX_CUT_DB = 6;
const BLOCK_S = 0.4;
const HOP_S = 0.1;

const db = (p) => 10 * Math.log10(p + 1e-12) - 0.691;
const lin = (d) => 10 ** (d / 20);

// Mean-square power of the K-weighted signal in 400 ms blocks, every 100 ms.
// `gainAt` (optional) is applied to each sample on the way in.
function blockPowers(x, fs, gainAt = null) {
  const biquad = (f0, Q, gainDb) => {
    const K = Math.tan((Math.PI * f0) / fs);
    const a0 = 1 + K / Q + K * K;
    if (gainDb === null) return [1, -2, 1, (2 * (K * K - 1)) / a0, (1 - K / Q + K * K) / a0];
    const Vh = lin(gainDb);
    const Vb = Vh ** 0.4996667741545416;
    return [(Vh + (Vb * K) / Q + K * K) / a0, (2 * (K * K - Vh)) / a0, (Vh - (Vb * K) / Q + K * K) / a0,
      (2 * (K * K - 1)) / a0, (1 - K / Q + K * K) / a0];
  };
  const [b0, b1, b2, a1, a2] = biquad(1681.974450955533, 0.7071752369554196, 3.999843853973347);
  const [c0, c1, c2, d1, d2] = biquad(38.13547087602444, 0.5003270373238773, null);
  const hop = Math.round(HOP_S * fs);
  const hops = new Float64Array(Math.ceil(x.length / hop));
  let s1 = 0, s2 = 0, t1 = 0, t2 = 0;
  for (let i = 0; i < x.length; i++) {
    const v = gainAt ? (x[i] / 32768) * gainAt(i) : x[i] / 32768;
    const y = b0 * v + s1; s1 = b1 * v - a1 * y + s2; s2 = b2 * v - a2 * y;
    const z = c0 * y + t1; t1 = c1 * y - d1 * z + t2; t2 = c2 * y - d2 * z;
    hops[(i / hop) | 0] += z * z;
  }
  const per = Math.round(BLOCK_S / HOP_S);
  const out = new Float64Array(Math.max(1, hops.length - per + 1));
  for (let i = 0; i < out.length; i++) {
    let sum = 0;
    for (let k = 0; k < per; k++) sum += hops[i + k] || 0;
    out[i] = sum / (hop * per);
  }
  return out;
}

function gatedLoudness(powers) {
  const mean = (a) => a.reduce((s, v) => s + v, 0) / a.length;
  const abs = Array.from(powers).filter((p) => db(p) > -70);
  if (!abs.length) return -Infinity;
  const gate = db(mean(abs)) - 10;
  return db(mean(abs.filter((p) => db(p) > gate)));
}

// Slow gain riding: each 100 ms gets a gain from the speech around it (about
// 3 s), so words keep their natural stress but a fading sentence comes back up.
// Returns a function giving the linear gain for any sample.
function levelCurve(x, fs) {
  const powers = blockPowers(x, fs);
  const overall = gatedLoudness(powers);
  const speech = Array.from(powers, (p) => db(p) > Math.max(-50, overall - 22));
  const R = 15; // blocks either side
  const gains = new Array(powers.length).fill(null);
  for (let i = 0; i < powers.length; i++) {
    let sum = 0, w = 0;
    for (let k = Math.max(0, i - R); k <= Math.min(powers.length - 1, i + R); k++) {
      if (!speech[k]) continue;
      const weight = 1 - Math.abs(k - i) / (R + 1);
      sum += powers[k] * weight; w += weight;
    }
    if (w > 0) gains[i] = Math.max(-MAX_CUT_DB, Math.min(MAX_BOOST_DB, (overall - db(sum / w)) * LEVEL_STRENGTH));
  }
  for (let i = 1; i < gains.length; i++) if (gains[i] === null) gains[i] = gains[i - 1];
  for (let i = gains.length - 2; i >= 0; i--) if (gains[i] === null) gains[i] = gains[i + 1];
  const hop = Math.round(HOP_S * fs);
  const mid = (BLOCK_S * fs) / 2; // a gain belongs to the centre of its block
  const last = gains.length - 1;
  return (i) => {
    const pos = Math.max(0, Math.min(last, (i - mid) / hop));
    const a = Math.floor(pos);
    const next = gains[Math.min(last, a + 1)] || 0;
    return lin((gains[a] || 0) + (next - (gains[a] || 0)) * (pos - a));
  };
}

// Look-ahead limiter: no sample passes the ceiling, and the gain never jumps.
// Reads x, writes 16-bit samples into `out`, and keeps only 5 ms in memory.
function limit(x, fs, gainAt, gain, out) {
  const ceiling = lin(CEILING_DB);
  const W = Math.round(0.005 * fs);
  const release = Math.exp(-1 / (0.06 * fs));
  const n = x.length;
  const held = new Float32Array(W); // the last W samples, waiting for their gain
  const smooth = new Float32Array(W).fill(1);
  const Q = W + 1;
  const qAt = new Int32Array(Q); // sliding minimum: positions, and the gain needed there
  const qNeed = new Float64Array(Q);
  let head = 0, tail = 0, env = 1, sum = W, limited = 0;
  for (let i = 0; i < n + W; i++) {
    const v = i < n ? (x[i] / 32768) * gainAt(i) * gain : 0;
    const need = Math.abs(v) > ceiling ? ceiling / Math.abs(v) : 1;
    while (tail > head && qNeed[(tail - 1) % Q] >= need) tail--;
    qAt[tail % Q] = i; qNeed[tail % Q] = need; tail++;
    if (qAt[head % Q] <= i - W) head++;
    const min = qNeed[head % Q];
    env = min < env ? min : min + (env - min) * release;
    held[i % W] = v;
    sum += env - smooth[i % W];
    smooth[i % W] = env;
    const j = i - W + 1;
    if (j >= 0 && j < n) {
      const g = sum / W;
      if (g < 0.98) limited++;
      out[j] = Math.round(Math.max(-ceiling, Math.min(ceiling, held[j % W] * g)) * 32767);
    }
  }
  return Math.round((1000 * limited) / n) / 10;
}

function encode(x, fs) {
  const enc = new Mp3Encoder(1, fs, 128);
  const parts = [];
  let bytes = 0;
  const push = (p) => { if (p.length) { parts.push(new Uint8Array(p)); bytes += p.length; } };
  for (let i = 0; i < x.length; i += 1152) {
    push(enc.encodeBuffer(x.subarray(i, i + 1152).map((v) => Math.round(v / ENCODER_SCALE))));
  }
  push(enc.flush());
  const out = new Uint8Array(bytes);
  let at = 0;
  for (const p of parts) { out.set(p, at); at += p.length; }
  return out;
}

// pcm: ArrayBuffer of 16-bit little-endian mono samples. Returns { mp3, stats }.
export function masterSpeech(pcm, fs) {
  const x = new Int16Array(pcm, 0, Math.floor(pcm.byteLength / 2));
  if (x.length < fs * 10) throw new Error(`only ${(x.length / fs).toFixed(1)} s of audio`);

  const before = gatedLoudness(blockPowers(x, fs));
  if (!(before > -45)) throw new Error(`input is near silent (${before.toFixed(1)} LUFS)`);
  const gainAt = levelCurve(x, fs);
  let gainDb = TARGET_LUFS - gatedLoudness(blockPowers(x, fs, gainAt));
  const out = new Int16Array(x.length);
  let limitedPct;
  let after;
  for (let pass = 0; pass < 3; pass++) { // limiting costs a little loudness; add it back
    limitedPct = limit(x, fs, gainAt, lin(gainDb), out);
    after = gatedLoudness(blockPowers(out, fs));
    if (Math.abs(TARGET_LUFS - after) < 0.2) break;
    gainDb += TARGET_LUFS - after;
  }
  const mp3 = encode(out, fs);
  return { mp3, stats: { lufsBefore: +before.toFixed(1), lufsAfter: +after.toFixed(1), limitedPct, seconds: Math.round(x.length / fs) } };
}
