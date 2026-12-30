// ai-podcast.js
// Task 12 for stl-dispatcher -- "AI Daily Recap", the Mon/Wed/Fri ~4 minute
// episode in Paul's own (cloned) voice. ADDED 2026-10-04; Mon/Thu until
// 2026-10-16, when it moved to M/W/F with the newsletter roundup.
//
//   cron 50 11 * * MON,WED,FRI  (5 min after the :45 aiIngest, before :55 statusSync)
//     |- reads ai:day:* editions not yet covered by a previous episode
//     |    Mon episode -> Sat/Sun/Mon editions (news Fri..Sun)
//     |    Wed episode -> Tue/Wed editions     (news Mon..Tue)
//     |    Fri episode -> Thu/Fri editions     (news Wed..Thu)
//     |- also writes newsletterLede for the ai-daily email roundup
//     |- 1x Claude call -> JSON beats (coldOpen, body, watch, title, blurb)
//     |- lint (numbers vs source, banned phrases, outlet cap, length)
//     |    -> at most ONE revise pass, never a loop (FIRE-INTEL rule)
//     |- code assembles: coldOpen + fixed ident + body + watch + closeout
//     |- budget gate against the LIVE ElevenLabs balance (see below)
//     |- toSpokenText() spells numbers out -> ElevenLabs TTS (ELEVENLABS_AI_VOICE_ID)
//     |- R2 put  pod-audio/ai/episodes/YYYY-MM-DD.mp3
//     '- KV put  ai:pod:episode:*, ai:pod:manifest, ai:pod:credits
//
// ── Style rewrite 2026-10-05 ───────────────────────────────────────────────
// Rebuilt from the two shows that already run in production:
//   Earth and Orbit (podcast-ingest.js): organizing idea before selection,
//     segues without connector crutches, a reaction on every story, hedges
//     are facts, "why it matters" notes are for the writer and are not read
//     aloud, outlet attribution capped, continuity with the last episode
//     used for callbacks but never as a source of facts, code-owned
//     ident and rotating closeouts.
//   FIRE-INTEL (fire-intel/workers/api): written for Paul's cloned voice;
//     have a take, but "opinionated, not snide"; reason out loud; banned
//     podcast cliches; airtime follows what CHANGED; every number must be
//     verbatim from the source (the three-different-Hormuz-numbers incident);
//     one tightening pass max, never loop.
// The difference from both: this one is PUBLIC. FIRE-INTEL is Paul talking to
// himself and E&O is pitched at one listener; this is Paul talking to people
// who chose to subscribe. So: a hook in the first 15 seconds, a consistent
// format a listener can learn, and a reason to come back Thursday.
//
// Numbers: eleven_flash_v2_5 does NOT normalize numbers on non-Enterprise
// plans (ElevenLabs docs, checked 2026-10-05), so "$40B" or "GPT-5.5" would be
// read badly. The script is written WITH digits (so the transcript reads well
// and every number can be audited exactly against the source text), and
// toSpokenText() converts them to words only for the TTS request.
//
// ── ElevenLabs budget: why this gate is different from podcast-ingest.js ──
// Earth and Orbit (Task 7) runs every day on the same ElevenLabs account and
// keeps its own ledger (podcast:credits, 92k budget). That ledger cannot see
// this task's spend. Daily E&O on Flash is ~2,700 credits/day (~84k/month);
// a ~720-word recap is ~4,300 chars = ~2,150 credits, x ~9/month = ~19k.
// 84k + 19k > the Creator plan's 100k. So this task gates on the account's
// REAL remaining balance (GET /v1/user/subscription) and always leaves enough
// for the daily show to finish the billing cycle. When credits are tight,
// the recap is what gets skipped, never the daily.
//
// Voice: ELEVENLABS_AI_VOICE_ID must be Paul's own voice clone. There is
// deliberately NO fallback to ELEVENLABS_VOICE_ID -- an episode billed as
// "in my voice" going out in the stock narrator's voice is worse than none.

import { masterSpeech } from './audio-master.js';
import { callClaude, utcDayKey, AI_FEEDS } from './ai-ingest.js';

// Company blogs (OpenAI, Google DeepMind, ...) appear as link "sources" but
// are the SUBJECT of stories, not outlets. Counting them as outlets made the
// 2026-10-05 dry run's revise pass rewrite "OpenAI" into "ChatGPT" to dodge
// the cap -- a fact change. Only real news outlets count toward the cap.
const FIRST_PARTY_SOURCES = new Set(AI_FEEDS.filter((f) => f.firstParty).map((f) => f.name));

const TTS_MODEL = 'eleven_flash_v2_5';
const CREDITS_PER_CHAR = 0.5;
// Episodes ran 164-193 wpm at speed 1, too fast for names and numbers. 0.93 on
// 2026-12-29 still gave 180; 0.90 since 2026-12-30.
const VOICE_SETTINGS = { stability: 0.5, similarity_boost: 0.8, speed: 0.9 };
const TARGET_WORDS = 600; // was 720 until 2026-10-16; ident + closeout included
const MIN_WORDS = 600;
const SHORT_FLOOR = 420; // lint only flags below this; see lintScript() note
const MAX_WORDS = 700;
const MAX_EDITIONS = 5;
const MANIFEST_CAP = 300;
const MAX_NAMED_OUTLETS = 2;

// Reserve for Earth and Orbit until the next ElevenLabs reset.
const DAILY_POD_CREDITS_PER_DAY = 2800;
const SAFETY_CREDITS = 3000;
// Used only if the subscription endpoint can't be read (e.g. the API key
// lacks the user_read permission). Sized to ~13 M/W/F episodes x ~1,800
// credits (~600 words); was 19000 for ~9 Mon/Thu episodes until 2026-10-16.
const FALLBACK_MONTHLY_BUDGET = 24000;

export const SHOW = {
  title: 'AI Daily Recap',
  host: 'Paul Luker',
};

// Code-owned so the show sounds the same every time (E&O's fixed welcome
// line; FIRE-INTEL's "consistent shape every day"). Rotated so the same
// closeout never runs twice in a row.
const CLOSEOUTS = [
  { id: 'recap-links', render: (next) => `That's the recap. Every story I mentioned, with links to the sources, is in the show notes. Talk to you ${next}.` },
  { id: 'show-back', render: (next) => `That's ${SHOW.title}. Sources for all of it are in the show notes. I'll be back ${next}.` },
  { id: 'thats-it', render: (next) => `That's it for this one. The links are in the show notes, and I'll see you ${next}.` },
];

// ── the prompt ─────────────────────────────────────────────────────────────
const SYSTEM_PROMPT = `You write "${SHOW.title}", a three-to-four-minute AI news recap that comes out every Monday, Wednesday and Friday. It is read aloud in ${SHOW.host}'s own cloned voice. Paul works in IT at a large government contractor, uses these tools, and reads AI news obsessively so his listeners don't have to. Listeners are smart and busy: they use AI at work or follow it closely, and they subscribed because they want the few things that actually mattered since the last episode, from a person with a point of view, without the hype.

You are given several days of the AI Daily edition from ai.stluker.com (each with a date, lede, and stories with category, importance, summary, a "why it matters" note, and the outlets that covered it), plus the script of the previous episode.

WHAT YOU WRITE: five pieces, assembled by code in this order:
  coldOpen  ->  [fixed ident, supplied by code]  ->  body  ->  watch  ->  [fixed closeout, supplied by code]
The ident ("I'm Paul Luker, and this is ${SHOW.title} for <date>.") and the closeout are added for you. Do NOT write a greeting, the show name, the date, "welcome", a sign-off, or a request to subscribe anywhere. When Anthropic or Claude leads the episode, code also adds a one-line disclosure after the ident; don't write one yourself.

1. coldOpen (25-50 words). The hook. Start inside the most interesting thing that happened, with a concrete detail, as if continuing a conversation. Not a summary of the episode, not "this week in AI", not a question. It must make someone keep listening past the first 15 seconds. The body comes seconds later and must not explain it again: give the hook here, then have the body pick up with what the hook left out (who, how, what happened next). Never repeat its numbers or restate its facts.

2. body (about 420-480 words). The heart of it.
   STEP ONE, before writing: find the organizing idea. Across these days, what is the actual story of the stretch? A shift, a tension, a pattern, a contradiction ("everyone shipped agents; nobody shipped a way to check their work"). Choose stories by that idea, not by importance score alone. If nothing honestly connects, don't force it: say so in organizingIdea and let the episode be a cleaner list.
   THE LEAD (about 40% of the body): the one story that matters most, done properly. What happened. What it actually changes, and what it does not tell us yet. What Paul thinks. Reason out loud.
   TWO OR THREE MORE STORIES: real treatment, but uneven. One gets four sentences, another gets two. Vary the shape so it never sounds like a list being read.
   QUICK HITS: three to five smaller items, one or two sentences each, faster rhythm. Introduce the run with a plain half-sentence once ("A few quicker ones."), then go.
   Order by what connects, not by date or category. Mention the day when it helps the listener place it ("On Tuesday, ...").

3. watch (30-60 words). Its subject must not also appear in the quick hits; if you want to watch a quick-hit story, drop it from the quick hits. If the listener hasn't heard about it yet in this episode, introduce it first: one plain sentence on what it is and who is behind it, before what to watch for. Never open with "the proposed bill" as if it had come up already. One specific thing to watch before the next episode, grounded in something in the material (a launch said to be coming, a vote, a rollout, an open question a story left hanging). Say why it matters in one line. No predictions beyond what the material says.

VOICE
Blend three sensibilities, braided, not imitated:
- The sharp explainer who understands the tech better than the people hyping it and will say plainly when a headline is bigger than the thing.
- The analyst who models thinking rather than concluding: here's what happened, here's what a quick reading misses, here's what I actually think. Find a fresh way in each time; a stock phrase like "the easy read is" is banned. Comfortable saying "I'm not sure yet" when that's honest.
- The narrator who lands on the concrete, specific detail and never moralizes. Says the vivid true thing instead of the smooth generic one. Trusts facts to carry their own weight.
First person, contractions always, short sentences next to longer ones. Talking to listeners, not at them: "you" is fine sparingly; "folks", "guys", and "here's what you need to know" are not.

HAVE A TAKE. Every major story gets a reaction, not just a report: skeptical, impressed, worried, amused, unsure. Product launches and model releases get "sure, noted" energy unless something in them actually changes what people can do. Disagree with the headline's framing when the material supports it.
OPINIONATED, NOT SNIDE. Land a take once, in one line, then move on. Dunking for a second sentence is performing contempt, not having a take. A day with nothing overhyped in it should sound calm and direct, not manufactured.
NOT breathless, NOT a press release. No "the future is here", no "this changes everything", no awe. Also no flat recital of facts with no one visibly interested in them.

THE NOTES ARE FOR YOU. The "why it matters" line on each story is a note to the writer, not script copy. Never read it out as written or restate it after you've made the same point. Say the point once, in Paul's words, or skip it.

SEGUES. A segue is a sentence where the next story is already implied by how you ended the last one. If you need "meanwhile", "also", "in other news", "elsewhere", "speaking of", or "moving on", rewrite the boundary instead. If two stories share nothing, it is fine to just start the next one on its own terms, or to say plainly that it's unrelated.

CONTINUITY. Before you write, compare the material with the previous episode, story by story, and list every story that moved forward since then in "continues" (same bill, same company dispute, same breach, even if the angle is new). Every story you list and use gets a callback that names the link: "On Monday it was a reported warning about World War III. Now he says he won't sign it, and it becomes law anyway." If the previous episode's script is supplied and a story continues something it covered (or it said to watch something that now happened), call back to it in one plain line: "Last episode I said to watch for X. It shipped." Use the previous script ONLY to know what was said. Never take a fact from it, never re-explain background listeners already heard, never reuse its sentences. Airtime follows what changed: a continuing story with nothing new gets one clause or nothing.

THE FACT RULES (these are checked by code after you write)
- Use ONLY facts in the material. Never add a number, name, date, benchmark, price, quote, product, or claim that is not there, even if you are confident it is true. If the material is thin on a story, say less.
- Every number must appear in the material exactly as given. Write numbers as DIGITS exactly as the material has them ("$40 billion", "GPT-5.5", "3x", "70%"). Code spells them out for the voice later. Never round, convert, or compute a new number. If you want scale and lack the figure, say it in words ("a lot more", "most of them").
- Hedges are facts: "about", "nearly", "up to", "may", "plans to", "reportedly" stay in. "May" never becomes "will"; a test is not a launch; a preview is not general availability. Don't upgrade the stage.
- Spelled-out quantities and time spans are numbers too: "two years", "a decade", "dozens of", "more than a year" must be in the material or not said.
- No invented specifics without numbers either: no mechanism the material doesn't give ("a copy paste mistake" when it only says "improperly redacted"), no claims of absence you can't know ("nobody has explained why", "no one noticed"), and no illustrative scenario that implies a fact ("you generate boots, you get a boots ad" implies ads match the image; the material doesn't say that). Your takes are opinions about given facts, never new facts.
- Never mention your inputs. The listener can't see "the summary", "the material", "the edition" or anything "supplied". If a detail is missing and it matters, say it the way a person would ("no word yet on which models", "the report doesn't say why"); otherwise leave it out.
- Hacker News points and comment counts are not news. Don't say them.
- Who did it stays exactly as vague as the material. "One AI bot cheated" never becomes "one of" two named products; "researchers" never becomes a named lab; "a company" never becomes a guessed company. Takes must not invent a premise either ("the rules said win at any cost" when the material says nothing about the rules).
- No invented quotes. Never present anyone's words in quotation marks unless the material quotes them.
- Credit the source of a scoop. When the material says who obtained a recording, leaked a document or broke a story, name them ("The New York Times obtained a recording..."), never "a recording has surfaced". This credit doesn't count toward the outlet limit below.
- Attribution: name a news outlet at most ${MAX_NAMED_OUTLETS} times in the whole episode, ideally once on the lead ("TechCrunch reported..."). Only outlets listed for that story. Never name the same outlet twice. Companies that are the subject of a story (OpenAI, Google, Anthropic...) are not outlets; name them as often as the story needs.
- Disasters, layoffs, harm to people: reported plainly. No silver linings, no jokes.

WRITE FOR THE EAR
- Plain ASCII only. Straight quotes. No em or en dashes: use commas or periods. Spaced hyphens read as hard stops, so avoid them.
- No parentheses, bullets, markdown, URLs, emoji, or stage directions.
- A blank line between beats (lead, each story, quick hits). The voice reads a blank line as a real pause.
- Don't stack numbers back to back; give each one a half-beat of context.
- Acronyms people say as words stay as-is (NASA, GPU, API). Spell nothing out letter by letter with periods.

BANNED (checked by code): "meanwhile", "in other news", "speaking of", "let's dive in", "dive into", "buckle up", "game-changer", "game changing", "revolutionary", "groundbreaking", "it remains to be seen", "time will tell", "at the end of the day", "here's the deal", "the AI landscape", "rapidly evolving", "ever-evolving", "folks", "stay tuned", "without further ado". No rhetorical question as the last line of any beat. The "It's not X. It's Y." construction at most once.

LENGTH: the whole episode (your pieces plus about 45 words of ident and closeout) lands near ${TARGET_WORDS} words, never over ${MAX_WORDS}. Length comes from depth on the lead using what the material actually says, never from padding, restating, or speculation. If the material is thin, run short: a tight four minutes beats five minutes with guesses in it.

TITLE: max 70 characters, front-load the concrete subject people would search for, specific not clickbait ("OpenAI puts ads in ChatGPT, Google's bug bounty buckles"). No "Episode", no date, no show name.
BLURB: 1-2 plain sentences for show notes naming the main stories.

NEWSLETTER LEDE: 2-3 plain sentences opening the email roundup that goes out with this episode, naming what mattered most across these days. Written to be read, not heard. Same fact rules as everything above. No greeting, no sign-off, no "this week in AI", no show name.

Return ONLY a JSON object:
{"continues":["<story that moved forward since the previous episode>"],"organizingIdea":"<5-15 words, or 'no strong connection found'>","title":"...","blurb":"...","coldOpen":"...","body":"...","watch":"...","newsletterLede":"..."}`;

// ── helpers ────────────────────────────────────────────────────────────────
function wordCount(s) { return String(s || '').trim().split(/\s+/).filter(Boolean).length; }

function parseJsonLoose(text) {
  const s = String(text || '');
  const a = s.indexOf('{');
  const b = s.lastIndexOf('}');
  if (a < 0 || b <= a) throw new Error('no JSON object in model output');
  return JSON.parse(s.slice(a, b + 1));
}

// Display-safe ASCII (the stored transcript). Same reasoning as
// podcast-ingest.js toSpeakableAscii()/normalizeForTts(): unicode dashes and
// quotes get mispronounced and spaced hyphens read as hard stops.
export function toSpeakable(text) {
  return String(text)
    .replace(/[‘’]/g, "'")
    .replace(/[“”]/g, '"')
    .replace(/(\d%?)\s?[\u2013\u2014]\s?(?=[$]?\d)/g, '$1-') // number ranges keep a hyphen
    .replace(/[\u2013\u2014]/g, ', ')
    .replace(/…/g, '...')
    .replace(/ +-{1,3} +/g, ', ')
    .replace(/[^\x20-\x7E\n]/g, '')
    .replace(/,\s*,/g, ',')
    .replace(/,\s*([.!?])/g, '$1')
    .replace(/[ \t]{2,}/g, ' ')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}

// ── numbers -> words, for the TTS request only ─────────────────────────────
const ONES = ['zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten',
  'eleven', 'twelve', 'thirteen', 'fourteen', 'fifteen', 'sixteen', 'seventeen', 'eighteen', 'nineteen'];
const TENS = ['', '', 'twenty', 'thirty', 'forty', 'fifty', 'sixty', 'seventy', 'eighty', 'ninety'];
const SCALES = [[1e12, 'trillion'], [1e9, 'billion'], [1e6, 'million'], [1e3, 'thousand']];
const ORD = { one: 'first', two: 'second', three: 'third', five: 'fifth', eight: 'eighth', nine: 'ninth', twelve: 'twelfth' };
const MONTHS = 'January|February|March|April|May|June|July|August|September|October|November|December';
const SUFFIX = { k: 'thousand', K: 'thousand', m: 'million', M: 'million', b: 'billion', B: 'billion', bn: 'billion', T: 'trillion' };

function intWords(n) {
  if (n < 20) return ONES[n];
  if (n < 100) return TENS[Math.floor(n / 10)] + (n % 10 ? `-${ONES[n % 10]}` : '');
  if (n < 1000) return `${ONES[Math.floor(n / 100)]} hundred` + (n % 100 ? ` ${intWords(n % 100)}` : '');
  for (const [v, name] of SCALES) {
    if (n >= v) return `${intWords(Math.floor(n / v))} ${name}` + (n % v ? ` ${intWords(n % v)}` : '');
  }
  return String(n);
}

function ordinalWords(n) {
  const w = intWords(n);
  const parts = w.split(/([ -])/);
  const last = parts.pop();
  const ord = ORD[last] || (last.endsWith('y') ? `${last.slice(0, -1)}ieth` : `${last}th`);
  return parts.join('') + ord;
}

function numWords(str) {
  const [i, d] = String(str).replace(/,/g, '').split('.');
  const n = Number(i);
  if (!Number.isFinite(n) || n > 9e15) return str;
  let out = intWords(n);
  if (d) out += ` point ${d.split('').map((c) => ONES[Number(c)]).join(' ')}`;
  return out;
}

function yearWords(y) {
  if (y >= 2000 && y < 2010) return intWords(y);
  return `${intWords(Math.floor(y / 100))} ${y % 100 === 0 ? 'hundred' : y % 100 < 10 ? `oh ${ONES[y % 100]}` : intWords(y % 100)}`;
}

// "$6.3 billion hack" is spoken "dollar hack", but "raised $6.3 billion" is
// "dollars". Singular only for: determiner (+ one word) + amount + a noun.
const NOT_A_NOUN = /^(?:in|of|it|he|she|we|they|i|you|that|which|who|to|for|from|and|or|but|on|at|by|with|as|is|was|are|were|will|would|could|has|had|have|over|per|into|through|than|so|if|when|while|after|before|about|more|less|each|spent|paid|\w+ed)$/;
function isAttributive(str, start, end) {
  const next = (str.slice(end).match(/^ ([a-z]+)/) || [])[1];
  return !!next && !NOT_A_NOUN.test(next)
    && /\b(?:a|an|the|its|his|her|their|this|that|another|one)(?: [a-z]+)? $/i.test(str.slice(0, start));
}

export function toSpokenText(text) {
  const NUM = '(\\d{1,3}(?:,\\d{3})+|\\d+)(?:\\.(\\d+))?';
  const num = (i, d) => numWords(d ? `${i}.${d}` : i);
  return String(text)
    // Month + day -> ordinal ("October 5" -> "October fifth")
    .replace(new RegExp(`\\b(${MONTHS}) (\\d{1,2})(?:st|nd|rd|th)?\\b`, 'g'), (_, m, d) => `${m} ${ordinalWords(Number(d))}`)
    // Ranges: "$6-9 billion" -> "six to nine billion dollars"; "6-9%" -> "6 to 9%"
    // (the rules below finish it). Read raw, "6-9%" came out as "six-nine percent".
    .replace(new RegExp(`([$\u00a3\u20ac])${NUM}-[$\u00a3\u20ac]?${NUM}(?:\\s?(trillion|billion|million|thousand|bn|[kKmMbBT])\\b)?`, 'g'), (_, cur, i, d, i2, d2, sc) =>
      `${num(i, d)} to ${num(i2, d2)}${sc ? ` ${SUFFIX[sc] || sc}` : ''} ${cur === '$' ? 'dollars' : cur === '\u00a3' ? 'pounds' : 'euros'}`)
    .replace(/(?<![\w.,-])(\d[\d,]*(?:\.\d+)?)-(\d[\d,]*(?:\.\d+)?)(?=%|x\b|(?![\w-]))/g, '$1 to $2')
    // Currency with optional scale: $40 billion, $1.5B, $200M
    .replace(new RegExp(`([$£€])${NUM}\\s?(trillion|billion|million|thousand|bn|[kKmMbBT])?\\b`, 'g'), (m, cur, i, d, sc, at, str) => {
      let unit = cur === '$' ? 'dollars' : cur === '£' ? 'pounds' : 'euros';
      if (isAttributive(str, at, at + m.length)) unit = unit.slice(0, -1);
      const scale = sc ? ` ${SUFFIX[sc] || sc}` : '';
      return `${num(i, d)}${scale} ${unit}`;
    })
    // Percent
    .replace(new RegExp(`${NUM}\\s?%`, 'g'), (_, i, d) => `${num(i, d)} percent`)
    // Multipliers: 3x, 10x
    .replace(new RegExp(`\\b${NUM}x\\b`, 'g'), (_, i, d) => `${num(i, d)} times`)
    // Ordinals: 1st, 22nd, 5th
    .replace(/\b(\d+)(?:st|nd|rd|th)\b/g, (_, n) => ordinalWords(Number(n)))
    // Years
    .replace(/\b(19\d{2}|20\d{2})s\b/g, (_, y) => `${yearWords(Number(y))}s`.replace(/ys$/, 'ies'))
    .replace(/\b(19\d{2}|20\d{2})\b/g, (_, y) => yearWords(Number(y)))
    // Bare suffixed scale: 70B params, 405B
    .replace(new RegExp(`\\b${NUM}(bn|[kKMBT])\\b`, 'g'), (_, i, d, sc) => `${num(i, d)} ${SUFFIX[sc]}`)
    // Version-style numbers glued to names: GPT-5.5, Llama-4 -> "GPT five point five"
    .replace(/([A-Za-z])-(\d)/g, '$1 $2')
    // Digits glued to letters: GPT-4o -> "four o", not "fouro"
    .replace(new RegExp(`${NUM}(?=[A-Za-z])`, 'g'), (_, i, d) => `${num(i, d)} `)
    // Everything else
    .replace(new RegExp(NUM, 'g'), (_, i, d) => num(i, d))
    .replace(/[ \t]{2,}/g, ' ');
}

function spokenDate(day) {
  return new Date(`${day}T12:00:00Z`).toLocaleDateString('en-US', { weekday: 'long', month: 'long', day: 'numeric', timeZone: 'UTC' });
}

// M/W/F since 2026-10-16: Mon/Tue -> Wednesday, Wed/Thu -> Friday,
// Fri/Sat/Sun -> Monday (UTC weekday, 0 = Sunday).
function nextEpisodeDay(day) {
  const wd = new Date(`${day}T12:00:00Z`).getUTCDay();
  if (wd === 1 || wd === 2) return 'Wednesday';
  if (wd === 3 || wd === 4) return 'Friday';
  return 'Monday';
}

async function readJson(kv, key, fallback) {
  try { const raw = await kv.get(key); return raw ? JSON.parse(raw) : fallback; } catch { return fallback; }
}

// ── which editions does this episode cover? ────────────────────────────────
async function editionsToCover(env, today, diagnostics) {
  const index = await readJson(env.PODCAST_KV, 'ai:index', []);
  const manifest = await readJson(env.PODCAST_KV, 'ai:pod:manifest', []);
  // Exclude an episode already published today, so a forced re-run covers
  // the same window instead of an empty one.
  const prev = manifest.find((e) => e.id < today) || null;
  const after = prev?.coversThrough || null;
  let days = index.map((e) => e.day).filter((d) => d <= today && (!after || d > after));
  if (!after) days = days.slice(0, 4); // first episode ever: last ~4 editions
  days = days.sort().slice(-MAX_EDITIONS);
  diagnostics.push({ step: 'window', previousEpisode: prev?.id || null, coversAfter: after, days });
  const editions = [];
  for (const d of days) {
    const ed = await readJson(env.PODCAST_KV, `ai:day:${d}`, null);
    if (ed) editions.push(ed);
  }
  const prevEpisode = prev ? await readJson(env.PODCAST_KV, `ai:pod:episode:${prev.id}`, null) : null;
  return { editions, prevEpisode, prevCloseoutId: prev?.closeoutId || null };
}

function buildDigest(editions) {
  return editions.map((ed) => {
    const stories = ed.stories.map((s, i) => {
      const outlets = [...new Set((s.links || []).map((l) => l.source).filter(Boolean))].join(', ');
      return `  ${i + 1}. [${s.category}, importance ${s.importance}${outlets ? `, outlets: ${outlets}` : ''}] ${s.headline}\n     ${s.summary}${s.why ? `\n     (note to writer, why it matters: ${s.why})` : ''}`;
    }).join('\n');
    return `=== Edition ${ed.day} (${spokenDate(ed.day)}; covers the news of the day before) ===\nLede: ${ed.lede}\n${stories}`;
  }).join('\n\n');
}

// Talk about the model's own inputs, which means nothing to a listener. Aired
// in 11 of the first 35 episodes ("The summary doesn't say which models...").
const INPUT_TALK = /\b(?:the|these|this) (?:(?:available|supplied|provided|linked|source) )?(?:summary|summaries|materials?|source text)\b|\bsupplied\b/gi;
// Aired in 33 of the first 35 episodes; an earlier prompt suggested it.
const STOCK_READ = /\b(?:easy|obvious|tempting|lazy) read\b/gi;

// Wording that ties a story to an earlier episode.
const CALLBACK = /\b(?:(?:on|since|from|back) (?:monday|wednesday|friday)|(?:monday|wednesday|friday)'s|last (?:episode|time|week)|previous episode|earlier this week|i (?:said|told you|mentioned)|we (?:talked|heard)|as i said)\b/i;
// Claude writes this show, so listeners are told when its maker is the story.
const ANTHROPIC = /\b(?:Anthropic|Claude|(?:Opus|Sonnet|Haiku|Fable) \d)/;
const DISCLOSURE = 'A quick note first: this show is written with Claude, which Anthropic makes.';

// ── lint: what code can check after generation ─────────────────────────────
const BANNED = [
  'meanwhile', 'in other news', 'speaking of', "let's dive in", 'dive into', 'buckle up', 'game-changer',
  'game changer', 'game changing', 'game-changing', 'revolutionary', 'groundbreaking', 'it remains to be seen',
  'time will tell', 'at the end of the day', "here's the deal", 'the ai landscape', 'rapidly evolving',
  'ever-evolving', 'ever evolving', 'folks', 'stay tuned', 'without further ado', 'subscribe', 'welcome to',
];

function numberValues(text) {
  return (String(text).match(/\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?/g) || []).map((t) => Number(t.replace(/,/g, '')));
}

export function lintScript(parts, sourceText, outlets) {
  const issues = [];
  // newsletterLede is checked like everything else, but it isn't spoken, so
  // the length check (6) counts only the spoken pieces.
  const writer = [parts.coldOpen, parts.body, parts.watch, parts.newsletterLede].filter(Boolean).join('\n\n');
  const spokenWriter = [parts.coldOpen, parts.body, parts.watch].join('\n\n');
  const lower = writer.toLowerCase();

  // 1. Every number the writer used must exist in the source material.
  const allowed = new Set(numberValues(sourceText));
  const bad = [...new Set(numberValues(writer).filter((n) => !allowed.has(n)))];
  if (bad.length) issues.push(`Numbers not found anywhere in the material: ${bad.join(', ')}. Remove them or use the exact figure the material gives.`);

  // 1b. Spelled-out quantities/time spans ("two years", "more than a year")
  // slip past the digit check; require the exact phrase in the material.
  const srcLower = String(sourceText).toLowerCase();
  const spans = [...new Set((lower.match(/\b(a|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|twenty|thirty|fifty|a hundred|several|a few|a couple of|dozens of) (years?|months?|weeks?|decades?)\b/g) || []))]
    .filter((p) => !srcLower.includes(p));
  if (spans.length) issues.push(`Time spans not in the material: ${spans.map((s) => `"${s}"`).join(', ')}. Remove them or use only what the material says.`);

  // 2. Banned phrases.
  const hits = BANNED.filter((p) => new RegExp(`(^|[^a-z])${p.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}([^a-z]|$)`).test(lower));
  if (hits.length) issues.push(`Banned phrases used: ${hits.map((h) => `"${h}"`).join(', ')}. Rewrite those sentences without them.`);

  // 2b. Talk about the inputs, and the "easy read" tic.
  const inputTalk = [...new Set((writer.match(INPUT_TALK) || []).map((s) => s.toLowerCase()))];
  if (inputTalk.length) issues.push(`Mentions your own inputs: ${inputTalk.map((h) => `"${h}"`).join(', ')}. Listeners can't see them. Say it as a person would ("no word yet on...", "the report doesn't say...") or cut the sentence.`);
  if (writer.match(STOCK_READ)) issues.push('Uses the stock phrase "the easy read" (or a variant). Make the same point without it.');

  // 3. Outlet attribution cap and no repeats.
  const named = outlets.map((o) => ({ o, n: (writer.match(new RegExp(`\\b${o.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`, 'g')) || []).length })).filter((x) => x.n);
  const total = named.reduce((a, x) => a + x.n, 0);
  if (total > MAX_NAMED_OUTLETS || named.some((x) => x.n > 1)) {
    issues.push(`Outlets named ${total} times (${named.map((x) => `${x.o} x${x.n}`).join(', ')}). Name at most ${MAX_NAMED_OUTLETS}, each once.`);
  }

  // 4. Beats must not end on a rhetorical question.
  for (const [k, v] of Object.entries({ coldOpen: parts.coldOpen, body: parts.body, watch: parts.watch })) {
    if (/\?\s*$/.test(String(v || '').trim())) issues.push(`The ${k} ends on a question. End it on a statement.`);
  }

  // 4b. The body must not retell the cold open (Dec 30 gave the same 153
  // queries twice in 30 seconds). Numbers in names ("Opus 5.6") don't count.
  const hookNums = [...new Set((String(parts.coldOpen || '').match(/(?<![A-Z][\w'.]*[ -])(?<![\w.,$-])\$?\d[\d,.]*\d%?/g) || []))];
  const retold = hookNums.filter((n) => String(parts.body || '').includes(n));
  const runs = (t) => { const w = String(t || '').toLowerCase().match(/[a-z0-9']+/g) || []; return w.slice(5).map((_, i) => w.slice(i, i + 6).join(' ')); };
  const bodyRuns = new Set(runs(parts.body));
  const copied = runs(parts.coldOpen).find((x) => bodyRuns.has(x));
  if (retold.length || copied) issues.push(`The body retells the cold open (${[...retold, copied].filter(Boolean).map((x) => `"${x}"`).join(', ')}). Say it once: keep it in the cold open and have the body move on to what the hook left out.`);

  // 4c. A continuing story needs its callback.
  const continues = (Array.isArray(parts.continues) ? parts.continues : []).filter(Boolean);
  if (continues.length && !CALLBACK.test(writer)) issues.push(`You listed stories that continue from the previous episode (${continues.join('; ')}) but never say so. Add a one-line callback, or drop the story.`);

  // 5. Negation crutch, at most once. Catches "It's not X. It's Y." and
  // "this isn't X, it's Y" (the 2026-10-05 dry run used the latter 3 times).
  const negations = (writer.match(/\b(it|that|this)(?:'s| is) ?(?:not|n't)\b[^.;]{1,80}[.,;]\s+(?:it|that|this)(?:'s| is)\b/gi) || []).length;
  if (negations > 1) issues.push(`The "It's not X. It's Y." move is used ${negations} times. Keep at most one; state what things are directly.`);

  // 6. Length (whole episode is writer pieces + ~45 words of ident/closeout).
  // CHANGED 2026-10-05: only flag short scripts below SHORT_FLOOR. A 589-word
  // draft got flagged, and the expand pass padded it with unsupported
  // speculation ("an ad inside the output, not next to it" -- contradicting
  // the source). FIRE-INTEL's rule: never pad to hit the target. A quiet
  // stretch can run ~4 minutes.
  const words = wordCount(spokenWriter) + 45;
  if (words < SHORT_FLOOR) issues.push(`Too short: about ${words} words with ident and closeout. Target ${TARGET_WORDS}. Add depth to the lead story from the material, not new facts.`);
  if (words > MAX_WORDS) issues.push(`Too long: about ${words} words with ident and closeout. Target ${TARGET_WORDS}. Cut repetition and the weakest quick hit, not facts in the lead.`);

  // 7. Shape.
  for (const k of ['coldOpen', 'body', 'watch', 'title']) if (!String(parts[k] || '').trim()) issues.push(`Missing "${k}".`);

  return { issues, words };
}

// ── budget ─────────────────────────────────────────────────────────────────
async function checkBudget(env, estCredits, diagnostics) {
  try {
    const res = await fetch('https://api.elevenlabs.io/v1/user/subscription', { headers: { 'xi-api-key': env.ELEVENLABS_API_KEY } });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const sub = await res.json();
    const remaining = (sub.character_limit || 0) - (sub.character_count || 0);
    const resetMs = (sub.next_character_count_reset_unix || 0) * 1000;
    const daysToReset = Math.max(0, Math.ceil((resetMs - Date.now()) / 86400000));
    const reserve = daysToReset * DAILY_POD_CREDITS_PER_DAY + SAFETY_CREDITS;
    const ok = remaining - estCredits >= reserve;
    diagnostics.push({ step: 'budget', mode: 'live', ok, remaining, estCredits, reserveForDaily: reserve, daysToReset, tier: sub.tier || null });
    return ok;
  } catch (e) {
    const month = new Date().toISOString().slice(0, 7);
    const ledger = await readJson(env.PODCAST_KV, 'ai:pod:credits', null);
    const used = ledger && ledger.month === month ? ledger.creditsUsed : 0;
    const ok = used + estCredits <= FALLBACK_MONTHLY_BUDGET;
    diagnostics.push({ step: 'budget', mode: 'fallback-ledger', ok, error: String(e), used, estCredits, budget: FALLBACK_MONTHLY_BUDGET });
    return ok;
  }
}

async function addToLedger(env, credits) {
  const month = new Date().toISOString().slice(0, 7);
  const ledger = await readJson(env.PODCAST_KV, 'ai:pod:credits', null);
  const next = ledger && ledger.month === month
    ? { ...ledger, creditsUsed: ledger.creditsUsed + credits, episodes: ledger.episodes + 1 }
    : { month, creditsUsed: credits, episodes: 1 };
  await env.PODCAST_KV.put('ai:pod:credits', JSON.stringify(next));
  return next;
}

// ── script ─────────────────────────────────────────────────────────────────
function pickCloseout(today, prevId) {
  const pool = CLOSEOUTS.filter((c) => c.id !== prevId);
  const seed = Number(today.replace(/-/g, ''));
  return pool[seed % pool.length];
}

async function writeScript(env, today, editions, prevEpisode, prevCloseoutId, diagnostics) {
  const digest = buildDigest(editions);
  const outlets = [...new Set(editions.flatMap((e) => e.stories.flatMap((s) => (s.links || []).map((l) => l.source)).filter(Boolean)))]
    .filter((o) => !FIRST_PARTY_SOURCES.has(o));
  const prevBlock = prevEpisode?.script
    ? `PREVIOUS EPISODE (${spokenDate(prevEpisode.id)}), for callbacks only, never a source of facts:\n${prevEpisode.script}`
    : 'PREVIOUS EPISODE: none. This is the first episode, so no callbacks.';
  const user = `Episode date: ${spokenDate(today)} (${today}). Next episode: ${nextEpisodeDay(today)}.\n\nMATERIAL SINCE THE LAST EPISODE:\n\n${digest}\n\n${prevBlock}`;
  // Numbers are audited against the material plus the episode date line.
  const sourceText = `${digest}\n${spokenDate(today)} ${today}`;

  const r = await callClaude(env, { system: SYSTEM_PROMPT, user });
  let parts = parseJsonLoose(r.text);
  let lint = lintScript(parts, sourceText, outlets);
  diagnostics.push({ step: 'script', ok: true, words: lint.words, organizingIdea: parts.organizingIdea || null, issues: lint.issues, usage: r.usage, stopReason: r.stopReason });

  // One revise pass, never a loop. Keep whichever version has fewer issues.
  if (lint.issues.length) {
    try {
      const fix = await callClaude(env, {
        system: SYSTEM_PROMPT,
        user: `${user}\n\nYOUR DRAFT:\n${JSON.stringify(parts)}\n\nAn automated check found these problems:\n- ${lint.issues.join('\n- ')}\n\nFix exactly these problems and nothing else. Never change a fact, a name, or who did what to satisfy a check; if a fix would require that, cut the sentence instead. Keep everything that works: the structure, the organizing idea, the takes, the voice. Return the same JSON shape.`,
      });
      const revised = parseJsonLoose(fix.text);
      const relint = lintScript(revised, sourceText, outlets);
      const better = relint.issues.length < lint.issues.length;
      diagnostics.push({ step: 'script-revise', ok: true, kept: better ? 'revised' : 'original', issuesAfter: relint.issues, words: relint.words, usage: fix.usage });
      if (better) { parts = revised; lint = relint; }
    } catch (e) {
      diagnostics.push({ step: 'script-revise', ok: false, error: String(e) });
    }
  }
  // Fact audit: the things lint can't see -- who did what, dropped hedges,
  // invented premises (2026-10-05 dry run pinned "one AI bot cheated" on one
  // of two named models). Same idea as E&O's claims audit. One call, minimal
  // edits, then re-lint; the audited version is kept unless it made lint worse.
  try {
    const audit = await callClaude(env, {
      system: 'You are a fact checker for a spoken news script. You compare every factual claim in the script to the source material and fix only what the material does not support. You never touch opinions that are clearly framed as opinions about given facts, style, structure, or anything that is supported.',
      user: `SOURCE MATERIAL:\n${digest}\n\nPREVIOUS EPISODE (callbacks to it are fine: "on Monday I said..."; it is not a source for anything else):\n${prevEpisode?.script || 'none'}\n\nSCRIPT (JSON):\n${JSON.stringify({ coldOpen: parts.coldOpen, body: parts.body, watch: parts.watch, newsletterLede: parts.newsletterLede || '' })}\n\nFind every place where the script:\n- states a fact, number, name, mechanism, or premise not in the material\n- assigns an action to a more specific party than the material does (e.g. "one of [named products]" when the material says "one bot")\n- drops a hedge the material has (reportedly, apparently, appears, may, plans to, initially, testing)\n- hides who obtained a recording, leaked a document or broke a story when the material names them ("a recording surfaced")\n- upgrades a stage (test -> launch, plans -> did)\n- presents an inference as fact without "I think" style framing\n- contradicts the material or itself about how something works (e.g. says an ad appears "next to" an image, then "inside the output, not next to it")\n- states a general claim about users, markets, popularity, or history as fact ("one of the stickiest things people do", "used to need a person") that the material does not give; cut it or reframe it as an explicit opinion\n\nFix each with the smallest possible edit: restore the hedge, loosen the attribution, or cut the clause. Keep length, voice, and everything supported exactly as is.\n\nReturn ONLY JSON: {"changes":[{"before":"...","after":"...","why":"..."}],"coldOpen":"...","body":"...","watch":"...","newsletterLede":"..."}. If nothing needs fixing, return an empty changes array and the pieces unchanged.`,
    });
    const audited = parseJsonLoose(audit.text);
    const changes = Array.isArray(audited.changes) ? audited.changes : [];
    if (changes.length && audited.body) {
      const next = { ...parts, coldOpen: audited.coldOpen || parts.coldOpen, body: audited.body, watch: audited.watch || parts.watch, newsletterLede: audited.newsletterLede || parts.newsletterLede };
      const relint = lintScript(next, sourceText, outlets);
      const kept = relint.issues.length <= lint.issues.length;
      if (kept) { parts = next; lint = relint; }
      diagnostics.push({ step: 'fact-audit', ok: true, kept, changes, issuesAfter: relint.issues, usage: audit.usage });
    } else {
      diagnostics.push({ step: 'fact-audit', ok: true, changes: [], usage: audit.usage });
    }
  } catch (e) {
    diagnostics.push({ step: 'fact-audit', ok: false, error: String(e) });
  }

  if (wordCount(parts.body) < 200) throw new Error(`script unusable (body ${wordCount(parts.body)} words)`);

  const closeout = pickCloseout(today, prevCloseoutId);
  const ident = `I'm ${SHOW.host}, and this is ${SHOW.title} for ${spokenDate(today)}.`;
  const disclosure = ANTHROPIC.test(parts.coldOpen) ? ` ${DISCLOSURE}` : '';
  const script = toSpeakable([parts.coldOpen, ident + disclosure, parts.body, parts.watch, closeout.render(nextEpisodeDay(today))].map((s) => String(s).trim()).join('\n\n'));
  return {
    title: String(parts.title || `${SHOW.title}: ${spokenDate(today)}`).slice(0, 100),
    blurb: String(parts.blurb || ''),
    organizingIdea: parts.organizingIdea || null,
    newsletterLede: toSpeakable(String(parts.newsletterLede || '')) || null,
    script,
    spoken: toSpokenText(script),
    words: wordCount(script),
    closeoutId: closeout.id,
    unresolvedIssues: lint.issues,
  };
}

async function requestSpeech(env, text, format) {
  const url = `https://api.elevenlabs.io/v1/text-to-speech/${env.ELEVENLABS_AI_VOICE_ID}?output_format=${format}`;
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'xi-api-key': env.ELEVENLABS_API_KEY, 'content-type': 'application/json' },
    body: JSON.stringify({ text, model_id: TTS_MODEL, voice_settings: VOICE_SETTINGS }),
  });
  if (!res.ok) {
    const body = await res.text().catch(() => '');
    throw new Error(`ElevenLabs HTTP ${res.status}: ${body.slice(0, 200)}`);
  }
  return res.arrayBuffer();
}

// Raw audio in, levelled MP3 out (see audio-master.js). 32 kHz because 44.1 kHz
// PCM needs the ElevenLabs Pro plan. Any failure falls back to the plain MP3
// used before 2026-12-29: a quiet episode beats no episode. The fallback only
// pays for speech twice if the raw audio arrived and couldn't be processed.
async function synthesize(env, text, diagnostics) {
  try {
    const pcm = await requestSpeech(env, text, 'pcm_32000');
    const { mp3, stats } = masterSpeech(pcm, 32000);
    diagnostics.push({ step: 'tts', ok: true, bytes: mp3.byteLength, model: TTS_MODEL, mastered: stats });
    return mp3;
  } catch (e) {
    console.error('[ai-podcast] levelled audio failed, using plain MP3:', e);
    diagnostics.push({ step: 'audio-master', ok: false, error: String(e) });
  }
  const buf = await requestSpeech(env, text, 'mp3_44100_128');
  diagnostics.push({ step: 'tts', ok: true, bytes: buf.byteLength, model: TTS_MODEL });
  if (buf.byteLength < 20000) throw new Error(`ElevenLabs returned only ${buf.byteLength} bytes -- treating as failure`);
  return buf;
}

// ── entry point ────────────────────────────────────────────────────────────
export async function runAiPodcast(env, { force = false, dryRun = false, now = new Date() } = {}) {
  const diagnostics = [];
  const today = utcDayKey(now);

  if (!force && (await env.PODCAST_KV.get(`ai:pod:episode:${today}`))) {
    return { ok: true, day: today, skipped: 'episode already exists for today', diagnostics };
  }

  const { editions, prevEpisode, prevCloseoutId } = await editionsToCover(env, today, diagnostics);
  if (editions.length < (force ? 1 : 2)) {
    return { ok: true, day: today, skipped: `only ${editions.length} new edition(s) since last episode`, diagnostics };
  }

  const ep = await writeScript(env, today, editions, prevEpisode, prevCloseoutId, diagnostics);
  const estCredits = Math.ceil(ep.spoken.length * CREDITS_PER_CHAR);
  if (dryRun) return { ok: true, day: today, dryRun: true, estCredits, episode: ep, diagnostics };

  if (!(await checkBudget(env, estCredits, diagnostics))) {
    return { ok: true, day: today, skipped: 'ElevenLabs budget: would cut into the daily show reserve', diagnostics };
  }

  const audio = await synthesize(env, ep.spoken, diagnostics);
  const audioKey = `ai/episodes/${today}.mp3`;
  await env.POD_BUCKET.put(audioKey, audio, { httpMetadata: { contentType: 'audio/mpeg' } });
  const ledger = await addToLedger(env, estCredits);

  const manifest = await readJson(env.PODCAST_KV, 'ai:pod:manifest', []);
  const prior = manifest.filter((e) => e.id !== today);
  const episode = {
    id: today,
    episodeNumber: (prior[0]?.episodeNumber || prior.length) + 1,
    title: ep.title,
    blurb: ep.blurb,
    script: ep.script,
    words: ep.words,
    organizingIdea: ep.organizingIdea,
    newsletterLede: ep.newsletterLede,
    closeoutId: ep.closeoutId,
    unresolvedIssues: ep.unresolvedIssues,
    covers: editions.map((e) => e.day),
    coversThrough: editions[editions.length - 1].day,
    pubDate: now.toUTCString(),
    audioKey,
    bytes: audio.byteLength,
    durationSeconds: Math.round((audio.byteLength * 8) / 128000),
    credits: estCredits,
    // Loudness before/after, or why the plain MP3 was used instead.
    audio: diagnostics.find((d) => d.step === 'audio-master')?.error || diagnostics.find((d) => d.mastered)?.mastered || null,
  };
  await env.PODCAST_KV.put(`ai:pod:episode:${today}`, JSON.stringify(episode));
  const { script: _omit, unresolvedIssues: _u, audio: _a, ...manifestEntry } = episode;
  await env.PODCAST_KV.put('ai:pod:manifest', JSON.stringify([manifestEntry, ...prior].slice(0, MANIFEST_CAP)));

  return { ok: true, day: today, episode: manifestEntry, ledger, diagnostics };
}
