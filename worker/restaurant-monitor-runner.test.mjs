import assert from "node:assert/strict";
import { runRestaurantWebsiteMonitor } from "./restaurant-monitor-runner.mjs";
import { findRestaurantChanges } from "./restaurant-monitor.mjs";
import { selectMonitorShard, getMonitorShardIndex, getExpectedMonitorCron } from "./restaurant-monitor-sharding.mjs";

// Every source is assigned exactly once across 40 shards.
for (const total of [0, 1, 41, 100, 150, 500, 1000, 5000]) {
  const sources = Array.from({ length: total }, (_, id) => ({ id }));
  const shards = Array.from({ length: 40 }, (_, shard) => selectMonitorShard(sources, shard, 40));
  const flattened = shards.flat().map(item => item.id);
  assert.equal(flattened.length, total, `all ${total} sources must be assigned`);
  assert.equal(new Set(flattened).size, total, `no source may be assigned twice for ${total} sources`);
  assert.deepEqual([...flattened].sort((a,b) => a-b), sources.map(item => item.id));
  assert.ok(Math.max(0, ...shards.map(items => items.length)) <= Math.ceil(total / 40));
}
assert.throws(() => selectMonitorShard([], -1, 40), /Ungültige/);
assert.throws(() => selectMonitorShard([], 0, 0), /Ungültige/);

// Primary 06:00 and recovery 07:00 windows map exactly 40 local minutes to shard IDs 0..39.
for (const [date, utcStart, cron] of [
  ["2026-11-18", "05:00:00Z", "0-39 5 * * *"], // 06:00 CET
  ["2027-07-18", "04:00:00Z", "0-39 4 * * *"], // 06:00 CEST
  ["2026-11-18", "06:00:00Z", "0-39 6 * * *"], // 07:00 CET recovery
  ["2027-07-18", "05:00:00Z", "0-39 5 * * *"]  // 07:00 CEST recovery
]) {
  const slots = Array.from({ length: 40 }, (_, minute) => {
    const instant = new Date(date + "T" + utcStart);
    instant.setUTCMinutes(instant.getUTCMinutes() + minute);
    assert.equal(getExpectedMonitorCron(instant), cron);
    return getMonitorShardIndex(instant);
  });
  assert.deepEqual(slots, Array.from({ length: 40 }, (_, index) => index));
  assert.equal(new Set(slots).size, 40);
  const before = new Date(date + "T" + utcStart);
  before.setUTCMinutes(before.getUTCMinutes() - 1);
  const after = new Date(date + "T" + utcStart);
  after.setUTCMinutes(after.getUTCMinutes() + 40);
  assert.equal(getMonitorShardIndex(before), -1);
  assert.equal(getMonitorShardIndex(after), -1);
}
assert.equal(getMonitorShardIndex("2026-11-18T04:00:00Z"), -1);
assert.equal(getMonitorShardIndex("2027-07-18T06:00:00Z"), -1); // 08:00 CEST remains outside both windows
assert.equal(getMonitorShardIndex(new Date("invalid")), -1);

function makeDb() {
  const snapshots = new Map();
  const proposals = new Map();
  const key = (id, url) => id + "|" + url;
  const result = rows => ({ results: [{ response: { result: { rows } } }] });
  const cell = value => ({ value: String(value ?? "") });
  const db = async (sql, args = [], wantRows = false) => {
    const values = args.map(item => item?.value ?? "");
    if (sql.startsWith("SELECT content_hash")) {
      const item = snapshots.get(key(values[0], values[1]));
      return result(item ? [[cell(item.hash), cell(item.data), cell(item.text)]] : []);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO restaurant_change_proposals")) {
      const stored = sql.includes("VALUES (?, 'website_text'")
        ? [values[0], "website_text", ...values.slice(1)]
        : values;
      const proposalKey = stored.join("|");
      if (!proposals.has(proposalKey)) proposals.set(proposalKey, stored);
      return result([]);
    }
    if (sql.includes("INSERT INTO restaurant_site_snapshots")) {
      snapshots.set(key(values[0], values[1]), {
        hash: values[3], data: values[4], text: values[5]
      });
      return result([]);
    }
    throw new Error("Unerwartete SQL-Abfrage: " + sql);
  };
  return { db, snapshots, proposals };
}

const dbState = makeDb();
let contactHtml = '<html><body><h1>Kontakt</h1><p>Telefon: 08022 111111</p><p>E-Mail: info@example.de</p></body></html>';
let homeHtml = '<html><body><h1>Gasthof am See</h1><a href="/kontakt">Kontakt</a><a href="/speisekarte.pdf">Speisekarte</a><a href="https://fremd.example/">Extern</a></body></html>';
const fetchImpl = async url => new Response(
  String(url).endsWith("/kontakt") ? contactHtml : homeHtml,
  { status: 200, headers: { "Content-Type": "text/html; charset=utf-8" } }
);
const restaurants = [{ id: 7, name: "Gasthof am See", website: "https://restaurant.example/" }];

const progressUpdates = [];
const progressState = makeDb();
const progressReport = await runRestaurantWebsiteMonitor({
  db: progressState.db, restaurants, fetchImpl,
  onProgress: progress => progressUpdates.push(progress)
});
assert.equal(progressReport.pages, 2);
assert.ok(progressUpdates.length >= 2);
assert.equal(progressUpdates.at(-1).completed, 1);
assert.equal(progressUpdates.at(-1).total, 1);
assert.equal(progressUpdates.at(-1).pages, 2);

const baseline = await runRestaurantWebsiteMonitor({ db: dbState.db, restaurants, fetchImpl });
assert.equal(baseline.pages, 2);
assert.equal(baseline.baselines, 2);
assert.equal(baseline.proposals, 0);
assert.equal(dbState.proposals.size, 0);

const unchanged = await runRestaurantWebsiteMonitor({ db: dbState.db, restaurants, fetchImpl });
assert.equal(unchanged.proposals, 0);

contactHtml = '<html><body><h1>Kontakt</h1><p>Telefon: 08022 222222</p><p>E-Mail: info@example.de</p><p>Neue Telefonnummer ab sofort</p></body></html>';
const changed = await runRestaurantWebsiteMonitor({ db: dbState.db, restaurants, fetchImpl });
assert.equal(changed.proposals, 1);
assert.ok([...dbState.proposals.values()].some(row => row[1] === "telefon" && row[3] === "08022 222222"));
assert.ok(![...dbState.proposals.values()].some(row => row[1] === "website_text"));

// A first baseline must overwrite any partial/old snapshot without creating proposals.
const baselineOnlyState = makeDb();
contactHtml = '<html><body><h1>Kontakt</h1><p>Telefon: 08022 111111</p><p>E-Mail: info@example.de</p></body></html>';
await runRestaurantWebsiteMonitor({ db: baselineOnlyState.db, restaurants, fetchImpl });
contactHtml = '<html><body><h1>Kontakt</h1><p>Telefon: 08022 444444</p><p>E-Mail: info@example.de</p><p>Neue Telefonnummer</p></body></html>';
const protectedBaseline = await runRestaurantWebsiteMonitor({
  db: baselineOnlyState.db, restaurants, fetchImpl, baselineOnly: true
});
assert.equal(protectedBaseline.baselineOnly, true);
assert.equal(protectedBaseline.proposals, 0);
assert.equal(protectedBaseline.homepageSnapshots, 1);
assert.equal(baselineOnlyState.proposals.size, 0);

contactHtml = '<html><body><script type="application/ld+json">{"@type":"Restaurant","telephone":"08022 333333"}</script><h1>Kontakt</h1><p>Telefon: 08022 222222</p><p>E-Mail: info@example.de</p><p>Neue Telefonnummer ab sofort</p></body></html>';
const structuredOnly = await runRestaurantWebsiteMonitor({ db: dbState.db, restaurants, fetchImpl });
assert.ok(structuredOnly.proposals >= 1);
assert.ok([...dbState.proposals.values()].some(row => row[1] === "telefon" && row[3] === "08022 333333"));


homeHtml = '<html><body><h1>Gasthof am See</h1><a href="/kontakt">Kontakt</a><p>{"inventory_management":"shopify","qty":92,"container":"card","can_show_preorder":false}</p><div>Skibrillen-Cover "Bräustüberl"</div></body></html>';
const irrelevantNoise = await runRestaurantWebsiteMonitor({ db: dbState.db, restaurants, fetchImpl });
assert.equal(irrelevantNoise.proposals, 0);
assert.ok(![...dbState.proposals.values()].some(row => row[1] === "website_text" || row[1] === "unterseiten"));

homeHtml = '<html><body><h1>Gasthof am See</h1><a href="/kontakt">Kontakt</a><a href="/speisekarte-neu.pdf">Speisekarte</a><a href="https://fremd.example/">Extern</a></body></html>';
const pdfLinkChange = await runRestaurantWebsiteMonitor({ db: dbState.db, restaurants, fetchImpl });
assert.ok(pdfLinkChange.proposals >= 1);
assert.ok([...dbState.proposals.values()].some(row => row[1] === "dokumente" && row[3].includes("speisekarte-neu.pdf")));

const unreachable = await runRestaurantWebsiteMonitor({
  db: dbState.db, restaurants,
  fetchImpl: async () => new Response("Fehler", { status: 503, headers: { "Content-Type": "text/html" } })
});
assert.equal(unreachable.pages, 0);
assert.equal(unreachable.errors.length, 1);

// Pages above the former 1 MB limit are now accepted up to the strict 3 MB cap.
const largeHtml = '<html><body><h1>Gasthof am See</h1>' + 'x'.repeat(1_200_000) + '</body></html>';
const largePage = await runRestaurantWebsiteMonitor({
  db: makeDb().db, restaurants,
  fetchImpl: async () => new Response(largeHtml, { status: 200, headers: { "Content-Type": "text/html; charset=utf-8" } })
});
assert.equal(largePage.pages, 1);
assert.equal(largePage.errors.length, 0);

// HTML served with a generic content type is accepted only when its body looks like HTML.
const mislabeledHtml = await runRestaurantWebsiteMonitor({
  db: makeDb().db, restaurants,
  fetchImpl: async () => new Response('<!doctype html><html><body><h1>Gasthof</h1></body></html>', {
    status: 200, headers: { "Content-Type": "application/octet-stream" }
  })
});
assert.equal(mislabeledHtml.pages, 1);
assert.equal(mislabeledHtml.errors.length, 0);

// Explicit PDF responses remain excluded from HTML parsing.
const pdfResponse = await runRestaurantWebsiteMonitor({
  db: makeDb().db, restaurants,
  fetchImpl: async () => new Response("%PDF-1.7", { status: 200, headers: { "Content-Type": "application/pdf" } })
});
assert.equal(pdfResponse.pages, 0);
assert.equal(pdfResponse.errors.length, 1);

const entityState = makeDb();
let entityHome = '<html><body><h1>Firstalm</h1><a href="mailto:info&#64;firstalm&#46;de">E-Mail</a></body></html>';
const entityFetch = async () => new Response(entityHome, { status: 200, headers: { "Content-Type": "text/html" } });
await runRestaurantWebsiteMonitor({ db: entityState.db, restaurants, fetchImpl: entityFetch });
entityHome = '<html><body><h1>Firstalm</h1><a href="mailto:info&#064;firstalm&#046;de">E-Mail</a></body></html>';
const entityOnlyDifference = await runRestaurantWebsiteMonitor({ db: entityState.db, restaurants, fetchImpl: entityFetch });
assert.equal(entityOnlyDifference.proposals, 0, "Equivalent HTML-entity encodings must not create a false change");


// Contact-link comparisons ignore HTML entity encoding, whitespace, and ordering.
assert.equal(findRestaurantChanges(
  { externe_links: "+49 8029 386: tel:08029-386 0175/4307345&nbsp;: tel:0175/4307345\nTisch reservieren: https://example.de/book?step=date&amp;source=site" },
  { externe_links: "+49 8029 386: tel:08029-386 0175/4307345 : tel:0175/4307345\nTisch reservieren: https://example.de/book?source=site&step=date" }
).length, 0);

assert.equal(findRestaurantChanges(
  { externe_links: "E-Mail: mailto:info&#064;firstalm&#046;de\nSpeisekarte: https://example.de/menu" },
  { externe_links: "Speisekarte: https://example.de/menu\nE-Mail: mailto:info@firstalm.de" }
).length, 0);

assert.equal(findRestaurantChanges(
  { dokumente: "Speisekarte: https://example.de/book/menu?b=2&a=1\nGetränke: https://example.de/drinks.pdf" },
  { dokumente: "Getränke: https://example.de/drinks.pdf\nSpeisekarte: https://example.de/book/menu?a=1&b=2" }
).length, 0);

// Presentation-label changes alone are not restaurant-data changes.
assert.equal(findRestaurantChanges(
  { externe_links: "Tisch reservieren: https://example.de/book" },
  { externe_links: "Jetzt online buchen: https://example.de/book" }
).length, 0);

// URL paths may be case-sensitive; normalization must not hide a destination change.
assert.equal(findRestaurantChanges(
  { externe_links: "Speisekarte: https://example.de/book/Menu" },
  { externe_links: "Speisekarte: https://example.de/book/menu" }
).length, 1);

// Multiple contact destinations in one extracted line are compared as a set.
assert.equal(findRestaurantChanges(
  { externe_links: "+49 8022 6800: tel:+49%208022%206800 info@example.de: mailto:info%40example.de?subject=Kontakt" },
  { externe_links: "info@example.de: mailto:info@example.de +49 8022 6800: tel:+4980226800" }
).length, 0);

// Tracking parameters and typographic dash/space variants are not factual changes.
assert.equal(findRestaurantChanges(
  { externe_links: "Reservierung: https://example.de/book?step=date&utm_source=old" },
  { externe_links: "Jetzt reservieren: https://example.de/book?utm_source=new&step=date" }
).length, 0);
assert.equal(findRestaurantChanges(
  { betriebsferien: "9.11. &#8211; 18.12.26" },
  { betriebsferien: "9.11. – 18.12.26" }
).length, 0);

// HTTP 429 is retried once with a minimum backoff, even for Retry-After: 0.
let rateLimitCalls = 0;
const rateLimitDelays = [];
const rateLimitResult = await runRestaurantWebsiteMonitor({
  db: makeDb().db, restaurants,
  waitImpl: async delay => { rateLimitDelays.push(delay); },
  fetchImpl: async () => {
    rateLimitCalls++;
    if (rateLimitCalls === 1) {
      return new Response("rate limited", { status: 429, headers: { "Retry-After": "0" } });
    }
    return new Response("<html><body><h1>Gasthof</h1></body></html>", {
      status: 200, headers: { "Content-Type": "text/html" }
    });
  }
});
assert.equal(rateLimitResult.pages, 1);
assert.equal(rateLimitResult.errors.length, 0);
assert.equal(rateLimitCalls, 2);
assert.deepEqual(rateLimitDelays, [3000]);

// A persistent HTTP 429 is clearly reported instead of silently becoming a baseline.
let persistent429Calls = 0;
const persistent429 = await runRestaurantWebsiteMonitor({
  db: makeDb().db, restaurants,
  fetchImpl: async () => {
    persistent429Calls++;
    return new Response("rate limited", { status: 429, headers: { "Retry-After": "0" } });
  }
});
assert.equal(persistent429Calls, 2);
assert.equal(persistent429.pages, 0);
assert.match(persistent429.errors[0].error, /HTTP 429 nach zwei Abrufversuchen/);

// A server-requested cooldown longer than the in-run budget is deferred to the next scheduled pass.
let deferred429Calls = 0;
const deferred429 = await runRestaurantWebsiteMonitor({
  db: makeDb().db, restaurants,
  fetchImpl: async () => {
    deferred429Calls++;
    return new Response("rate limited", { status: 429, headers: { "Retry-After": "120" } });
  }
});
assert.equal(deferred429Calls, 1);
assert.equal(deferred429.pages, 0);
assert.match(deferred429.errors[0].error, /Retry-After; erneuter Versuch beim nächsten Prüflauf/);

// A short network failure is retried once before the monitor records an error.
let retryCalls = 0;
const retryResult = await runRestaurantWebsiteMonitor({
  db: makeDb().db, restaurants,
  fetchImpl: async () => {
    retryCalls++;
    if (retryCalls === 1) throw new TypeError("temporary network failure");
    return new Response("<html><body><h1>Gasthof</h1></body></html>", {
      status: 200, headers: { "Content-Type": "text/html" }
    });
  }
});
assert.equal(retryResult.pages, 1);
assert.equal(retryResult.errors.length, 0);
assert.equal(retryCalls, 2);

// An official PDF menu makes a broken legacy HTML menu page unnecessary to crawl.
const menuFallback = await runRestaurantWebsiteMonitor({
  db: makeDb().db, restaurants,
  fetchImpl: async url => {
    if (String(url).endsWith("/speisekarte.html")) {
      return new Response("unavailable", { status: 503, headers: { "Content-Type": "text/html" } });
    }
    if (String(url).endsWith("/kontakt")) {
      return new Response("<html><body><h1>Kontakt</h1></body></html>", { status: 200, headers: { "Content-Type": "text/html" } });
    }
    return new Response('<html><body><h1>Gasthof</h1><a href="/speisekarte.html">Speisekarte</a><a href="/speisekarte.pdf">Speisekarte PDF</a><a href="/kontakt">Kontakt</a></body></html>', {
      status: 200, headers: { "Content-Type": "text/html" }
    });
  }
});
assert.equal(menuFallback.errors.length, 0);
assert.equal(menuFallback.pages, 2);

// If a legacy contact.php endpoint fails, try its same-host .html equivalent.
const contactFallbackState = makeDb();
const contactFallback = await runRestaurantWebsiteMonitor({
  db: contactFallbackState.db, restaurants,
  fetchImpl: async url => {
    if (String(url).endsWith("/kontakt.php")) {
      return new Response("server error", { status: 500, headers: { "Content-Type": "text/html" } });
    }
    if (String(url).endsWith("/kontakt.html")) {
      return new Response("<html><body><h1>Kontakt</h1><p>Telefon: 08022 123456</p></body></html>", {
        status: 200, headers: { "Content-Type": "text/html" }
      });
    }
    return new Response('<html><body><h1>Gasthof</h1><a href="/kontakt.php">Kontakt</a></body></html>', {
      status: 200, headers: { "Content-Type": "text/html" }
    });
  }
});
assert.equal(contactFallback.errors.length, 0);
assert.equal(contactFallback.pages, 2);
assert.ok([...contactFallbackState.snapshots.keys()].some(key => key.endsWith("|https://restaurant.example/kontakt.html")));

// HTTP-only legacy entries are retried once on the same host over HTTPS.
const httpsUpgradeState = makeDb();
const httpsUpgrade = await runRestaurantWebsiteMonitor({
  db: httpsUpgradeState.db,
  restaurants: [{ id: 8, name: "Postillion", website: "http://postillion.example/" }],
  fetchImpl: async url => {
    if (String(url).startsWith("http://")) throw new TypeError("The operation was aborted");
    return new Response("<html><body><h1>Postillion</h1></body></html>", {
      status: 200, headers: { "Content-Type": "text/html" }
    });
  }
});
assert.equal(httpsUpgrade.pages, 1);
assert.equal(httpsUpgrade.errors.length, 0);
assert.ok([...httpsUpgradeState.snapshots.keys()].some(key => key.endsWith("|http://postillion.example/")),
  "Homepage baseline must use the configured website URL even after HTTPS upgrade");

// If both HTTP and HTTPS fail, report the final secure attempt and its real cause.
const httpsFailure = await runRestaurantWebsiteMonitor({
  db: makeDb().db,
  restaurants: [{ id: 81, name: "Testbetrieb", website: "http://retry.example/" }],
  fetchImpl: async url => {
    if (String(url).startsWith("http://")) throw new TypeError("HTTP transport aborted");
    return new Response("Unavailable", { status: 503 });
  }
});
assert.equal(httpsFailure.errors.length, 1);
assert.equal(httpsFailure.errors[0].url, "https://retry.example/");
assert.match(httpsFailure.errors[0].error, /HTTP 503/);

// A secure retry must not hide a genuine contact change, but ignores tracking/query text.
const contactNormalization = findRestaurantChanges(
  { externe_links: "E-Mail: mailto:info%40firstalm%2Ede?subject=Servus\nTelefon: tel:+49%208029%20%E2%80%93%20386" },
  { externe_links: "E-Mail: mailto:info@firstalm.de?subject=Kontakt\nTelefon: tel:+498029386" }
);
assert.equal(contactNormalization.length, 0);
assert.equal(findRestaurantChanges(
  { externe_links: "E-Mail: mailto:info@firstalm.de" },
  { externe_links: "E-Mail: mailto:reservierung@firstalm.de" }
).length, 0);
assert.equal(findRestaurantChanges(
  { externe_links: "https://booking.example/old" },
  { externe_links: "https://booking.example/new" }
).length, 1);

// A legacy .html menu endpoint that actually serves a PDF is not a crawl error.
const pdfBehindHtml = await runRestaurantWebsiteMonitor({
  db: makeDb().db,
  restaurants,
  fetchImpl: async url => {
    if (String(url).endsWith("/speisekarte.html")) {
      return new Response("%PDF-1.7", { status: 200, headers: { "Content-Type": "application/pdf" } });
    }
    return new Response('<html><body><h1>Gasthof</h1><a href="/speisekarte.html">Speisekarte</a><a href="/kontakt">Kontakt</a></body></html>', {
      status: 200, headers: { "Content-Type": "text/html" }
    });
  }
});
assert.equal(pdfBehindHtml.errors.length, 0);
assert.equal(pdfBehindHtml.pages, 2);


const externalState = makeDb();
let externalHtml = '<html><body><h1>Almhof Oafach</h1><p>Eintrag im Ortsportal</p></body></html>';
const externalFetch = async () => new Response(externalHtml, {
  status: 200, headers: { "Content-Type": "text/html; charset=utf-8" }
});
const externalSource = [{ id:41, name:"Almhof Oafach", website:"https://www.tegernsee.com/a-almhof", sourceType:"external" }];
const externalBaseline = await runRestaurantWebsiteMonitor({ db:externalState.db, restaurants:externalSource, fetchImpl:externalFetch });
assert.equal(externalBaseline.restaurants, 0);
assert.equal(externalBaseline.externalEntries, 1);
assert.equal(externalBaseline.pages, 1);
assert.equal(externalBaseline.baselines, 1);
externalHtml = '<html><body><h1>Almhof Oafach</h1><p>Geänderter Portaltext</p><p>Telefon: 08022 999999</p></body></html>';
const externalChanged = await runRestaurantWebsiteMonitor({ db:externalState.db, restaurants:externalSource, fetchImpl:externalFetch });
assert.equal(externalChanged.externalEntries, 1);
assert.equal(externalChanged.proposals, 0, "Externe Portaländerungen dürfen keine Restaurantdaten-Vorschläge erzeugen");
assert.equal(externalState.proposals.size, 0);
assert.equal(externalChanged.pages, 1);


const emptyPage = await runRestaurantWebsiteMonitor({
  db: makeDb().db,
  restaurants: [{ id:99, name:"Leere Website", website:"https://empty.example/" }],
  fetchImpl: async () => new Response("<html><head><title></title></head><body>   </body></html>", {
    status:200, headers:{"Content-Type":"text/html"}
  })
});
assert.equal(emptyPage.pages, 0);
assert.equal(emptyPage.baselines, 0);
assert.equal(emptyPage.errors.length, 1);
assert.match(emptyPage.errors[0].error, /keinen auswertbaren Text/);

console.log("Restaurant-Monitor-Lauf: Baseline, leere Seiten als Fehler, externe Quellen ohne Datenvorschläge und HTML-Grenzfälle erfolgreich.");
