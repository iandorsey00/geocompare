// Test the built frontend through its real HTTP API with synthetic SQLite data.
// No production address, credentials, or dataset is needed.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { fileURLToPath } from "node:url";
import { readFile } from "node:fs/promises";
import { chromium } from "playwright";

const host = "127.0.0.1";
const webDir = fileURLToPath(new URL("../", import.meta.url));
const rootDir = fileURLToPath(new URL("../../", import.meta.url));
const { version } = JSON.parse(await readFile(new URL("../package.json", import.meta.url)));
const processes = [];

async function freePort() {
  const server = createServer();
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, host, resolve);
  });
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

function start(command, args, options) {
  const child = spawn(command, args, { stdio: "inherit", ...options });
  processes.push(child);
  return child;
}

async function waitFor(url) {
  for (let attempt = 0; attempt < 100; attempt++) {
    if (processes.some((child) => child.exitCode !== null)) {
      throw new Error("A smoke-test server exited before becoming ready.");
    }
    try {
      const response = await fetch(url);
      if (response.ok) return response;
    } catch {
      // The isolated API and preview need a moment to start.
    }
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
  throw new Error(`Timed out waiting for ${url}`);
}

const apiPort = await freePort();
const webPort = await freePort();
const apiUrl = `http://${host}:${apiPort}`;
const webUrl = `http://${host}:${webPort}`;
let browser;

try {
  start(process.env.GEOCOMPARE_PYTHON || "python", ["tests/browser_fixture.py", "--port", String(apiPort)], {
    cwd: rootDir,
  });
  await waitFor(`${apiUrl}/health`);
  start(process.execPath, ["node_modules/vite/bin/vite.js", "preview", "--host", host, "--port", String(webPort), "--strictPort", "--bypass-lock"], {
    cwd: webDir,
    env: { ...process.env, GEOCOMPARE_API_TARGET: apiUrl, GEOCOMPARE_PROXY_TARGET: "" },
  });

  const schema = await (await waitFor(`${webUrl}/api/openapi.json`)).json();
  assert.equal(schema.info.version, version);
  browser = await chromium.launch({
    headless: true,
    ...(process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE ? {
      executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE,
    } : {}),
  });
  const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
  const pageErrors = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));

  // Synthetic GEOIDs have no real map boundaries. Prevent all external requests.
  await page.route("**/*", (route) => {
    if (route.request().url().startsWith(webUrl + "/")) return route.continue();
    return route.abort();
  });

  await page.goto(webUrl);
  const search = page.getByRole("textbox", { name: /Search term/ });
  await page.getByRole("heading", { name: "Explore the map", exact: true }).waitFor();
  await page.getByText("Offline outline", { exact: false }).waitFor();
  await search.fill("Demo");
  await page.locator("form").getByRole("button", { name: "Search", exact: true }).click();
  await page.getByRole("heading", { name: "Search results on the map" }).waitFor();
  await page.getByText("3 of 3 results mapped", { exact: false }).waitFor();
  const kmlDownload = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download KML" }).click();
  const kml = await kmlDownload;
  assert.match(await readFile(await kml.path(), "utf8"), /<Placemark>/);
  await search.fill("Demo Alpha city, California");
  await page.locator("form").getByRole("button", { name: "Search", exact: true }).click();
  await page.getByRole("heading", { name: "Demo Alpha city, California", exact: true }).waitFor();
  // The bundled API does not expose the optional map-links endpoint.
  await page.getByRole("link", { name: "Open in Google Maps" }).waitFor();
  await page.getByRole("button", { name: "Find closest", exact: true }).click();
  await page.getByRole("heading", { name: "Nearby places on the map" }).waitFor();
  await page.getByRole("button", { name: "Find similar", exact: true }).click();
  await page.getByRole("heading", { name: "Similar places on the map" }).waitFor();
  await page.getByText(/Largest differences:/).first().waitFor();
  await page.getByRole("button", { name: "Add to compare", exact: true }).click();

  await search.fill("Demo Beta city, California");
  await page.locator("form").getByRole("button", { name: "Search", exact: true }).click();
  await page.getByRole("heading", { name: "Demo Beta city, California", exact: true }).waitFor();
  await page.getByRole("button", { name: "Add to compare", exact: true }).click();
  await page.getByRole("button", { name: "Compare 2 geographies", exact: true }).first().click();
  await page.locator(".compare-name").getByText("Demo Alpha city, California", { exact: true }).waitFor();
  await page.locator(".compare-name").getByText("Demo Beta city, California", { exact: true }).waitFor();

  await page.getByRole("button", { name: "GeoExplore", exact: true }).click();
  await page.getByRole("button", { name: "Discover", exact: true }).click();
  await page.getByRole("button", { name: "Run ranking", exact: true }).click();
  await page.getByText("Demo Gamma city, California", { exact: true }).first().waitFor();
  await page.getByRole("heading", { name: "Ranked places on the map" }).waitFor();
  const exportDownload = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download wiki table" }).click();
  const wiki = await exportDownload;
  assert.equal(wiki.suggestedFilename(), "geoexplore-ranking.wiki");
  assert.match(await readFile(await wiki.path(), "utf8"), /Demo Gamma city, California/);

  // Switching to Explore does not discard the last completed discovery.
  await page.getByRole("button", { name: "Explore", exact: true }).click();
  await search.fill("37.77, -122.42");
  await page.locator("form").getByRole("button", { name: "Search", exact: true }).click();
  await page.getByPlaceholder("1600 Pennsylvania Ave NW, Washington, DC 20500").waitFor();
  assert.equal(await page.getByPlaceholder("1600 Pennsylvania Ave NW, Washington, DC 20500").inputValue(), "37.77, -122.42");
  assert.equal(new URL(page.url()).search, "");
  await page.getByRole("button", { name: "Discover", exact: true }).click();
  await page.getByRole("heading", { name: "Ranked places on the map" }).waitFor();

  await page.getByRole("button", { name: "API", exact: true }).click();
  await page.getByText(`GeoExplore v${version}`, { exact: true }).waitFor();
  await page.getByText(`GeoCompare v${version}`, { exact: true }).waitFor();
  assert.equal(await page.getByRole("link", { name: "geoexplore/web", exact: true }).getAttribute("href"),
    "https://github.com/iandorsey00/geoexplore/tree/master/web");
  assert.equal(await page.getByRole("link", { name: "geoexplore", exact: true }).getAttribute("href"),
    "https://github.com/iandorsey00/geoexplore");

  // Research exports use complete public-source rows, independent of ranking limits.
  await page.getByRole("button", { name: "Research", exact: true }).click();
  const stateSelect = page.getByLabel("State", { exact: true });
  const buildTable = page.getByRole("button", { name: "Build complete table" });
  const stateError = page.getByText("Choose a state before building the table.", { exact: true });
  let researchRequests = 0;
  page.on("request", (request) => {
    if (new URL(request.url()).pathname === "/api/research/table") researchRequests++;
  });
  await buildTable.click();
  await stateError.waitFor();
  assert.equal(await stateSelect.getAttribute("aria-invalid"), "true");
  assert.ok(await stateSelect.evaluate((element) => document.activeElement === element));
  assert.equal(researchRequests, 0);
  // The states universe can still be built nationwide without a state selection.
  await page.getByLabel("Geography type", { exact: true }).selectOption("states");
  await stateError.waitFor({ state: "hidden" });
  await buildTable.click();
  await page.getByRole("heading", { name: "0 geographies", exact: true }).waitFor();
  assert.equal(researchRequests, 1);
  await page.getByLabel("Geography type", { exact: true }).selectOption("places");
  await buildTable.click();
  await stateError.waitFor();
  assert.equal(researchRequests, 1);
  await stateSelect.selectOption("CA");
  await stateError.waitFor({ state: "hidden" });
  await page.getByRole("button", { name: "Build complete table" }).click();
  await page.getByRole("heading", { name: "3 geographies", exact: true }).waitFor();
  const researchDownload = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download full CSV" }).click();
  const researchCsv = await researchDownload;
  assert.equal(researchCsv.suggestedFilename(), "geoexplore-research.csv");
  const csv = await readFile(await researchCsv.path(), "utf8");
  for (const name of ["Alpha", "Beta", "Gamma"]) assert.match(csv, new RegExp(`Demo ${name} city, California`));
  assert.match(csv, /B19113_001E/);
  assert.match(csv, /"90000"/);
  assert.doesNotMatch(csv, /\$90,000/);
  await page.getByText("$90,000", { exact: true }).first().waitFor();
  assert.match(csv, /synthetic/);
  const researchWikiDownload = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download draft wiki table" }).click();
  const researchWiki = await researchWikiDownload;
  const wikiResearch = await readFile(await researchWiki.path(), "utf8");
  assert.match(wikiResearch, /Illustrative test dataset/);
  assert.match(wikiResearch, /data-sort-value="90000" \| \$90,000/);

  // No Google Fonts request: the variable font is served with the application.
  await page.evaluate(() => document.fonts.ready);
  assert.ok(await page.evaluate(() => [...document.fonts].some(
    (font) => font.family === "Inter Variable" && font.status === "loaded",
  )));

  // Research names are real links; modified clicks open a separate profile tab.
  await page.getByLabel("Sort by", { exact: true }).selectOption("median_household_income");
  await page.getByLabel("Direction", { exact: true }).selectOption("desc");
  await page.getByRole("button", { name: "Build complete table" }).click();
  const researchLink = page.getByRole("link", { name: "Demo Gamma city, California", exact: true });
  await researchLink.waitFor();
  assert.equal(await researchLink.getAttribute("href"), "?geoid=1600000US0699993");
  const tabEvent = page.context().waitForEvent("page");
  await researchLink.click({ modifiers: ["Control"] });
  const profileTab = await tabEvent;
  await profileTab.getByRole("heading", { name: "Demo Gamma city, California", exact: true }).waitFor();
  await profileTab.close();
  await researchLink.click();
  await page.getByRole("heading", { name: "Demo Gamma city, California", exact: true }).waitFor();
  await page.getByRole("button", { name: "Back to Research", exact: true }).click();
  await page.getByRole("heading", { name: "3 geographies", exact: true }).waitFor();
  assert.equal(await page.getByLabel("State", { exact: true }).inputValue(), "CA");
  assert.equal(await page.getByLabel("Sort by", { exact: true }).inputValue(), "median_household_income");
  assert.equal(await page.getByLabel("Direction", { exact: true }).inputValue(), "desc");
  assert.equal(await page.locator(".research-table tbody tr").first().getByRole("link").innerText(), "Demo Gamma city, California");
  await researchLink.click();
  await page.getByRole("heading", { name: "Demo Gamma city, California", exact: true }).waitFor();
  await page.goBack();
  await page.getByRole("heading", { name: "3 geographies", exact: true }).waitFor();
  await page.goForward();
  await page.getByRole("heading", { name: "Demo Gamma city, California", exact: true }).waitFor();
  await page.getByRole("button", { name: "Back to Research", exact: true }).click();
  await page.getByRole("heading", { name: "3 geographies", exact: true }).waitFor();

  // A narrow viewport keeps the wide research table in its own scroll region.
  await page.setViewportSize({ width: 390, height: 844 });
  assert.deepEqual(await page.evaluate(() => {
    const table = document.querySelector(".research-table-scroll");
    return { pageFits: document.documentElement.scrollWidth === innerWidth,
      tableScrolls: table.scrollWidth > table.clientWidth };
  }), { pageFits: true, tableScrolls: true });
  // A direct profile link remains usable on mobile.
  await page.goto(`${webUrl}/?geoid=1600000US0699991`);
  await page.getByRole("heading", { name: "Demo Alpha city, California", exact: true }).waitFor();
  assert.deepEqual(pageErrors, []);
  console.log(`Browser smoke test passed: map search, profiles, compare, ranking, complete research exports and profile links, bundled typography, location routing, version, and mobile profile (${version})`);
} finally {
  await browser?.close();
  for (const child of processes.reverse()) child.kill("SIGTERM");
}
