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
  start(process.execPath, ["node_modules/vite/bin/vite.js", "preview", "--host", host, "--port", String(webPort), "--strictPort"], {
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

  // Research exports use complete public-source rows, independent of ranking limits.
  await page.getByRole("button", { name: "Research", exact: true }).click();
  await page.getByLabel("State", { exact: true }).selectOption("CA");
  await page.getByRole("button", { name: "Build complete table" }).click();
  await page.getByRole("heading", { name: "3 geographies", exact: true }).waitFor();
  const researchDownload = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download full CSV" }).click();
  const researchCsv = await researchDownload;
  assert.equal(researchCsv.suggestedFilename(), "geoexplore-research.csv");
  const csv = await readFile(await researchCsv.path(), "utf8");
  for (const name of ["Alpha", "Beta", "Gamma"]) assert.match(csv, new RegExp(`Demo ${name} city, California`));
  assert.match(csv, /B19113_001E/);
  assert.match(csv, /synthetic/);
  const researchWikiDownload = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download draft wiki table" }).click();
  const researchWiki = await researchWikiDownload;
  assert.match(await readFile(await researchWiki.path(), "utf8"), /Illustrative test dataset/);

  // A second viewport checks that a direct profile link remains usable on mobile.
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${webUrl}/?geoid=1600000US0699991`);
  await page.getByRole("heading", { name: "Demo Alpha city, California", exact: true }).waitFor();
  assert.deepEqual(pageErrors, []);
  console.log(`Browser smoke test passed: map search, profiles, compare, ranking, complete research exports, location routing, version, and mobile profile (${version})`);
} finally {
  await browser?.close();
  for (const child of processes.reverse()) child.kill("SIGTERM");
}
