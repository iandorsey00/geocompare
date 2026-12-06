# GeoExplore Web

The React/TypeScript geographic discovery interface for [GeoExplore](../README.md).
It uses the read-only GeoCompare API in the same repository and optionally the
independent GeoResolve API.

## Capabilities

- Search by geography name, explore mapped results, and view demographic profiles and boundaries.
- Select a reference point on the map or route address/coordinate inputs to GeoResolve for confirmation.
- Compare profiles, rank geographies, and run nearest and remoteness queries. The comparison selection and latest discovery remain accessible while navigating.
- Download displayed ranking results as CSV or a draft MediaWiki table, and mapped reference points as KML for Google Earth.
- Explore demographic and built-form similarity, including weighted distance contributions and mapped results.
- Resolve addresses, coordinates, map URLs, or current location with GeoResolve.
- Open maps and Street View, and inspect data sources. The browser generates map links locally when an optional backend map-link endpoint is unavailable.

## Development

Requires Node.js 22.13+ on the Node 22 LTS line, or Node 24+ (recommended). From this directory:

```bash
npm ci
npm run dev
npm test
npm run build
```

Start the Python API separately from the repository root; see
[API setup](../doc/remote-access.md). For real results it needs a populated
SQLite data product.

Vite proxies the browser's same-origin routes:

| Route | Default development target |
| --- | --- |
| `/api` | `http://127.0.0.1:8000` |
| `/georesolve-api` | `http://127.0.0.1:8080` (optional external service) |

For direct API targets, Vite removes the public route prefix. For an existing
reverse-proxy deployment, set `GEOCOMPARE_PROXY_TARGET` to preserve both prefixes.
Copy [.env.example](.env.example) to `.env.local` to override defaults.
Use HTTPS for authenticated remote proxy targets. Keep proxy credentials on the development server only; never use a `VITE_`
variable for credentials, since those are included in the client bundle.

Set `GEOCOMPARE_PUBLIC_URL` at build time for canonical and social-preview links,
and optionally `GEORESOLVE_VERSION` for service version display. The GeoCompare
API and web package versions share the [product release version](../doc/versioning.md).

## Typography

Inter Variable is bundled locally through Fontsource; the browser makes no
third-party font requests. The redistribution license is in
[public/licenses/inter.txt](public/licenses/inter.txt).

## Browser smoke test

With the Python development and web extras installed and activated, build the
frontend and run the smoke test against a temporary synthetic database:

```bash
npm run build
npx playwright install chromium
npm run smoke:browser
```

Set `PLAYWRIGHT_CHROMIUM_EXECUTABLE` to use an existing Chromium installation.
The test starts and stops loopback-only services and does not query live data.

## Structure

- `src/components/`: forms, profiles, results and map panels
- `src/lib/`: API client, types, geography options and formatting
- `src/styles/`: shared application CSS
- `scripts/`: reproducible portfolio captures
- `deploy/`: static and full-stack deployment templates

## Deployment

The production build is static. Deploy `dist/` with a reverse proxy forwarding
`/api/*` and `/georesolve-api/*` to their respective services.

See [first deployment](deploy/first-deploy.md), [daily commands](deploy/daily-ops.md),
and the [Caddy example](deploy/Caddyfile.geocompare-web). Deployment is a separate
operation from building and testing. Keep real hosts, credentials, paths, and
data artifacts in local or private configuration.

## Portfolio captures

The [capture guide](docs/portfolio/README.md) explains how to reproduce the
privacy-safe illustrative screenshot with `npm run portfolio:capture`.
