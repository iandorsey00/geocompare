import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { defineConfig, loadEnv, type ProxyOptions } from "vite";
import react from "@vitejs/plugin-react";

const webDirectory = fileURLToPath(new URL(".", import.meta.url));
const backendVersionFile = new URL("../geocompare/__init__.py", import.meta.url);
const packageFile = new URL("./package.json", import.meta.url);

function readBackendVersion(): string {
  // The Python package is the single source of truth for the API version.
  const source = readFileSync(backendVersionFile, "utf8");
  return source.match(/^__version__\s*=\s*["']([^"']+)["']/m)?.[1] ?? "unknown";
}

function directProxy(target: string, prefix: string): ProxyOptions {
  // Direct APIs expect paths without the public reverse-proxy prefix.
  return {
    target,
    changeOrigin: true,
    rewrite: (path) => path.slice(prefix.length) || "/",
  };
}

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, webDirectory, "");
  const appVersion = JSON.parse(readFileSync(packageFile, "utf8")).version;
  const remoteTarget = env.GEOCOMPARE_PROXY_TARGET;
  const proxyAuth =
    env.GEOCOMPARE_PROXY_AUTH_USERNAME && env.GEOCOMPARE_PROXY_AUTH_PASSWORD
      ? `Basic ${Buffer.from(
          `${env.GEOCOMPARE_PROXY_AUTH_USERNAME}:${env.GEOCOMPARE_PROXY_AUTH_PASSWORD}`,
        ).toString("base64")}`
      : undefined;

  // Never send real proxy credentials over an unencrypted HTTP connection.
  if (remoteTarget && proxyAuth && new URL(remoteTarget).protocol !== "https:") {
    throw new Error("Authenticated remote proxy targets must use HTTPS.");
  }

  // A remote reverse proxy already understands /api and /georesolve-api.
  // Credentials stay in the dev server, never in the browser bundle.
  const remoteProxy: ProxyOptions | undefined = remoteTarget
    ? {
        target: remoteTarget,
        changeOrigin: true,
        secure: true,
        headers: proxyAuth ? { Authorization: proxyAuth } : undefined,
      }
    : undefined;

  return {
    define: {
      __APP_VERSION__: JSON.stringify(appVersion),
      __GEOCOMPARE_VERSION__: JSON.stringify(readBackendVersion()),
      __GEORESOLVE_VERSION__: JSON.stringify(env.GEORESOLVE_VERSION || "unknown"),
    },
    plugins: [
      react(),
      {
        name: "deployment-metadata",
        transformIndexHtml() {
          // Canonical URLs belong to deployment configuration, not source code.
          const publicUrl = env.GEOCOMPARE_PUBLIC_URL || process.env.GEOCOMPARE_PUBLIC_URL;
          if (!publicUrl) return [];
          const canonical = new URL("/", publicUrl);
          if (!["http:", "https:"].includes(canonical.protocol) || canonical.username || canonical.password) {
            throw new Error("GEOCOMPARE_PUBLIC_URL must be an HTTP(S) URL without credentials.");
          }
          const image = new URL("apple-touch-icon.png", canonical).href;
          return [
            { tag: "link", attrs: { rel: "canonical", href: canonical.href }, injectTo: "head" },
            { tag: "meta", attrs: { property: "og:url", content: canonical.href }, injectTo: "head" },
            { tag: "meta", attrs: { property: "og:image", content: image }, injectTo: "head" },
            { tag: "meta", attrs: { name: "twitter:image", content: image }, injectTo: "head" },
          ];
        },
      },
    ],
    build: {
      rolldownOptions: {
        output: {
          // Keep the separately cached map library out of the application chunk.
          codeSplitting: { groups: [{ name: "leaflet", test: /node_modules[\\/]leaflet[\\/]/ }] },
        },
      },
    },
    test: {
      environment: "jsdom",
      globals: true,
      setupFiles: "./src/test/setup.ts",
    },
    server: {
      proxy: {
        "/api": remoteProxy ?? directProxy(env.GEOCOMPARE_API_TARGET || "http://127.0.0.1:8000", "/api"),
        "/georesolve-api": remoteProxy ?? directProxy(env.GEORESOLVE_API_TARGET || "http://127.0.0.1:8080", "/georesolve-api"),
      },
    },
  };
});
