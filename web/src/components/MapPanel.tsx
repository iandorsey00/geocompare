import { useEffect, useMemo, useRef, useState } from "react";
import L from "leaflet";
import { GeoCompareApi } from "../lib/api";
import { fetchBoundary, googleMapsUrl, randomStreetViewUrl } from "../lib/boundaries";
import type { GeographyProfile, StreetBias } from "../lib/types";
import { SectionCard } from "./SectionCard";

type MapPanelProps = {
  profile: GeographyProfile;
};

function getTileLayerConfig(_isDarkMode: boolean) {
  return {
    url: "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
  };
}

export function MapPanel({ profile }: MapPanelProps) {
  const mapRef = useRef<HTMLDivElement | null>(null);
  const leafletMapRef = useRef<L.Map | null>(null);
  const boundaryLayerRef = useRef<L.GeoJSON | null>(null);
  const recenterControlRef = useRef<L.Control | null>(null);
  const [status, setStatus] = useState("Loading boundary...");
  const [boundary, setBoundary] = useState<GeoJSON.FeatureCollection<GeoJSON.Geometry> | null>(null);
  const [isGeneratingStreetView, setIsGeneratingStreetView] = useState(false);
  const [googleHref, setGoogleHref] = useState(() => googleMapsUrl(profile));
  const [streetViewHref, setStreetViewHref] = useState<string | null>(null);
  const [showStreetViewAdvanced, setShowStreetViewAdvanced] = useState(false);
  const [streetBias, setStreetBias] = useState<StreetBias | null>(null);
  const [isDarkMode, setIsDarkMode] = useState(() =>
    window.matchMedia("(prefers-color-scheme: dark)").matches,
  );
  const api = useMemo(
    () =>
      new GeoCompareApi({
        baseUrl: import.meta.env.VITE_GEOCOMPARE_API_BASE_URL ?? "/api",
        georesolveBaseUrl: import.meta.env.VITE_GEORESOLVE_API_BASE_URL ?? "/georesolve-api",
      }),
    [],
  );

  useEffect(() => {
    const mediaQuery = window.matchMedia("(prefers-color-scheme: dark)");
    const onChange = (event: MediaQueryListEvent) => setIsDarkMode(event.matches);

    mediaQuery.addEventListener("change", onChange);
    return () => mediaQuery.removeEventListener("change", onChange);
  }, []);

  useEffect(() => {
    let cancelled = false;
    setBoundary(null);
    setStatus("Loading boundary...");

    void (async () => {
      const nextBoundary = await fetchBoundary(profile);
      if (cancelled) {
        return;
      }
      setBoundary(nextBoundary);
      setStatus(nextBoundary ? "" : "Boundary unavailable for this geography.");
    })();

    return () => {
      cancelled = true;
    };
  }, [profile]);

  useEffect(() => {
    let cancelled = false;
    setGoogleHref(googleMapsUrl(profile));
    setStreetViewHref(null);
    setStreetBias(null);
    setShowStreetViewAdvanced(false);

    void (async () => {
      try {
        const links = await api.mapLinks({
          geoid: profile.geoid || undefined,
          name: profile.geoid ? undefined : profile.display_name || profile.name,
        });
        if (cancelled) {
          return;
        }
        setStreetViewHref(links.google_street_view_url);
      } catch {
        if (cancelled) {
          return;
        }
        setGoogleHref(googleMapsUrl(profile));
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [api, profile]);

  useEffect(() => {
    if (!mapRef.current || !boundary) {
      return;
    }

    const tileLayerConfig = getTileLayerConfig(isDarkMode);

    const map = L.map(mapRef.current, {
      zoomControl: true,
      attributionControl: true,
    });

    L.tileLayer(tileLayerConfig.url, {
      attribution: tileLayerConfig.attribution,
    }).addTo(map);

    const layer = L.geoJSON(boundary, {
      style: {
        color: "#1f5fbf",
        weight: 2,
        fillColor: "#1f5fbf",
        fillOpacity: 0.12,
      },
    }).addTo(map);

    const fittedBounds = layer.getBounds();
    leafletMapRef.current = map;
    boundaryLayerRef.current = layer;
    map.fitBounds(fittedBounds, { padding: [20, 20] });

    const RecenterControl = L.Control.extend({
      options: {
        position: "topleft" as L.ControlPosition,
      },
      onAdd() {
        const container = L.DomUtil.create("div", "leaflet-bar leaflet-control map-recenter-control");
        const button = L.DomUtil.create("button", "map-recenter-control-button", container);
        button.type = "button";
        button.setAttribute("aria-label", "Recenter map");
        button.setAttribute("title", "Recenter map");
        button.innerHTML =
          '<svg aria-hidden="true" height="16" viewBox="0 0 24 24" width="16"><circle cx="12" cy="12" fill="none" r="6" stroke="currentColor" stroke-width="1.8"></circle><path d="M12 3v3M12 18v3M3 12h3M18 12h3" stroke="currentColor" stroke-linecap="round" stroke-width="1.8"></path></svg>';

        L.DomEvent.disableClickPropagation(container);
        L.DomEvent.disableScrollPropagation(container);
        L.DomEvent.on(button, "click", (event) => {
          L.DomEvent.stop(event);
          const currentMap = leafletMapRef.current;
          const currentLayer = boundaryLayerRef.current;
          if (!currentMap || !currentLayer) {
            return;
          }
          currentMap.fitBounds(currentLayer.getBounds(), { padding: [20, 20] });
        });

        return container;
      },
    });

    const recenterControl = new RecenterControl();
    recenterControl.addTo(map);
    recenterControlRef.current = recenterControl;

    return () => {
      if (recenterControlRef.current) {
        recenterControlRef.current.remove();
        recenterControlRef.current = null;
      }
      leafletMapRef.current = null;
      boundaryLayerRef.current = null;
      map.remove();
    };
  }, [boundary, isDarkMode]);

  async function openRandomStreetView() {
    setIsGeneratingStreetView(true);
    try {
      let nextUrl: string | null = null;

      if (!streetBias) {
        nextUrl = streetViewHref;
      }

      if (!nextUrl) {
        nextUrl = await randomStreetViewUrl(profile, boundary, streetBias ?? undefined);
      }

      window.open(nextUrl, "_blank", "noopener,noreferrer");
    } finally {
      setIsGeneratingStreetView(false);
    }
  }
  return (
    <SectionCard
      eyebrow="Map"
      title="Boundary"
      subtitle=""
      actions={
        <div className="panel-action-links">
          {profile.coordinates ? (
            <a className="text-link" href={`https://www.openstreetmap.org/?mlat=${profile.coordinates.latitude}&mlon=${profile.coordinates.longitude}#map=11/${profile.coordinates.latitude}/${profile.coordinates.longitude}`} rel="noreferrer" target="_blank">
              OpenStreetMap
            </a>
          ) : null}
          <a className="text-link" href={googleHref} rel="noreferrer" target="_blank">
            Open in Google Maps
          </a>
          <div className="street-view-action-line">
            <button
              className="text-link"
              disabled={isGeneratingStreetView}
              onClick={() => {
                void openRandomStreetView();
              }}
              type="button"
            >
              {isGeneratingStreetView ? "Finding road..." : "Random Google Street View"}
            </button>
            <button
              className="text-link street-view-advanced-toggle"
              onClick={() => setShowStreetViewAdvanced((current) => !current)}
              type="button"
            >
              {showStreetViewAdvanced ? (
                <>
                  (<span className="street-view-inline-link">Hide filters</span>)
                </>
              ) : (
                <>
                  (<span className="street-view-inline-link">Filters</span>)
                </>
              )}
            </button>
          </div>
          {showStreetViewAdvanced ? (
            <div className="street-view-advanced-options" role="group" aria-label="Street View road bias">
              <button
                className={`street-bias-chip${streetBias === "arterials" ? " is-active" : ""}`}
                onClick={() =>
                  setStreetBias((current) => (current === "arterials" ? null : "arterials"))
                }
                type="button"
              >
                Arterials
              </button>
              <button
                className={`street-bias-chip${streetBias === "local-streets" ? " is-active" : ""}`}
                onClick={() =>
                  setStreetBias((current) =>
                    current === "local-streets" ? null : "local-streets",
                  )
                }
                type="button"
              >
                Local streets
              </button>
            </div>
          ) : null}
        </div>
      }
    >
      {boundary ? (
        <div className="map-frame">
          <div className={`map-canvas${isDarkMode ? " is-dark" : ""}`} ref={mapRef} />
        </div>
      ) : null}
      {status ? (
        <div className="plain-state">
          <p>{status}</p>
        </div>
      ) : null}
    </SectionCard>
  );
}
