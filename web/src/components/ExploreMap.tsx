import { useEffect, useRef, useState } from "react";
import L from "leaflet";
import { coordinateQuery, geographyKml, geographyPoint, type LocationPoint } from "../lib/explore";
import { downloadFile } from "../lib/table-export";
import type { GeographySummary } from "../lib/types";

type ExploreMapProps = {
  places?: GeographySummary[];
  onOpen?: (place: GeographySummary) => void;
  onResolve?: (query: string) => void;
  title?: string;
};

const nationalCenter: L.LatLngTuple = [39.5, -98.35];
const tiles = "https://tile.openstreetmap.org/{z}/{x}/{y}.png";

/** Public-area reference points, not address or user-location markers. */
export function ExploreMap({ places = [], onOpen, onResolve, title = "Explore the map" }: ExploreMapProps) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<L.Map | null>(null);
  const markers = useRef<L.LayerGroup | null>(null);
  const openHandler = useRef(onOpen);
  openHandler.current = onOpen;
  const [point, setPoint] = useState<LocationPoint | null>(null);
  const mappedPlaces = places.filter((place) => geographyPoint(place));

  useEffect(() => {
    if (!container.current) return;
    // Result maps may mount/unmount rapidly as an investigation changes. Disable
    // Leaflet's delayed zoom transitions so callbacks cannot outlive the map pane.
    const instance = L.map(container.current, {
      scrollWheelZoom: false,
      zoomAnimation: false,
      fadeAnimation: false,
      markerZoomAnimation: false,
    }).setView(nationalCenter, 4);
    map.current = instance;
    L.tileLayer(tiles, {
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
      maxZoom: 19,
    }).addTo(instance);
    markers.current = L.layerGroup().addTo(instance);
    if (onResolve) {
      instance.on("click", (event: L.LeafletMouseEvent) => {
        const { lat, lng } = event.latlng;
        setPoint({ latitude: lat, longitude: ((lng + 180) % 360 + 360) % 360 - 180 });
      });
    }
    let alive = true;
    const resize = new ResizeObserver(() => {
      if (alive && container.current?.clientWidth && container.current.clientHeight) {
        instance.invalidateSize({ animate: false, pan: false });
      }
    });
    resize.observe(container.current);
    return () => {
      alive = false;
      resize.disconnect();
      instance.stop();
      instance.remove();
      markers.current = null;
      map.current = null;
    };
  }, [Boolean(onResolve)]);

  useEffect(() => {
    if (!map.current || !markers.current) return;
    markers.current.clearLayers();
    const points: L.LatLngTuple[] = [];
    for (const place of places) {
      const location = geographyPoint(place);
      if (!location) continue;
      const position: L.LatLngTuple = [location.latitude, location.longitude];
      points.push(position);
      const marker = L.circleMarker(position, {
        radius: 7, weight: 2, color: "#ffffff", fillColor: "#225c87", fillOpacity: 0.95,
      });
      // Leaflet treats strings as HTML. Use textContent for public data labels.
      const label = document.createElement("span");
      label.textContent = place.display_name || place.name;
      marker.bindTooltip(label);
      marker.on("click", () => openHandler.current?.(place));
      marker.addTo(markers.current);
    }
    if (points.length === 1) map.current.setView(points[0], 8, { animate: false });
    else if (points.length > 1) map.current.fitBounds(L.latLngBounds(points), { padding: [35, 35], maxZoom: 9, animate: false });
  }, [places]);

  return (
    <section className="explore-map-card" aria-label={title}>
      <div className="explore-map-header">
        <div>
          <p className="section-label">Geography</p>
          <h2>{title}</h2>
          <p>{places.length ? `${mappedPlaces.length} of ${places.length} results mapped · reference points, not boundaries` : "Pan and zoom to explore U.S. geographies."}</p>
        </div>
        {onResolve && point ? (
          <button type="button" className="secondary-button" onClick={() => onResolve(coordinateQuery(point))}>
            Resolve {coordinateQuery(point)}
          </button>
        ) : onResolve ? <span className="map-hint">Click the map to select a location.</span> : null}
      </div>
      <div ref={container} className="explore-map map-canvas" aria-label="Interactive geographic map" />
      {places.length > 0 && (
        <div className="result-toolbar">
          <p className="map-note">Select a point or use the result list to open a profile. Points represent Census reference coordinates.</p>
          {mappedPlaces.length > 0 && (
            <button className="text-link" type="button" onClick={() => downloadFile("geoexplore-map.kml", geographyKml(mappedPlaces), "application/vnd.google-earth.kml+xml")}>
              Download KML
            </button>
          )}
        </div>
      )}
    </section>
  );
}
