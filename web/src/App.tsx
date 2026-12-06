import { useEffect, useMemo, useRef, useState } from "react";
import { ResearchPanel } from "./components/ResearchPanel";
import { datasetLabel } from "./lib/research-export";
import { ComparePanel } from "./components/ComparePanel";
import { ExploreMap } from "./components/ExploreMap";
import { isLocationQuery } from "./lib/explore";
import { DetailPanel } from "./components/DetailPanel";
import { GeoResolvePanel } from "./components/GeoResolvePanel";
import { NearestPanel } from "./components/NearestPanel";
import { ResultsTable } from "./components/ResultsTable";
import { SearchPanel } from "./components/SearchPanel";
import { SimilarityPanel } from "./components/SimilarityPanel";
import { TopBottomPanel } from "./components/TopBottomPanel";
import { GeoCompareApi } from "./lib/api";
import type {
  ApiConfig,
  DatasetCatalog,
  GeographyProfile,
  GeographySummary,
  NearestRow,
  ResearchTableRow,
  SearchSelection,
  SelectedRow,
  SimilarityRow,
  SourceRow,
} from "./lib/types";

const DEFAULT_FEEDBACK = "Explore a place, discover patterns, or resolve a location.";

const defaultConfig: ApiConfig = {
  baseUrl: import.meta.env.VITE_GEOCOMPARE_API_BASE_URL ?? "/api",
  georesolveBaseUrl: import.meta.env.VITE_GEORESOLVE_API_BASE_URL ?? "/georesolve-api",
};

function feedbackTone(message: string) {
  const lower = message.toLowerCase();

  if (
    lower.includes("failed") ||
    lower.includes("unavailable") ||
    lower.includes("error") ||
    lower.includes("no ") ||
    lower.includes("choose ") ||
    lower.includes("enter ")
  ) {
    return "error";
  }

  if (
    lower.includes("loading") ||
    lower.includes("searching") ||
    lower.includes("finding") ||
    lower.includes("opening") ||
    lower.includes("resolving") ||
    lower.includes("locating")
  ) {
    return "info";
  }

  return "success";
}

export default function App() {
  const initialUrlParams = useMemo(() => {
    if (typeof window === "undefined") {
      return { q: "", geoid: "" };
    }
    const params = new URLSearchParams(window.location.search);
    return {
      q: params.get("q")?.trim() ?? "",
      geoid: params.get("geoid")?.trim() ?? "",
    };
  }, []);
  const [surface, setSurface] = useState<"search" | "ranking" | "resolve" | "research">("search");
  const [resolveQuery, setResolveQuery] = useState("");
  const [researchVisited, setResearchVisited] = useState(false);
  const [datasetCatalog, setDatasetCatalog] = useState<DatasetCatalog | null | undefined>(undefined);
  const [discoveryVisited, setDiscoveryVisited] = useState(false);
  const [discoverMode, setDiscoverMode] = useState<"ranking" | "remoteness">("ranking");
  const [searchView, setSearchView] = useState<"results" | "profile" | "compare">("results");
  const [profileReturnSurface, setProfileReturnSurface] = useState<"results" | "research">("results");
  const [config] = useState<ApiConfig>(defaultConfig);
  const [isSearching, setIsSearching] = useState(false);
  const [isLoadingProfile, setIsLoadingProfile] = useState(false);
  const [searchRows, setSearchRows] = useState<GeographySummary[]>([]);
  const [selected, setSelected] = useState<SelectedRow | null>(null);
  const [profile, setProfile] = useState<GeographyProfile | null>(null);
  const [compareProfiles, setCompareProfiles] = useState<GeographyProfile[]>([]);
  const [nearestRows, setNearestRows] = useState<NearestRow[]>([]);
  const [isLoadingNearest, setIsLoadingNearest] = useState(false);
  const [nearestStatus, setNearestStatus] = useState("");
  const [similarRows, setSimilarRows] = useState<SimilarityRow[]>([]);
  const [isLoadingSimilar, setIsLoadingSimilar] = useState(false);
  const [similarStatus, setSimilarStatus] = useState("");
  const [sourceRows, setSourceRows] = useState<SourceRow[]>([]);
  const [isLoadingSources, setIsLoadingSources] = useState(false);
  const [showSources, setShowSources] = useState(false);
  const [showApiInfo, setShowApiInfo] = useState(false);
  const [feedback, setFeedback] = useState(
    DEFAULT_FEEDBACK,
  );
  const [searchInputValue, setSearchInputValue] = useState(initialUrlParams.q);
  const [searchSuggestions, setSearchSuggestions] = useState<GeographySummary[]>([]);
  const [lastSearchQuery, setLastSearchQuery] = useState(initialUrlParams.q);
  const [urlSyncReady, setUrlSyncReady] = useState(!initialUrlParams.geoid);

  const api = useMemo(() => new GeoCompareApi(config), [config]);
  const activeSearchController = useRef<AbortController | null>(null);
  const activeProfileRequest = useRef(0);
  const activeSuggestionController = useRef<AbortController | null>(null);
  const currentYear = new Date().getFullYear();
  const visibleFeedback = feedback === DEFAULT_FEEDBACK ? "" : feedback;
  const visibleFeedbackTone = visibleFeedback ? feedbackTone(visibleFeedback) : "info";

  useEffect(() => {
    const controller = new AbortController();
    setDatasetCatalog(undefined);
    void api.dataset(controller.signal).then((catalog) => {
      if (!controller.signal.aborted) setDatasetCatalog(catalog);
    }).catch(() => {
      if (!controller.signal.aborted) setDatasetCatalog(null);
    });
    return () => controller.abort();
  }, [api]);

  function handleReturnHome() {
    setProfileReturnSurface("results");
    activeProfileRequest.current += 1;
    setIsLoadingProfile(false);
    activeSearchController.current?.abort();
    activeSuggestionController.current?.abort();
    setSurface("search");
    setSearchView("results");
    setSelected(null);
    setProfile(null);
    setSearchRows([]);
    setCompareProfiles([]);
    setNearestRows([]);
    setNearestStatus("");
    setSimilarRows([]);
    setSimilarStatus("");
    setSearchSuggestions([]);
    setLastSearchQuery("");
    setSearchInputValue("");
    setResolveQuery("");
    setDiscoveryVisited(false);
    setResearchVisited(false);
    setFeedback(DEFAULT_FEEDBACK);
  }

  function openLocation(query = "") {
    // Never add address or coordinate inputs to share URLs or the comparison list.
    activeSuggestionController.current?.abort();
    setSearchSuggestions([]);
    setResolveQuery(query);
    setSurface("resolve");
    setFeedback(DEFAULT_FEEDBACK);
  }

  function openDiscovery(mode: "ranking" | "remoteness" = "ranking") {
    setDiscoverMode(mode);
    setDiscoveryVisited(true);
    setSurface("ranking");
    setFeedback(DEFAULT_FEEDBACK);
  }

  function openSearchResult(place: GeographySummary) {
    setProfileReturnSurface("results");
    const selection: SearchSelection = { kind: "search", item: place };
    setSurface("search");
    setSelected(selection);
    setSearchView("profile");
    void loadProfileForSelection(selection);
  }

  function openResearchProfile(row: Pick<ResearchTableRow, "name" | "geoid">, addHistory = true) {
    activeSearchController.current?.abort();
    activeSuggestionController.current?.abort();
    setSearchSuggestions([]);
    setSearchInputValue(row.name);
    setProfileReturnSurface("research");
    const selection: SearchSelection = {
      kind: "search",
      item: {
        name: row.name,
        display_name: row.name,
        canonical_name: row.name,
        geoid: row.geoid,
        sumlevel: row.geoid.slice(0, 3),
        state: null,
        counties: [],
        counties_display: [],
      },
    };
    if (addHistory) {
      // Keep the mounted Research table as a browser-history entry; public
      // GEOIDs make the profile link shareable without persisting local data.
      window.history.replaceState({ geoExploreNavigation: "research-table" }, "");
      window.history.pushState(
        { geoExploreNavigation: "research-profile", geoid: row.geoid, name: row.name },
        "",
        `?geoid=${encodeURIComponent(row.geoid)}`,
      );
    }
    setSurface("search");
    setSelected(selection);
    setSearchView("profile");
    setFeedback(`Opening ${row.name}…`);
    window.scrollTo({ top: 0, behavior: "instant" });
    void loadProfileForSelection(selection, true);
  }

  function showResearch() {
    setResearchVisited(true);
    if (surface === "search" && searchView === "profile" && profileReturnSurface === "research"
        && window.history.state?.geoExploreNavigation === "research-profile") {
      window.history.back();
      return;
    }
    activeProfileRequest.current += 1;
    setIsLoadingProfile(false);
    setSurface("research");
    setFeedback(DEFAULT_FEEDBACK);
  }

  // Only Research-to-profile navigation uses browser history. Other workspace
  // navigation retains its existing behavior.
  useEffect(() => {
    if (!researchVisited) return;
    function restoreResearchNavigation(event: PopStateEvent) {
      if (event.state?.geoExploreNavigation === "research-table") {
        activeProfileRequest.current += 1;
        setIsLoadingProfile(false);
        setSurface("research");
        setFeedback(DEFAULT_FEEDBACK);
      } else if (event.state?.geoExploreNavigation === "research-profile"
          && typeof event.state.geoid === "string" && typeof event.state.name === "string") {
        openResearchProfile({ geoid: event.state.geoid, name: event.state.name }, false);
      }
    }
    window.addEventListener("popstate", restoreResearchNavigation);
    return () => window.removeEventListener("popstate", restoreResearchNavigation);
  }, [api, researchVisited]);

  function updateShareUrl(params: { q?: string; geoid?: string }) {
    if (typeof window === "undefined") {
      return;
    }

    const searchParams = new URLSearchParams();

    if (params.geoid) {
      searchParams.set("geoid", params.geoid);
    } else if (params.q) {
      searchParams.set("q", params.q);
    }

    const nextQuery = searchParams.toString();
    const nextUrl = `${window.location.pathname}${nextQuery ? `?${nextQuery}` : ""}`;
    const currentUrl = `${window.location.pathname}${window.location.search}`;

    if (nextUrl !== currentUrl) {
      const state = window.history.state;
      const researchProfile = state?.geoExploreNavigation === "research-profile"
        && profileReturnSurface === "research" && params.geoid;
      window.history.replaceState(
        researchProfile ? { ...state, geoid: params.geoid, name: profile?.name ?? state.name } : null,
        "",
        nextUrl,
      );
    }
  }

  useEffect(() => {
    const baseTitle = "GeoExplore";

    if (surface === "research") {
      document.title = `Research - ${baseTitle}`;
      return;
    }

    if (surface === "resolve") {
      document.title = `GeoResolve - ${baseTitle}`;
      return;
    }

    if (surface === "ranking") {
      document.title = `Ranking - ${baseTitle}`;
      return;
    }

    if (searchView === "compare" && compareProfiles.length > 1) {
      document.title = `Compare ${compareProfiles.length} Geographies - ${baseTitle}`;
      return;
    }

    if (profile?.name) {
      document.title = `${profile.name} - ${baseTitle}`;
      return;
    }

    document.title = baseTitle;
  }, [compareProfiles.length, profile?.name, searchView, surface]);

  useEffect(() => {
    if (feedback === DEFAULT_FEEDBACK || isSearching || isLoadingProfile || isLoadingNearest) {
      return;
    }

    const timeoutId = window.setTimeout(() => {
      setFeedback((current) => (current === feedback ? DEFAULT_FEEDBACK : current));
    }, 4500);

    return () => window.clearTimeout(timeoutId);
  }, [feedback, isSearching, isLoadingNearest, isLoadingProfile]);

  useEffect(() => {
    if (initialUrlParams.geoid) {
      void (async () => {
        setSurface("search");
        setSearchView("profile");
        setSelected(null);
        setIsLoadingProfile(true);
        setProfile(null);
        setNearestRows([]);
        setNearestStatus("");
        setSimilarRows([]);
        setSimilarStatus("");
        try {
          const nextProfile = await api.profileByGeoid(initialUrlParams.geoid, true);
          setProfile(nextProfile);
          setSearchInputValue(nextProfile.display_name || nextProfile.name);
          setSelected({
            kind: "search",
            item: {
              name: nextProfile.name,
              display_name: nextProfile.display_name,
              canonical_name: nextProfile.canonical_name,
              sumlevel: nextProfile.sumlevel,
              state: nextProfile.state,
              geoid: nextProfile.geoid,
              counties: nextProfile.counties,
              counties_display: nextProfile.counties_display,
              population: nextProfile.metrics.population ?? null,
            },
          });
          setFeedback(`Opened ${nextProfile.name}.`);
        } catch (error) {
          setSearchView("results");
          setFeedback(error instanceof Error ? error.message : "Profile unavailable.");
        } finally {
          setIsLoadingProfile(false);
          setUrlSyncReady(true);
        }
      })();
      return;
    }

    if (!initialUrlParams.q) {
      return;
    }

    void handleSearch({
      q: initialUrlParams.q,
      n: 10,
      includeTracts: false,
    });
  }, [api, initialUrlParams.geoid, initialUrlParams.q]);

  useEffect(() => {
    if (!urlSyncReady) {
      return;
    }

    if (surface !== "search") {
      updateShareUrl({});
      return;
    }

    if (searchView === "profile") {
      const geoid = profile?.geoid ?? (selected?.kind === "search" ? selected.item.geoid : null);
      if (geoid) {
        updateShareUrl({ geoid });
        return;
      }
    }

    if (lastSearchQuery.trim()) {
      updateShareUrl({ q: lastSearchQuery.trim() });
      return;
    }

    updateShareUrl({});
  }, [lastSearchQuery, profile?.geoid, profileReturnSurface, searchView, selected, surface, urlSyncReady]);

  useEffect(() => {
    const trimmedQuery = searchInputValue.trim();
    activeSuggestionController.current?.abort();

    if (trimmedQuery.length < 2 || isLocationQuery(trimmedQuery) || surface !== "search") {
      setSearchSuggestions([]);
      return;
    }

    const timeoutId = window.setTimeout(() => {
      const nextController = new AbortController();
      activeSuggestionController.current = nextController;

      void api
        .search({ q: trimmedQuery, n: 8 }, nextController.signal)
        .then((response) => {
          if (activeSuggestionController.current !== nextController) {
            return;
          }

          const nextSuggestions = response.results
            .filter((row) => row.sumlevel !== "140")
            .filter(
              (row, index, rows) =>
                rows.findIndex(
                  (candidate) =>
                    candidate.name === row.name &&
                    candidate.sumlevel === row.sumlevel &&
                    candidate.geoid === row.geoid,
                ) === index,
            )
            .slice(0, 6);

          setSearchSuggestions(nextSuggestions);
        })
        .catch((error) => {
          if (error instanceof Error && error.message === "Request canceled.") {
            return;
          }

          setSearchSuggestions([]);
        });
    }, 180);

    return () => window.clearTimeout(timeoutId);
  }, [api, searchInputValue, surface]);

  async function loadProfileForSelection(selection: SearchSelection, exactGeoid = false) {
    const request = ++activeProfileRequest.current;
    const attempts = [
      selection.item.display_name,
      selection.item.name,
      selection.item.canonical_name,
    ].filter((value, index, items) => Boolean(value) && items.indexOf(value) === index);

    setIsLoadingProfile(true);
    setProfile(null);
    setNearestRows([]);
    setNearestStatus("");
    setSimilarRows([]);
    setSimilarStatus("");

    if (selection.item.geoid) {
      try {
        const nextProfile = await api.profileByGeoid(selection.item.geoid, true);
        if (request !== activeProfileRequest.current) return;
        setProfile(nextProfile);
        setFeedback(`Opened ${nextProfile.name}.`);
        setIsLoadingProfile(false);
        return;
      } catch {
        if (request !== activeProfileRequest.current) return;
        if (exactGeoid) {
          setIsLoadingProfile(false);
          setFeedback("Profile unavailable.");
          return;
        }
        // Fall back to name-based lookup below.
      }
    }

    for (const attempt of attempts) {
      try {
        const nextProfile = await api.profile(attempt, true);
        if (request !== activeProfileRequest.current) return;
        setProfile(nextProfile);
        setFeedback(`Opened ${nextProfile.name}.`);
        setIsLoadingProfile(false);
        return;
      } catch {
        continue;
      }
    }

    if (request !== activeProfileRequest.current) return;
    setIsLoadingProfile(false);
    setFeedback("Profile unavailable.");
  }

  async function loadProfileForSummary(summary: GeographySummary) {
    if (summary.geoid) {
      try {
        return await api.profileByGeoid(summary.geoid, true);
      } catch {
        // Fall back to name-based lookup below.
      }
    }

    const attempts = [summary.display_name, summary.name, summary.canonical_name].filter(
      (value, index, items) => Boolean(value) && items.indexOf(value) === index,
    );

    for (const attempt of attempts) {
      try {
        return await api.profile(attempt, true);
      } catch {
        continue;
      }
    }

    return null;
  }

  async function hydrateSimilarityRows(rows: SimilarityRow[]) {
    const hydrated = await Promise.all(
      rows.map(async (row) => {
        if (row.geography.population !== null && typeof row.geography.population !== "undefined") {
          return row;
        }

        const nextProfile = await loadProfileForSummary(row.geography);
        if (!nextProfile) {
          return row;
        }

        return {
          ...row,
          geography: {
            name: nextProfile.name,
            display_name: nextProfile.display_name,
            canonical_name: nextProfile.canonical_name,
            sumlevel: nextProfile.sumlevel,
            state: nextProfile.state,
            geoid: nextProfile.geoid,
            population: nextProfile.metrics.population ?? row.geography.population ?? null,
            coordinates: nextProfile.coordinates ?? row.geography.coordinates,
            counties: nextProfile.counties,
            counties_display: nextProfile.counties_display,
          },
        };
      }),
    );

    return hydrated;
  }

  async function handleAddCompare(summary: GeographySummary) {
    if (summary.geoid && compareProfiles.some((profileItem) => profileItem.geoid === summary.geoid)) {
      return;
    }

    const nextProfile = await loadProfileForSummary(summary);
    if (!nextProfile) {
      setFeedback(`Unable to add ${summary.name} to compare.`);
      return;
    }

    setCompareProfiles((current) => [...current, nextProfile]);
    setFeedback(`Added ${nextProfile.name} to compare.`);
  }

  function handleAddCompareProfile(nextProfile: GeographyProfile) {
    if (nextProfile.geoid && compareProfiles.some((profileItem) => profileItem.geoid === nextProfile.geoid)) {
      return;
    }

    setCompareProfiles((current) => [...current, nextProfile]);
    setFeedback(`Added ${nextProfile.name} to compare.`);
  }

  function openProfileFromCompare(nextProfile: GeographyProfile) {
    setProfileReturnSurface("results");
    setSelected({
      kind: "search",
      item: {
        name: nextProfile.name,
        display_name: nextProfile.display_name,
        canonical_name: nextProfile.canonical_name,
        sumlevel: nextProfile.sumlevel,
        state: nextProfile.state,
        geoid: nextProfile.geoid,
        counties: nextProfile.counties,
        counties_display: nextProfile.counties_display,
      },
    });
    setProfile(nextProfile);
    setNearestRows([]);
    setNearestStatus("");
    setSimilarRows([]);
    setSimilarStatus("");
    setSearchView("profile");
    setCompareProfiles([]);
    setFeedback(`Opened ${nextProfile.name}.`);
  }

  function handleRemoveCompare(profileToRemove: GeographyProfile) {
    const remainingProfiles = compareProfiles.filter(
      (profileItem) => profileItem.geoid !== profileToRemove.geoid,
    );

    if (remainingProfiles.length === 1) {
      openProfileFromCompare(remainingProfiles[0]);
      return;
    }

    setCompareProfiles(remainingProfiles);

    if (remainingProfiles.length === 0) {
      setSearchView("results");
      setFeedback("Compare list cleared.");
      return;
    }

    setFeedback(`Removed ${profileToRemove.name} from compare.`);
  }

  async function handleSearch(params: { q: string; n: number; includeTracts: boolean }) {
    if (isLocationQuery(params.q)) {
      setSearchInputValue("");
      openLocation(params.q.trim());
      return;
    }
    setProfileReturnSurface("results");
    setSearchInputValue(params.q);
    setSearchSuggestions([]);
    setLastSearchQuery(params.q);
    activeSuggestionController.current?.abort();
    activeSearchController.current?.abort();
    const nextController = new AbortController();
    activeSearchController.current = nextController;

    setIsSearching(true);
    setFeedback("Searching geographies...");
    try {
      const requestedCount = params.includeTracts ? params.n : Math.min(Math.max(params.n * 5, 25), 100);
      const runSearch = (query: string) => api.search({ q: query, n: requestedCount }, nextController.signal);
      const response = await runSearch(params.q);
      if (activeSearchController.current !== nextController) {
        return;
      }

      let nextRows = params.includeTracts
        ? response.results.slice(0, params.n)
        : response.results.filter((row) => row.sumlevel !== "140").slice(0, params.n);

      if (!params.includeTracts && nextRows.length === 0) {
        const fallbackQueries = [
          `${params.q} city`,
          `${params.q} county`,
          `${params.q} state`,
        ].filter((value, index, values) => values.indexOf(value) === index);

        for (const fallbackQuery of fallbackQueries) {
          const fallbackResponse = await runSearch(fallbackQuery);
          if (activeSearchController.current !== nextController) {
            return;
          }

          nextRows = fallbackResponse.results.filter((row) => row.sumlevel !== "140").slice(0, params.n);
          if (nextRows.length > 0) {
            break;
          }
        }
      }

      setSurface("search");
      setSearchRows(nextRows);
      setSelected(null);
      setProfile(null);
      setNearestRows([]);
      setNearestStatus("");
      setSimilarRows([]);
      setSimilarStatus("");

      if (nextRows.length === 1) {
        const nextSelection: SearchSelection = { kind: "search", item: nextRows[0] };
        setSelected(nextSelection);
        setSearchView("profile");
        setFeedback(`Opening ${nextRows[0].name}...`);
        void loadProfileForSelection(nextSelection);
      } else {
        setSearchView("results");
        setFeedback(
          `Found ${nextRows.length} result${nextRows.length === 1 ? "" : "s"} for “${params.q}”.`,
        );
      }
    } catch (error) {
      if (error instanceof Error && error.message === "Request canceled.") {
        return;
      }
      setFeedback(error instanceof Error ? error.message : "Search request failed.");
    } finally {
      if (activeSearchController.current === nextController) {
        activeSearchController.current = null;
        setIsSearching(false);
      }
    }
  }

  async function handleSuggestionSelect(summary: GeographySummary) {
    setProfileReturnSurface("results");
    activeSuggestionController.current?.abort();
    activeSearchController.current?.abort();
    setSearchInputValue(summary.display_name || summary.name);
    setSearchSuggestions([]);
    setSurface("search");
    setSearchRows([summary]);

    const nextSelection: SearchSelection = {
      kind: "search",
      item: summary,
    };

    setSelected(nextSelection);
    setSearchView("profile");
    setFeedback(`Opening ${summary.name}...`);
    await loadProfileForSelection(nextSelection);
  }

  async function handleToggleSources() {
    if (!showSources) {
      setShowApiInfo(false);
    }

    if (showSources) {
      setShowSources(false);
      return;
    }

    setShowSources(true);
    if (sourceRows.length > 0 || isLoadingSources) {
      return;
    }

    setIsLoadingSources(true);
    try {
      const response = await api.sources();
      setSourceRows(response.results);
    } catch (error) {
      setFeedback(error instanceof Error ? error.message : "Sources request failed.");
    } finally {
      setIsLoadingSources(false);
    }
  }

  function handleToggleApiInfo() {
    if (!showApiInfo) {
      setShowSources(false);
    }

    setShowApiInfo((current) => !current);
  }

  return (
    <div className="app-shell">
      <main className="minimal-shell">
        <header className="explore-header">
          <div className="explore-identity">
            <button className="brand-mark brand-button" onClick={handleReturnHome} type="button">
              GeoExplore
            </button>
            <span>Understand and discover places.</span>
            <span className="dataset-badge">{datasetCatalog ? datasetLabel(datasetCatalog.dataset) : datasetCatalog === null ? "ACS vintage not recorded" : "Checking dataset provenance…"}</span>
          </div>
          <nav className="explore-nav" aria-label="Primary actions">
            <button className={surface === "search" ? "is-active" : ""} aria-pressed={surface === "search"} onClick={() => setSurface("search")} type="button">Explore</button>
            <button className={surface === "ranking" ? "is-active" : ""} aria-pressed={surface === "ranking"} onClick={() => { setDiscoveryVisited(true); setSurface("ranking"); }} type="button">Discover</button>
            <button className={surface === "research" ? "is-active" : ""} aria-pressed={surface === "research"} onClick={showResearch} type="button">Research</button>
            <button className={surface === "resolve" ? "is-active" : ""} aria-pressed={surface === "resolve"} onClick={() => openLocation()} type="button">Locate</button>
          </nav>
        </header>

        {visibleFeedback ? (
          <div
            aria-live="polite"
            className={`app-status-banner is-${visibleFeedbackTone}`}
            role={visibleFeedbackTone === "error" ? "alert" : "status"}
          >
            <p>{visibleFeedback}</p>
          </div>
        ) : null}

        {compareProfiles.length > 0 ? (
          <aside className="investigation-tray" aria-label="Comparison selection">
            <div>
              <p className="section-label">Your comparison</p>
              <div className="investigation-places">
                {compareProfiles.map((item) => (
                  <span className="investigation-chip" key={item.geoid ?? item.name}>
                    <button className="text-link" type="button" onClick={() => openProfileFromCompare(item)}>{item.display_name || item.name}</button>
                    <button className="chip-remove" aria-label={`Remove ${item.name} from comparison`} type="button" onClick={() => handleRemoveCompare(item)}>×</button>
                  </span>
                ))}
              </div>
            </div>
            <button className="primary-button" onClick={() => { setSurface("search"); setSearchView("compare"); }} type="button">
              Compare {compareProfiles.length} geographies
            </button>
          </aside>
        ) : null}

        {surface === "search" ? (
          <section className="search-home">
            {searchView === "results" && !lastSearchQuery && searchRows.length === 0 ? (
              <div className="explore-intro">
                <p className="section-label">A geographic discovery workspace</p>
                <h1>What makes a place different?</h1>
                <p>Find a familiar place, follow its geographic neighbors, or discover unexpected patterns across U.S. Census geographies.</p>
              </div>
            ) : null}
            <SearchPanel
              compact
              autoFocus={searchView === "results" && !initialUrlParams.geoid}
              isLoading={isSearching}
              onQueryChange={setSearchInputValue}
              onSearch={handleSearch}
              onSuggestionSelect={handleSuggestionSelect}
              query={searchInputValue}
              suggestions={searchSuggestions}
            />
            <p className="explore-search-hint">Place names search demographic data. Addresses, coordinates and map URLs open the location resolver for your review.</p>

          </section>
        ) : surface === "resolve" ? (
          <GeoResolvePanel
            key={resolveQuery}
            initialQuery={resolveQuery}
            onExploreProfile={openProfileFromCompare}
            config={config}
            comparedGeoids={new Set(compareProfiles.map((profileItem) => profileItem.geoid ?? ""))}
            onAddCompareProfile={handleAddCompareProfile}
            onBack={() => setSurface("search")}
            onFeedback={setFeedback}
          />
        ) : null}
        {researchVisited ? (
          <div className="research-surface" hidden={surface !== "research"}>
            <ResearchPanel config={config} catalog={datasetCatalog} active={surface === "research"} onOpenProfile={openResearchProfile} />
          </div>
        ) : null}
        {discoveryVisited ? (
          <div hidden={surface !== "ranking"}>
          <TopBottomPanel
            key={discoverMode}
            initialMode={discoverMode}
            config={config}
            comparedGeoids={new Set(compareProfiles.map((profileItem) => profileItem.geoid ?? ""))}
            onAddCompareProfile={handleAddCompareProfile}
            onBack={() => setSurface("search")}
          />
          </div>
        ) : null}

        {surface === "search" ? (
          <div className="results-stack">
            {searchView === "results" ? (
              <ExploreMap places={searchRows} onOpen={openSearchResult} onResolve={openLocation}
                title={searchRows.length ? "Search results on the map" : "Explore the map"} />
            ) : null}
            {searchView === "results" && !lastSearchQuery && searchRows.length === 0 ? (
              <div className="explore-start-grid">
                <button type="button" onClick={() => openDiscovery()}><strong>Discover places</strong><span>Rank places by income, housing, population and more.</span><small>Ranking →</small></button>
                <button type="button" onClick={() => openDiscovery("remoteness")}><strong>Explore spatial patterns</strong><span>Find places far from a threshold or characteristic.</span><small>Remoteness →</small></button>
                <button type="button" onClick={() => openLocation()}><strong>Understand a location</strong><span>Resolve an address, coordinates or your current location.</span><small>GeoResolve →</small></button>
              </div>
            ) : null}
            {searchView === "results" && compareProfiles.length > 0 ? (
              <div className="compare-launch">
                <button className="primary-button" onClick={() => setSearchView("compare")} type="button">
                  Compare {compareProfiles.length} geographies
                </button>
              </div>
            ) : null}
            {searchView === "results" && searchRows.length > 0 ? (
              <ResultsTable
                resultKind="search"
                rows={searchRows}
                selected={selected}
                onAddCompare={(row) => {
                  void handleAddCompare(row);
                }}
                comparedGeoids={new Set(compareProfiles.map((profileItem) => profileItem.geoid ?? ""))}
                onSelect={(nextSelection) => {
                  setProfileReturnSurface("results");
                  setSelected(nextSelection);
                  setSearchView("profile");
                  void loadProfileForSelection(nextSelection as SearchSelection);
                }}
                title=""
                subtitle=""
              />
            ) : null}
            {searchView === "profile" ? (
              <div className="profile-view">
                <button
                  className="text-link back-link"
                  onClick={() => {
                    if (profileReturnSurface === "research") {
                      showResearch();
                      return;
                    }
                    setSearchView("results");
                    setNearestRows([]);
                    setNearestStatus("");
                    setSimilarRows([]);
                    setSimilarStatus("");
                  }}
                  type="button"
                >
                  {profileReturnSurface === "research" ? "Back to Research" : "Back to results"}
                </button>
                <DetailPanel
                  selected={selected}
                  profile={profile}
                  isLoading={isLoadingProfile}
                  actions={
                    profile ? (
                      <div className="profile-actions">
                        <button
                          className="text-link"
                          onClick={() => handleAddCompareProfile(profile)}
                          type="button"
                        >
                          {profile.geoid && compareProfiles.some((item) => item.geoid === profile.geoid)
                            ? "Added to compare"
                            : "Add to compare"}
                        </button>
                      </div>
                    ) : null
                  }
                />
                {profile ? (
                  <NearestPanel
                    profile={profile}
                    rows={nearestRows}
                    isLoading={isLoadingNearest}
                    statusText={nearestStatus}
                    onRun={({ scope, where, n }) => {
                      void (async () => {
                        setIsLoadingNearest(true);
                        setNearestStatus("Finding closest geographies...");
                        try {
                          const response = await api.nearest({
                            name: profile.display_name,
                            scope,
                            where,
                            n,
                            official_labels: true,
                          });
                          setNearestRows(response.results);
                          setNearestStatus(
                            response.results.length > 0
                              ? `Showing ${response.results.length} closest geographies.`
                              : "No nearby geographies matched that filter.",
                          );
                        } catch (error) {
                          setFeedback(error instanceof Error ? error.message : "Nearest request failed.");
                          setNearestStatus(error instanceof Error ? error.message : "Nearest request failed.");
                        } finally {
                          setIsLoadingNearest(false);
                        }
                      })();
                    }}
                    onOpen={(row) => {
                      const nextSelection: SearchSelection = { kind: "search", item: row.geography };
                      setSelected(nextSelection);
                      void loadProfileForSelection(nextSelection);
                    }}
                  />
                ) : null}
                {profile ? (
                  <SimilarityPanel
                    profile={profile}
                    rows={similarRows}
                    isLoading={isLoadingSimilar}
                    statusText={similarStatus}
                    officialLabels
                    onRun={({ mode, universe, universes, inState, inCounty, inZcta, n, officialLabels }) => {
                      void (async () => {
                        setIsLoadingSimilar(true);
                        setSimilarStatus("Finding similar geographies...");
                        try {
                          const response =
                            mode === "similar-form"
                              ? await api.similarForm({
                                  name: profile.display_name,
                                  universe,
                                  universes,
                                  in_state: inState,
                                  in_county: inCounty,
                                  in_zcta: inZcta,
                                  n,
                                  official_labels: officialLabels,
                                })
                              : await api.similar({
                                  name: profile.display_name,
                                  universe,
                                  universes,
                                  in_state: inState,
                                  in_county: inCounty,
                                  in_zcta: inZcta,
                                  n,
                                  official_labels: officialLabels,
                                });
                          const hydratedRows = await hydrateSimilarityRows(response.results);
                          setSimilarRows(hydratedRows);
                          setSimilarStatus(
                            hydratedRows.length > 0
                              ? `Showing ${hydratedRows.length} ${
                                  mode === "similar-form" ? "built-form" : "demographically"
                                } similar geographies.`
                              : "No similar geographies matched that query.",
                          );
                        } catch (error) {
                          const message =
                            error instanceof Error ? error.message : "Similarity request failed.";
                          setFeedback(message);
                          setSimilarStatus(message);
                        } finally {
                          setIsLoadingSimilar(false);
                        }
                      })();
                    }}
                    onOpen={(row) => {
                      const nextSelection: SearchSelection = { kind: "search", item: row.geography };
                      setSelected(nextSelection);
                      void loadProfileForSelection(nextSelection);
                    }}
                  />
                ) : null}
              </div>
            ) : null}
            {searchView === "compare" ? (
              <ComparePanel
                profiles={compareProfiles}
                onBack={() => setSearchView("results")}
                onRemove={handleRemoveCompare}
              />
            ) : null}
          </div>
        ) : null}

        {showSources ? (
          <section className="sources-panel">
            <div className="panel-header">
              <div>
                <p className="eyebrow">References</p>
                <h2>Sources</h2>
                <p className="panel-subtitle">
                  Built-in data sources currently used by GeoCompare.
                </p>
              </div>
            </div>
            {isLoadingSources ? (
              <div className="plain-state"><p>Loading sources...</p></div>
            ) : (
              <div className="sources-list">
                {sourceRows.map((row) => (
                  <article className="source-row" key={row.key}>
                    <div className="source-heading">
                      <h3>{row.name}</h3>
                      <p>{row.used_for}</p>
                    </div>
                    <p className="source-provider">{row.provider}</p>
                    <p className="source-notes">{row.notes}</p>
                  </article>
                ))}
              </div>
            )}
          </section>
        ) : null}

        {showApiInfo ? (
          <section className="sources-panel">
            <div className="panel-header">
              <div>
                <p className="eyebrow">Reference</p>
                <h2>API</h2>
                <p className="panel-subtitle">
                  The current GeoCompare and GeoResolve web APIs are query-based and use HTTP GET.
                </p>
              </div>
            </div>
            <div className="sources-list">
              <article className="source-row">
                <div className="source-heading">
                  <h3>Versions</h3>
                  <p>GeoExplore v{__APP_VERSION__}</p>
                </div>
                <p className="source-provider">GeoCompare v{__GEOCOMPARE_VERSION__}</p>
                <p className="source-provider">GeoResolve v{__GEORESOLVE_VERSION__}</p>
                <p className="source-notes">
                  GeoCompare and GeoResolve are served separately behind <code>/api</code> and <code>/georesolve-api</code>.
                </p>
                <p className="source-link-row">
                  <span className="source-link-label">GitHub:</span>{" "}
                  <a className="text-link inline-text-link" href="https://github.com/iandorsey00/geoexplore/tree/master/web" rel="noreferrer" target="_blank">geoexplore/web</a>
                </p>
              </article>
              <article className="source-row">
                <div className="source-heading">
                  <h3>GeoCompare API</h3>
                  <p>Base path: <code>{config.baseUrl}</code></p>
                </div>
                <p className="source-notes">
                  GET endpoints currently include <code>/dataset</code>, <code>/research/table</code>, <code>/search</code>, <code>/profile</code>, <code>/sources</code>, <code>/resolve</code>, <code>/nearest</code>, <code>/top</code>, <code>/bottom</code>, <code>/remoteness</code>, <code>/local-average</code>, <code>/similar</code>, and <code>/similar-form</code>.
                </p>
                <p className="source-link-row">
                  <span className="source-link-label">GitHub:</span>{" "}
                  <a className="text-link inline-text-link" href="https://github.com/iandorsey00/geoexplore" rel="noreferrer" target="_blank">geoexplore</a>
                </p>
              </article>
              <article className="source-row">
                <div className="source-heading">
                  <h3>GeoResolve API</h3>
                  <p>Base path: <code>{config.georesolveBaseUrl}</code></p>
                </div>
                <p className="source-notes">
                  GET endpoints currently include <code>/resolve?query=...</code> and <code>/resolve-current-location?latitude=...&amp;longitude=...</code>.
                </p>
                <p className="source-link-row">
                  <span className="source-link-label">GitHub:</span>{" "}
                  <a className="text-link inline-text-link" href="https://github.com/iandorsey00/georesolve" rel="noreferrer" target="_blank">georesolve</a>
                </p>
              </article>
            </div>
          </section>
        ) : null}

        <footer className="app-footer">
          <div className="footer-links">
            <button className="text-link" onClick={() => void handleToggleSources()} type="button">
              {showSources ? "Hide sources" : "Sources"}
            </button>
            <button className="text-link" onClick={handleToggleApiInfo} type="button">
              {showApiInfo ? "Hide API" : "API"}
            </button>
          </div>
          <p className="footer-copy">
            GeoExplore · Powered by GeoCompare and GeoResolve · Open source under the MIT License · {currentYear}
          </p>
        </footer>
      </main>
    </div>
  );
}
